use super::{
    BatchBufferingWriter, FileTail, FsEventLogger, MultiPartWriterStats,
    local::{CurrentFileRecovery, FilePreCommit, LocalWriter},
};
use crate::config;
use crate::sink::iceberg::metadata::IcebergFileMetadata;
use crate::sink::iceberg::schema::{normalize_batch_to_schema, update_field_ids_to_iceberg};
use crate::sink::rope::{ByteRope, ChunkedBuffer};
use anyhow::Result;
use arrow::array::{Array, RecordBatch, TimestampNanosecondArray};
use arrow::datatypes::SchemaRef;
use arroyo_rpc::errors::DataflowResult;
use arroyo_rpc::formats::{ParquetCompression, ParquetFormat};
use arroyo_rpc::{connector_err, df::ArroyoSchemaRef, formats::Format};
use arroyo_types::from_nanos;
use parquet::{
    arrow::ArrowWriter,
    basic::{GzipLevel, ZstdLevel},
    file::properties::WriterProperties,
};
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;
use std::{
    fs::File,
    io::Write,
    sync::Arc,
    time::{Instant, SystemTime},
};

const DEFAULT_ROW_GROUP_BYTES: u64 = 1024 * 1024 * 128; // 128MB

fn writer_properties_from_format(format: &ParquetFormat) -> (WriterProperties, usize) {
    let mut parquet_writer_options = WriterProperties::builder();

    parquet_writer_options = parquet_writer_options.set_compression(match format.compression {
        ParquetCompression::Uncompressed => parquet::basic::Compression::UNCOMPRESSED,
        ParquetCompression::Snappy => parquet::basic::Compression::SNAPPY,
        ParquetCompression::Gzip => parquet::basic::Compression::GZIP(GzipLevel::default()),
        ParquetCompression::Zstd => parquet::basic::Compression::ZSTD(ZstdLevel::default()),
        ParquetCompression::Lz4 => parquet::basic::Compression::LZ4,
        ParquetCompression::Lz4Raw => parquet::basic::Compression::LZ4_RAW,
    });

    // parquet-rs truncates column-chunk statistics to 64 bytes by default (as of 58.x). We rely
    // on exact statistics for Iceberg metadata: partition values are derived from column lower
    // bounds, and inexact bounds are dropped. So we disable truncation to keep stats exact.
    parquet_writer_options = parquet_writer_options.set_statistics_truncate_length(None);

    (
        parquet_writer_options.build(),
        format.row_group_bytes.unwrap_or(DEFAULT_ROW_GROUP_BYTES) as usize,
    )
}

/// A buffer with interior mutability, shared by the [`ArrowWriter`] (which writes to it) and us
/// (which take data out of it to upload).
#[derive(Clone, Default)]
pub(crate) struct SharedBuffer {
    /// The lock is used to obtain shared internal mutability; it's never contended.
    buffer: Arc<Mutex<ChunkedBuffer>>,
}

impl SharedBuffer {
    fn lock(&self) -> MutexGuard<'_, ChunkedBuffer> {
        self.buffer.try_lock().unwrap()
    }
}

impl Write for SharedBuffer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.lock().write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub struct ParquetBatchBufferingWriter {
    writer: Option<ArrowWriter<SharedBuffer>>,
    buffer: SharedBuffer,
    row_group_size_bytes: usize,
    schema: ArroyoSchemaRef,
    writer_schema: SchemaRef,
    iceberg_schema: Option<iceberg::spec::SchemaRef>,
    event_logger: FsEventLogger,
}

impl BatchBufferingWriter for ParquetBatchBufferingWriter {
    fn new(
        _config: &config::FileSystemSink,
        format: Format,
        schema: ArroyoSchemaRef,
        iceberg_schema: Option<iceberg::spec::SchemaRef>,
        event_logger: FsEventLogger,
    ) -> DataflowResult<Self> {
        let Format::Parquet(parquet) = format else {
            panic!("ParquetBatchBufferingWriter configured with non-parquet format {format:?}");
        };

        let (writer_properties, row_group_size_bytes) = writer_properties_from_format(&parquet);

        let buffer = SharedBuffer::default();

        let mut writer_schema = schema.schema_without_timestamp();
        if let Some(iceberg) = &iceberg_schema {
            writer_schema = update_field_ids_to_iceberg(&writer_schema, iceberg)
                .map_err(|e|
                    connector_err!(User, NoRetry, source: e, "schema in Iceberg table has been modified: {}", e))?;
        };

        let writer_schema = Arc::new(writer_schema);

        let writer = ArrowWriter::try_new(
            buffer.clone(),
            writer_schema.clone(),
            Some(writer_properties),
        )
        .unwrap();

        Ok(Self {
            writer: Some(writer),
            buffer,
            row_group_size_bytes,
            writer_schema,
            schema,
            iceberg_schema,
            event_logger,
        })
    }

    fn suffix_for_format(format: &Format) -> &str {
        if matches!(format, Format::Parquet(_)) {
            "parquet"
        } else {
            panic!("ParquetBatchBufferingWriter configured with non-parquet format {format:?}");
        }
    }

    fn add_batch_data(&mut self, data: &RecordBatch) {
        let writer = self.writer.as_mut().unwrap();

        // remove timestamp column
        let mut data = data.clone();
        self.schema.remove_timestamp_column(&mut data);

        if self.iceberg_schema.is_some() {
            data = normalize_batch_to_schema(&data, &self.writer_schema)
                .expect("could not normalize batch");
        }

        let prev_size = writer.in_progress_size();
        writer.write(&data).unwrap();
        let uncompressed_bytes = writer.in_progress_size().saturating_sub(prev_size);

        let row_groups = if writer.in_progress_size() > self.row_group_size_bytes {
            writer.flush().unwrap();
            1
        } else {
            0
        };

        self.event_logger.log_fs_event(
            0,
            0,
            Duration::ZERO,
            0,
            None,
            row_groups,
            uncompressed_bytes as u64,
            data.num_rows() as u64,
        );
    }

    fn unflushed_bytes(&self) -> usize {
        let writer = self.writer.as_ref().unwrap();
        writer.in_progress_size()
    }

    fn buffered_bytes(&self) -> usize {
        self.buffer.lock().len()
    }

    fn split_to(&mut self, pos: usize) -> ByteRope {
        self.buffer.lock().split_to(pos)
    }

    fn get_trailing_bytes_for_checkpoint(&mut self) -> (FileTail, Option<IcebergFileMetadata>) {
        // flushes the in-progress row group into our buffer, then writes the footer to `footer`
        let (footer, metadata) = self
            .writer
            .as_mut()
            .unwrap()
            .get_trailing_bytes(SharedBuffer::default())
            .unwrap();

        let tail = FileTail {
            buffered: self.buffer.lock().snapshot(),
            trailer: footer.lock().take(),
        };

        let metadata = self
            .iceberg_schema
            .as_ref()
            .map(|s| IcebergFileMetadata::from_parquet(metadata, s));

        (tail, metadata)
    }

    fn close(&mut self) -> (ByteRope, Option<IcebergFileMetadata>) {
        let writer = self.writer.take().unwrap();

        let metadata = writer.close().unwrap();
        let metadata = self
            .iceberg_schema
            .as_ref()
            .map(|s| IcebergFileMetadata::from_parquet(metadata, s));

        (self.buffer.lock().take(), metadata)
    }
}

pub struct ParquetLocalWriter {
    writer: Option<ArrowWriter<SharedBuffer>>,
    tmp_path: String,
    file: File,
    destination_path: String,
    shared_buffer: SharedBuffer,
    stats: Option<MultiPartWriterStats>,
    schema: ArroyoSchemaRef,
    row_group_size_bytes: usize,
}

impl LocalWriter for ParquetLocalWriter {
    fn new(
        tmp_path: String,
        final_path: String,
        _table_properties: &config::FileSystemSink,
        format: Format,
        schema: ArroyoSchemaRef,
    ) -> Self {
        let Format::Parquet(parquet) = format else {
            panic!("ParquetLocalWriter configured with non-parquet format {format:?}");
        };

        let shared_buffer = SharedBuffer::default();
        let (writer_properties, row_group_size_bytes) = writer_properties_from_format(&parquet);
        let writer = ArrowWriter::try_new(
            shared_buffer.clone(),
            Arc::new(schema.schema_without_timestamp()),
            Some(writer_properties),
        )
        .unwrap();
        let file = File::create(tmp_path.clone()).unwrap();
        Self {
            writer: Some(writer),
            tmp_path,
            file,
            destination_path: final_path,
            shared_buffer,
            stats: None,
            row_group_size_bytes,
            schema,
        }
    }

    fn file_suffix_for_format(format: &Format) -> &str {
        if matches!(format, Format::Parquet(_)) {
            "parquet"
        } else {
            panic!("ParquetBatchBufferingWriter configured with non-parquet format {format:?}");
        }
    }

    fn write_batch(&mut self, batch: &RecordBatch) -> anyhow::Result<usize> {
        if let Some(stats) = &mut self.stats {
            stats.last_write_at = Instant::now();
        } else {
            self.stats = Some(MultiPartWriterStats {
                bytes_written: 0,
                parts_written: 0,
                first_write_at: Instant::now(),
                last_write_at: Instant::now(),
                representative_timestamp: representitive_timestamp(
                    batch.column(self.schema.timestamp_index),
                )?,
            });
        }
        let mut batch = batch.clone();
        self.schema.remove_timestamp_column(&mut batch);
        let writer = self.writer.as_mut().unwrap();

        writer.write(&batch)?;
        if writer.in_progress_size() >= self.row_group_size_bytes {
            writer.flush()?;
        }
        Ok(0)
    }

    fn sync(&mut self) -> anyhow::Result<usize> {
        for chunk in self.shared_buffer.lock().take() {
            self.file.write_all(&chunk)?;
        }
        self.file.sync_all()?;
        // get size of the file
        let metadata = self.file.metadata()?;
        let size = metadata.len() as usize;
        self.stats.as_mut().unwrap().bytes_written = size;
        Ok(size)
    }

    fn close(&mut self) -> anyhow::Result<FilePreCommit> {
        let writer = self.writer.take();
        let writer = writer.unwrap();
        writer.close()?;

        self.sync()?;
        Ok(FilePreCommit {
            tmp_file: self.tmp_path.clone(),
            destination: self.destination_path.clone(),
        })
    }

    fn checkpoint(&mut self) -> anyhow::Result<Option<CurrentFileRecovery>> {
        let writer = self.writer.as_mut().unwrap();
        writer.flush()?;
        let bytes_written = self.sync()?;
        let (buffer, _) = self
            .writer
            .as_mut()
            .unwrap()
            .get_trailing_bytes(SharedBuffer::default())?;

        let trailing_bytes = buffer.lock().take().to_bytes().to_vec();

        Ok(Some(CurrentFileRecovery {
            tmp_file: self.tmp_path.clone(),
            bytes_written,
            suffix: Some(trailing_bytes),
            destination: self.destination_path.clone(),
            metadata: None,
        }))
    }

    fn stats(&self) -> MultiPartWriterStats {
        *self.stats.as_ref().unwrap()
    }
}

pub(crate) fn representitive_timestamp(timestamp_column: &Arc<dyn Array>) -> Result<SystemTime> {
    let time = timestamp_column
        .as_any()
        .downcast_ref::<TimestampNanosecondArray>()
        .ok_or_else(|| anyhow::anyhow!("timestamp column is not nanosecond"))?
        .value(0);
    Ok(from_nanos(time as u128))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{IcebergPartitioning, IcebergPartitioningField, Transform};
    use crate::sink::iceberg::metadata::build_datafile_from_meta;
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema as ArrowSchema, TimeUnit};
    use arroyo_rpc::TIMESTAMP_FIELD;
    use arroyo_rpc::df::ArroyoSchema;
    use bytes::Bytes;
    use iceberg::spec::{
        Datum, Literal, NestedField, PrimitiveType, Schema as IcebergSchema, Struct, Type,
    };
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    fn rows_in(file: Bytes) -> Vec<i64> {
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .unwrap()
            .build()
            .unwrap();
        reader
            .flat_map(|batch| {
                batch
                    .unwrap()
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    #[test]
    fn checkpoint_bytes_complete_the_file_and_share_the_buffer() {
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new(
                TIMESTAMP_FIELD,
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                false,
            ),
            Field::new("id", DataType::Int64, false),
        ]));
        let batch = |ids: Vec<i64>| {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(TimestampNanosecondArray::from(vec![0; ids.len()])),
                    Arc::new(Int64Array::from(ids)),
                ],
            )
            .unwrap()
        };
        let format = Format::Parquet(ParquetFormat::default());
        let config = config::FileSystemSink {
            path: String::new(),
            storage_options: Default::default(),
            rolling_policy: Default::default(),
            file_naming: Default::default(),
            partitioning: Default::default(),
            multipart: Default::default(),
            version: None,
        };
        let logger = FsEventLogger {
            task_info: Some(Arc::new(arroyo_types::get_test_task_info())),
            connection_id: Arc::new("test".to_string()),
            output_format: "parquet",
            table_format: "none",
        };
        let mut writer = ParquetBatchBufferingWriter::new(
            &config,
            format,
            Arc::new(ArroyoSchema::new(schema.clone(), 0, None, None)),
            None,
            logger,
        )
        .unwrap();

        writer.add_batch_data(&batch((0..1000).collect()));
        let (checkpoint, _) = writer.get_trailing_bytes_for_checkpoint();
        assert!(!checkpoint.trailer.is_empty(), "the footer is the trailer");
        assert_eq!(
            rows_in(checkpoint.clone().into_rope().to_bytes()),
            (0..1000).collect::<Vec<_>>()
        );

        // the checkpoint's buffered data is exactly the buffer, which it shares, and which still
        // holds the data
        let buffered = writer.buffered_bytes();
        assert_eq!(checkpoint.buffered.len(), buffered);
        let uploaded = writer.split_to(buffered);
        assert_eq!(
            uploaded.chunks().next().unwrap().as_ptr(),
            checkpoint.buffered.chunks().next().unwrap().as_ptr()
        );

        writer.add_batch_data(&batch((1000..1500).collect()));
        let (rest, _) = writer.close();
        let mut file = uploaded;
        file.append(rest);
        assert_eq!(rows_in(file.to_bytes()), (0..1500).collect::<Vec<_>>());
    }

    #[test]
    fn long_string_statistics_are_exact() {
        // longer than parquet-rs's default statistics truncation length of 64 bytes
        let value = "x".repeat(100);

        let arrow_schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "s",
            DataType::Utf8,
            false,
        )]));
        let ice_schema = IcebergSchema::builder()
            .with_fields(vec![
                NestedField::required(1, "s", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap();

        let (props, _) = writer_properties_from_format(&ParquetFormat::default());
        let mut writer =
            ArrowWriter::try_new(Vec::new(), arrow_schema.clone(), Some(props)).unwrap();
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![Arc::new(StringArray::from(vec![
                value.clone(),
                value.clone(),
            ]))],
        )
        .unwrap();
        writer.write(&batch).unwrap();
        let metadata = IcebergFileMetadata::from_parquet(writer.close().unwrap(), &ice_schema);

        let df = build_datafile_from_meta(
            &ice_schema,
            &metadata,
            &IcebergPartitioning {
                fields: vec![IcebergPartitioningField {
                    name: None,
                    field: "s".to_string(),
                    transform_fn: Transform::Identity,
                }],
                ..Default::default()
            },
            "s3://bucket/data/file.parquet".to_string(),
            1234,
            0,
        )
        .unwrap();

        assert_eq!(
            df.lower_bounds().get(&1),
            Some(&Datum::string(value.clone()))
        );
        assert_eq!(
            df.upper_bounds().get(&1),
            Some(&Datum::string(value.clone()))
        );
        assert_eq!(
            df.partition(),
            &Struct::from_iter([Some(Literal::string(value))])
        );
    }
}
