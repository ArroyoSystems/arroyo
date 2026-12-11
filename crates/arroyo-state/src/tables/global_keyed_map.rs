use crate::{CheckpointMessage, StateMessage, TableData};
use arrow_array::{BinaryArray, RecordBatch};
use arrow_schema::{ArrowError, DataType, Field, Schema};
use arroyo_rpc::errors::StateError;
use arroyo_rpc::grpc::rpc::{
    GlobalKeyedTableSubtaskCheckpointMetadata, GlobalKeyedTableTaskCheckpointMetadata,
    OperatorMetadata, TableEnum,
};
use arroyo_storage::StorageProviderRef;
use arroyo_types::{Data, Key, TaskInfo, to_micros};
use bincode::{Decode, Encode, config};
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use object_store::PutPayload;
use object_store::path::Path;
use once_cell::sync::Lazy;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::{
    arrow::ArrowWriter,
    basic::ZstdLevel,
    file::properties::{EnabledStatistics, WriterProperties},
};
use tracing::debug;

use std::iter::Zip;

use arroyo_rpc::grpc::rpc::GlobalKeyedTableConfig;
use std::time::SystemTime;
use std::{
    collections::{BTreeMap, HashMap},
    mem,
    sync::Arc,
};
use tokio::sync::mpsc::Sender;

use super::{
    CheckpointParquetMetadata, CompactionConfig, MigratableState, Table, TableEpochCheckpointer,
    table_checkpoint_path,
};
use tracing::info;
static GLOBAL_KEY_VALUE_SCHEMA: Lazy<Arc<Schema>> = Lazy::new(|| {
    let fields = vec![
        Field::new("key", DataType::Binary, false), // non-nullable BinaryArray for 'key'
        Field::new("value", DataType::Binary, false), // non-nullable BinaryArray for 'value'
    ];
    Arc::new(Schema::new(fields))
});

/// Maximum number of blob objects fetched concurrently by [`GlobalKeyedView::read_blobs`]
const MAX_CONCURRENT_BLOB_READS: usize = 16;

/// A reference to a range of a blob object written by [`GlobalKeyedView::put_blob`]. It's small, so
/// it can be stored in a table value in place of the (potentially large) data it refers to.
#[derive(Debug, Clone, PartialEq, Eq, Encode, Decode)]
pub struct BlobRef {
    pub path: String,
    pub offset: u64,
    pub len: u64,
}

#[derive(Debug, Clone)]
pub struct GlobalKeyedTable {
    table_name: String,
    pub task_info: Arc<TaskInfo>,
    storage_provider: StorageProviderRef,
    pub files: Vec<String>,
    pub state_version: u32,
}

impl GlobalKeyedTable {
    #[allow(clippy::type_complexity)]
    fn get_key_value_iterator<'a>(
        &self,
        record_batch: &'a RecordBatch,
    ) -> Result<
        Zip<impl Iterator<Item = Option<&'a [u8]>>, impl Iterator<Item = Option<&'a [u8]>>>,
        StateError,
    > {
        let key_column = record_batch.column_by_name("key").ok_or_else(|| {
            StateError::ArrowError(ArrowError::SchemaError("missing column 'key'".to_string()))
        })?;
        let value_column = record_batch.column_by_name("value").ok_or_else(|| {
            StateError::ArrowError(ArrowError::SchemaError(
                "missing column 'value'".to_string(),
            ))
        })?;
        let cast_key_column = key_column
            .as_any()
            .downcast_ref::<arrow_array::BinaryArray>()
            .ok_or_else(|| {
                StateError::ArrowError(ArrowError::CastError(
                    "failed to downcast key to binary".to_string(),
                ))
            })?;
        let cast_value_column = value_column
            .as_any()
            .downcast_ref::<arrow_array::BinaryArray>()
            .ok_or_else(|| {
                StateError::ArrowError(ArrowError::CastError(
                    "failed to downcast value column to BinaryArray".to_string(),
                ))
            })?;
        Ok(cast_key_column.into_iter().zip(cast_value_column))
    }

    async fn load_with_version<K: Key, V: Data>(
        &self,
        state_tx: Sender<StateMessage>,
        version: u32,
    ) -> Result<GlobalKeyedView<K, V>, StateError> {
        let mut data = HashMap::new();
        for file in &self.files {
            let contents = self.storage_provider.get(file.as_str()).await?;
            let reader = ParquetRecordBatchReaderBuilder::try_new(contents)?.build()?;

            for batch in reader {
                for (key, value) in self.get_key_value_iterator(&batch?)? {
                    let key = key.ok_or_else(|| StateError::Other {
                        table: self.table_name.clone(),
                        error: "unexpected null key from record batch".to_string(),
                    })?;
                    let value = value.ok_or_else(|| StateError::Other {
                        table: self.table_name.clone(),
                        error: "unexpected null value from record batch".to_string(),
                    })?;
                    data.insert(
                        bincode::decode_from_slice(key, config::standard())?.0,
                        bincode::decode_from_slice(value, config::standard())?.0,
                    );
                }
            }
        }
        Ok(self.view(data, state_tx, version))
    }

    fn view<K: Key, V: Data>(
        &self,
        data: HashMap<K, V>,
        state_tx: Sender<StateMessage>,
        version: u32,
    ) -> GlobalKeyedView<K, V> {
        GlobalKeyedView {
            table_name: self.table_name.clone(),
            data,
            state_tx,
            version,
            task_info: self.task_info.clone(),
            storage_provider: self.storage_provider.clone(),
            blob_cursor: None,
        }
    }

    pub async fn memory_view<K: Key, V: Data>(
        &self,
        state_tx: Sender<StateMessage>,
    ) -> Result<GlobalKeyedView<K, V>, StateError> {
        self.load_with_version(state_tx, 0).await
    }

    /// Load state with version-aware migration support.
    pub async fn memory_view_migratable<K: Key, V: MigratableState>(
        &self,
        state_tx: Sender<StateMessage>,
    ) -> Result<GlobalKeyedView<K, V>, StateError> {
        let mut data = HashMap::new();
        for file in &self.files {
            let contents = self.storage_provider.get(file.as_str()).await?;
            let reader = ParquetRecordBatchReaderBuilder::try_new(contents)?;

            let metadata = CheckpointParquetMetadata::from(
                reader.metadata().file_metadata().key_value_metadata(),
            );

            let migrating = if metadata.state_version == V::VERSION {
                false
            } else if metadata.state_version + 1 == V::VERSION {
                info!(
                    "Migrating state for table '{}' in {} from version {} to version {}",
                    self.table_name,
                    file,
                    metadata.state_version,
                    V::VERSION
                );
                true
            } else {
                // we only support 1 step migration at this point
                return Err(StateError::UnsupportedStateVersion {
                    table: self.table_name.clone(),
                    found: metadata.state_version,
                    expected: V::VERSION,
                });
            };

            for batch in reader.build()? {
                for (key, value) in self.get_key_value_iterator(&batch?)? {
                    let key = key.ok_or_else(|| StateError::Other {
                        table: self.table_name.clone(),
                        error: "unexpected null key from record batch".to_string(),
                    })?;
                    let value = value.ok_or_else(|| StateError::Other {
                        table: self.table_name.clone(),
                        error: "unexpected null value from record batch".to_string(),
                    })?;

                    let (k, v) = if migrating {
                        let decoded_key: K = bincode::decode_from_slice(key, config::standard())?.0;
                        let old_value: V::PreviousVersion =
                            bincode::decode_from_slice(value, config::standard())?.0;

                        let new_value = V::migrate(old_value)?;
                        (decoded_key, new_value)
                    } else {
                        (
                            bincode::decode_from_slice(key, config::standard())?.0,
                            bincode::decode_from_slice(value, config::standard())?.0,
                        )
                    };

                    data.insert(k, v);
                }
            }
        }

        Ok(self.view(data, state_tx, V::VERSION))
    }
}

#[async_trait::async_trait]
impl Table for GlobalKeyedTable {
    type Checkpointer = GlobalKeyedCheckpointer;

    type ConfigMessage = GlobalKeyedTableConfig;

    type TableSubtaskCheckpointMetadata = GlobalKeyedTableSubtaskCheckpointMetadata;

    type TableCheckpointMessage = GlobalKeyedTableTaskCheckpointMetadata;

    fn epoch_checkpointer(
        &self,
        epoch: u32,
        _previous_metadata: Option<Self::TableSubtaskCheckpointMetadata>,
    ) -> Result<Self::Checkpointer, StateError> {
        Ok(Self::Checkpointer {
            table_name: self.table_name.clone(),
            epoch,
            task_info: self.task_info.clone(),
            storage_provider: self.storage_provider.clone(),
            commit_data: None,
            latest_values: BTreeMap::new(),
            blobs: BTreeMap::new(),
            state_version: self.state_version,
        })
    }

    fn from_config(
        config: Self::ConfigMessage,
        task_info: Arc<TaskInfo>,
        storage_provider: StorageProviderRef,
        checkpoint_message: Option<Self::TableCheckpointMessage>,
        state_version: u32,
    ) -> Result<Self, StateError> {
        Ok(Self {
            table_name: config.table_name,
            task_info,
            storage_provider,
            files: checkpoint_message
                .map(|checkpoint| checkpoint.files)
                .unwrap_or_default(),
            state_version,
        })
    }

    fn merge_checkpoint_metadata(
        config: Self::ConfigMessage,
        subtask_metadata: HashMap<u32, Self::TableSubtaskCheckpointMetadata>,
    ) -> Result<Option<Self::TableCheckpointMessage>, StateError> {
        if subtask_metadata.is_empty() {
            // TODO: maybe this should fail? These tables should emit on every epoch, and there should always be at least one value.
            Ok(None)
        } else {
            let mut files = Vec::new();
            let mut blob_files = Vec::new();
            let mut commit_data_by_subtask = HashMap::new();
            for (subtask_index, subtask_meta) in subtask_metadata {
                files.extend(subtask_meta.file);
                blob_files.extend(subtask_meta.blob_files);
                if config.uses_two_phase_commit
                    && let Some(commit_data) = subtask_meta.commit_data
                {
                    commit_data_by_subtask.insert(subtask_index, commit_data);
                }
            }
            Ok(Some(GlobalKeyedTableTaskCheckpointMetadata {
                files,
                commit_data_by_subtask,
                blob_files,
            }))
        }
    }

    fn subtask_metadata_from_table(
        &self,
        _table_metadata: Self::TableCheckpointMessage,
    ) -> Result<Option<Self::TableSubtaskCheckpointMetadata>, StateError> {
        // this method is to inherit data dependencies from previous epochs, but this table is regenerated every epoch.
        Ok(None)
    }

    fn table_type() -> TableEnum {
        TableEnum::GlobalKeyValue
    }

    fn task_info(&self) -> Arc<TaskInfo> {
        self.task_info.clone()
    }

    fn files_to_keep(
        _config: Self::ConfigMessage,
        checkpoint: Self::TableCheckpointMessage,
    ) -> Result<std::collections::HashSet<String>, StateError> {
        Ok(checkpoint
            .files
            .into_iter()
            .chain(checkpoint.blob_files)
            .collect())
    }

    fn committing_data(
        config: Self::ConfigMessage,
        table_metadata: Self::TableCheckpointMessage,
    ) -> Option<HashMap<u32, Vec<u8>>> {
        if config.uses_two_phase_commit {
            Some(table_metadata.commit_data_by_subtask)
        } else {
            None
        }
    }

    async fn compact_data(
        _config: Self::ConfigMessage,
        _compaction_config: &CompactionConfig,
        _operator_metadata: &OperatorMetadata,
        _current_metadata: Self::TableCheckpointMessage,
    ) -> Result<Option<Self::TableCheckpointMessage>, StateError> {
        Ok(None)
    }

    fn apply_compacted_checkpoint(
        &self,
        _epoch: u32,
        _compacted_checkpoint: Self::TableSubtaskCheckpointMetadata,
        subtask_metadata: Self::TableSubtaskCheckpointMetadata,
    ) -> Result<Self::TableSubtaskCheckpointMetadata, StateError> {
        Ok(subtask_metadata)
    }
}

pub struct GlobalKeyedCheckpointer {
    table_name: String,
    epoch: u32,
    task_info: Arc<TaskInfo>,
    storage_provider: StorageProviderRef,
    latest_values: BTreeMap<Vec<u8>, Vec<u8>>,
    /// blob path -> chunks to write to it, in order
    blobs: BTreeMap<String, Vec<Bytes>>,
    commit_data: Option<Vec<u8>>,
    state_version: u32,
}

#[async_trait::async_trait]
impl TableEpochCheckpointer for GlobalKeyedCheckpointer {
    type SubTableCheckpointMessage = GlobalKeyedTableSubtaskCheckpointMetadata;

    async fn insert_data(&mut self, data: TableData) -> Result<(), StateError> {
        match data {
            TableData::RecordBatch(_) => {
                return Err(StateError::Other {
                    table: self.table_name.clone(),
                    error: "global keyed data expects KeyedData, not record batches".to_string(),
                });
            }
            TableData::CommitData { data } => {
                debug!("received commit data");
                // set commit data, failing if it was already set
                if self.commit_data.is_some() {
                    return Err(StateError::Other {
                        table: self.table_name.clone(),
                        error: "commit data already set for this epoch".to_string(),
                    });
                }
                self.commit_data = Some(data);
            }
            TableData::KeyedData { key, value } => {
                self.latest_values.insert(key, value);
            }
            TableData::Blob { path, chunks } => {
                self.blobs.entry(path).or_default().extend(chunks);
            }
        }
        Ok(())
    }

    async fn finish(
        self,
        _checkpoint: &CheckpointMessage,
    ) -> Result<Option<(Self::SubTableCheckpointMessage, usize)>, StateError> {
        let _start_time = to_micros(SystemTime::now());
        let (keys, values): (Vec<_>, Vec<_>) = self
            .latest_values
            .iter()
            .map(|(k, v)| (k.as_slice(), v.as_slice()))
            .unzip();
        let key_array = BinaryArray::from_vec(keys);
        let value_array = BinaryArray::from_vec(values);
        let batch = RecordBatch::try_new(
            GLOBAL_KEY_VALUE_SCHEMA.clone(),
            vec![Arc::new(key_array), Arc::new(value_array)],
        )?;

        let props = WriterProperties::builder()
            .set_compression(parquet::basic::Compression::ZSTD(ZstdLevel::default()))
            .set_statistics_enabled(EnabledStatistics::None)
            .set_key_value_metadata(
                CheckpointParquetMetadata {
                    state_version: self.state_version,
                }
                .into(),
            )
            .build();

        let cursor = Vec::new();
        let mut writer = ArrowWriter::try_new(cursor, batch.schema(), Some(props))?;
        writer.write(&batch)?;

        writer.flush()?;

        let parquet_bytes = writer.into_inner().unwrap();
        let mut bytes = parquet_bytes.len();
        let path = table_checkpoint_path(
            &self.task_info,
            &self.task_info.operator_id,
            &self.table_name,
            self.task_info.task_index as usize,
            self.epoch,
            false,
        );

        // the chunks are uploaded as-is, without being copied into a contiguous buffer
        let blobs: Vec<_> = self
            .blobs
            .into_iter()
            .map(|(path, chunks)| (path, PutPayload::from_iter(chunks)))
            .collect();
        bytes += blobs.iter().map(|(_, p)| p.content_length()).sum::<usize>();
        let blob_files = blobs.iter().map(|(path, _)| path.clone()).collect();

        let storage = &self.storage_provider;
        futures::try_join!(
            futures::future::try_join_all(blobs.into_iter().map(|(path, payload)| async move {
                storage.put_payload(&Path::from(path), payload).await
            })),
            storage.put(path.as_str(), parquet_bytes),
        )?;

        let _finish_time = to_micros(SystemTime::now());
        Ok(Some((
            GlobalKeyedTableSubtaskCheckpointMetadata {
                subtask_index: self.task_info.task_index,
                commit_data: self.commit_data,
                file: Some(path),
                blob_files,
            },
            bytes,
        )))
    }

    fn table_type() -> TableEnum {
        TableEnum::GlobalKeyValue
    }

    fn subtask_index(&self) -> u32 {
        self.task_info.task_index
    }
}

pub struct GlobalKeyedView<K: Key, V: Data> {
    table_name: String,
    data: HashMap<K, V>,
    state_tx: Sender<StateMessage>,
    version: u32,
    task_info: Arc<TaskInfo>,
    storage_provider: StorageProviderRef,
    /// (epoch, bytes written so far) for the blob object of the latest epoch passed to `put_blob`
    blob_cursor: Option<(u32, u64)>,
}

impl<K: Key, V: Data> GlobalKeyedView<K, V> {
    /// Get the table name and version for sending to the checkpointer.
    /// This allows the caller to send the version message without
    /// holding a reference to self across an await point.
    pub fn version_info(&self) -> (String, u32, Sender<StateMessage>) {
        (self.table_name.clone(), self.version, self.state_tx.clone())
    }

    pub async fn insert(&mut self, key: K, value: V) {
        self.state_tx
            .send(StateMessage::TableData {
                table: self.table_name.clone(),
                data: TableData::KeyedData {
                    key: bincode::encode_to_vec(&key, config::standard()).unwrap(),
                    value: bincode::encode_to_vec(&value, config::standard()).unwrap(),
                },
            })
            .await
            .unwrap();
        self.data.insert(key, value);
    }

    pub fn get_all(&self) -> &HashMap<K, V> {
        &self.data
    }

    pub fn get(&self, key: &K) -> Option<&V> {
        self.data.get(key)
    }

    pub fn take(&mut self) -> HashMap<K, V> {
        let mut data = HashMap::new();
        mem::swap(&mut data, &mut self.data);
        data
    }

    /// Stores `chunks` out of band and returns a reference to them, to be kept in a value in place
    /// of the data itself and resolved with [`Self::read_blobs`] on restore. This keeps large values
    /// from being copied through bincode and parquet, and out of every subtask's memory on restore.
    ///
    /// All blobs a subtask puts in an epoch are appended to one object that is written, alongside
    /// the subtask's table file, when the checkpoint for `epoch` completes; the chunks are held, not
    /// copied, until then. `epoch` must be that of the checkpoint being taken. As with values, which
    /// this table only keeps for the epoch they are inserted in, a blob belongs to the checkpoint
    /// that wrote it and must be put again on each checkpoint that should contain it.
    pub async fn put_blob(
        &mut self,
        epoch: u32,
        chunks: impl IntoIterator<Item = Bytes>,
    ) -> Result<BlobRef, StateError> {
        let chunks: Vec<Bytes> = chunks.into_iter().filter(|c| !c.is_empty()).collect();
        let len = chunks.iter().map(|c| c.len() as u64).sum();

        let offset = match self.blob_cursor {
            Some((e, offset)) if e == epoch => offset,
            Some((e, _)) if e > epoch => {
                return Err(StateError::Other {
                    table: self.table_name.clone(),
                    error: format!("put_blob called for epoch {epoch} after epoch {e}"),
                });
            }
            _ => 0,
        };

        let path = self.task_info.checkpoint_file_path_layout.table_blob_path(
            &self.task_info.job_id,
            &self.task_info.operator_id,
            &self.table_name,
            self.task_info.task_index as usize,
            epoch,
        );

        if len > 0 {
            self.state_tx
                .send(StateMessage::TableData {
                    table: self.table_name.clone(),
                    data: TableData::Blob {
                        path: path.clone(),
                        chunks,
                    },
                })
                .await
                .map_err(|_| StateError::Other {
                    table: self.table_name.clone(),
                    error: "state channel closed".to_string(),
                })?;
            self.blob_cursor = Some((epoch, offset + len));
        }

        Ok(BlobRef { path, offset, len })
    }

    /// Reads the data referenced by `refs`, returning one buffer per ref, in the same order. Each
    /// blob object is fetched once, however many refs point into it, and the returned buffers are
    /// slices of it.
    pub async fn read_blobs(&self, refs: &[BlobRef]) -> Result<Vec<Bytes>, StateError> {
        let mut paths: Vec<String> = refs
            .iter()
            .filter(|r| r.len > 0)
            .map(|r| r.path.clone())
            .collect();
        paths.sort_unstable();
        paths.dedup();

        let objects: HashMap<String, Bytes> = stream::iter(paths)
            .map(|path| {
                let storage = self.storage_provider.clone();
                async move {
                    let object = storage.get(path.as_str()).await?;
                    Ok::<_, StateError>((path, object))
                }
            })
            .buffer_unordered(MAX_CONCURRENT_BLOB_READS)
            .try_collect()
            .await?;

        refs.iter()
            .map(|r| {
                if r.len == 0 {
                    return Ok(Bytes::new());
                }
                let object = &objects[r.path.as_str()];
                let range = usize::try_from(r.offset)
                    .ok()
                    .zip(usize::try_from(r.len).ok())
                    .and_then(|(offset, len)| Some(offset..offset.checked_add(len)?))
                    .filter(|range| range.end <= object.len())
                    .ok_or_else(|| StateError::Other {
                        table: self.table_name.clone(),
                        error: format!(
                            "blob reference {r:?} is out of bounds for an object of {} bytes",
                            object.len()
                        ),
                    })?;
                Ok(object.slice(range))
            })
            .collect()
    }
}
