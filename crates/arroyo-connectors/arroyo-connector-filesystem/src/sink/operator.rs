use super::checkpoint::{self, FileData, FileToCommit, FilesCheckpointV3, InProgressFile};
use super::delta::{commit_files_to_delta, load_or_create_table};
use super::iceberg::IcebergTable;
use super::parquet::representitive_timestamp;
use super::partitioning::{Partitioner, PartitionerMode};
use super::rope::ByteRope;
use super::uploads::{FsResponse, UploadFuture};
use super::{
    BatchBufferingWriter, CommitState, FileTail, FinishedFile, FsEventLogger, RollingPolicy,
    add_suffix_prefix,
};
use crate::TableFormat;
use crate::config::{self, FilenameStrategy, NamingConfig};
use crate::sink::open_file::{CommitPreparation, OpenFile, PendingSingleFile};
use crate::sink::two_phase_committer::CommitStrategy;
use arrow::record_batch::RecordBatch;
use arrow::row::OwnedRow;
use arroyo_operator::context::{Collector, OperatorContext};
use arroyo_operator::operator::ArrowOperator;
use arroyo_operator::partitioned::PartitionedBatch;
use arroyo_rpc::errors::{DataflowError, DataflowResult, StateError};
use arroyo_rpc::grpc::rpc::{GlobalKeyedTableConfig, TableConfig, TableEnum};
use arroyo_rpc::{
    CheckpointEvent, SerializableBytes, connector_err, df::ArroyoSchemaRef, formats::Format,
};
use arroyo_state::tables::MigratableState;
use arroyo_state::tables::global_keyed_map::{BlobRef, GlobalKeyedView};
use arroyo_storage::StorageProvider;
use arroyo_types::{CheckpointBarrier, SignalMessage, TaskInfo, Watermark};
use async_trait::async_trait;
use bincode::config as bincode_config;
use datafusion::physical_expr::PhysicalExpr;
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use object_store::path::Path;
use prost::Message;
use std::any::Any;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use std::{env, fs, mem};
use tokio::sync::Mutex;
use tokio::task::{JoinError, JoinHandle};
use tracing::{debug, info, warn};
use ulid::Ulid;
use uuid::Uuid;

const DEFAULT_TARGET_PART_SIZE: usize = 32 * 1024 * 1024;

/// A subtask's recovery state stores the data for its in-progress files inline when there's no
/// more than this much of it; more is stored in a blob, which avoids copying it but costs an extra
/// object write per checkpoint.
const MAX_INLINE_RECOVERY_BYTES: usize = 1024 * 1024;

pub struct ActiveState<BBW: BatchBufferingWriter + 'static> {
    max_file_index: usize,
    // partition -> filename
    active_partitions: HashMap<Option<OwnedRow>, Arc<Path>>,
    // filename -> file writer
    open_files: HashMap<Arc<Path>, OpenFile<BBW>>,
    // single files pending local commit (PerSubtask strategy)
    pending_local_commits: Vec<PendingSingleFile>,
}

pub struct SinkConfig {
    config: config::FileSystemSink,
    format: Format,
    file_naming: NamingConfig,
    partitioner_mode: PartitionerMode,
    rolling_policies: Vec<RollingPolicy>,
    // consumed on start
    table_format: Option<TableFormat>,
}

impl SinkConfig {
    pub(super) fn target_part_size(&self) -> usize {
        self.config
            .multipart
            .target_part_size_bytes
            .map(|s| s as usize)
            .unwrap_or(DEFAULT_TARGET_PART_SIZE)
    }

    pub(super) fn minimum_multipart_size(&self) -> usize {
        self.config
            .multipart
            .minimum_multipart_size
            .unwrap_or_default() as usize
    }
}

pub struct SinkContext {
    storage_provider: Arc<StorageProvider>,
    partitioner: Arc<Partitioner>,
    schema: ArroyoSchemaRef,
    iceberg_schema: Option<iceberg::spec::SchemaRef>,
    task_info: Arc<TaskInfo>,
    commit_state: CommitState,
}

/// Reads the files' data from the recovery state, the inverse of [`store_file_data`]
async fn load_file_data(
    recovery_state: &GlobalKeyedView<usize, FilesCheckpointV3>,
    files: Vec<InProgressFile<FileData>>,
) -> DataflowResult<Vec<InProgressFile<ByteRope>>> {
    let blob_refs: Vec<_> = files
        .iter()
        .flat_map(|f| f.data.blob_refs())
        .cloned()
        .collect();
    // one buffer per blob ref, in order
    let mut blobs = recovery_state.read_blobs(&blob_refs).await?.into_iter();

    let mut loaded = Vec::with_capacity(files.len());
    for f in files {
        let data = match &f.data {
            FileData::Inline(bytes) => ByteRope::from(bytes.0.clone()),
            FileData::Segments { .. } => f
                .data
                .blob_refs()
                .map(|blob| {
                    blobs.next().ok_or_else(|| {
                        connector_err!(Internal, NoRetry, "no data read for blob {:?}", blob)
                    })
                })
                .collect::<DataflowResult<_>>()?,
        };
        loaded.push(f.map_data(|_| data));
    }
    Ok(loaded)
}

/// Converts the files' data into the form stored in the recovery state: inline if there's little
/// of it, otherwise as segments of the epoch's blob, which share the buffers rather than copying
/// them.
async fn store_file_data(
    recovery_state: &mut GlobalKeyedView<usize, FilesCheckpointV3>,
    epoch: u32,
    files: Vec<InProgressFile<FileTail>>,
) -> DataflowResult<Vec<InProgressFile<FileData>>> {
    let inline = files.iter().map(|f| f.data.len()).sum::<usize>() <= MAX_INLINE_RECOVERY_BYTES;

    let mut stored = Vec::with_capacity(files.len());
    for mut f in files {
        let tail = mem::take(&mut f.data);
        let data = if inline {
            FileData::Inline(SerializableBytes(tail.into_rope().to_bytes()))
        } else {
            FileData::Segments {
                stream: put_segment(recovery_state, epoch, tail.buffered)
                    .await?
                    .into_iter()
                    .collect(),
                trailer: put_segment(recovery_state, epoch, tail.trailer).await?,
            }
        };
        stored.push(f.map_data(|_| data));
    }
    Ok(stored)
}

/// Appends `data` to the epoch's blob, unless it's empty
async fn put_segment(
    recovery_state: &mut GlobalKeyedView<usize, FilesCheckpointV3>,
    epoch: u32,
    data: ByteRope,
) -> DataflowResult<Option<BlobRef>> {
    if data.is_empty() {
        return Ok(None);
    }
    Ok(Some(recovery_state.put_blob(epoch, data).await?))
}

/// test utility to precisely cause failures
fn maybe_cause_failure(test_case: &str) {
    if !cfg!(debug_assertions) {
        return;
    }

    if env::var("FS_FAILURE_TESTING").is_ok()
        && fs::read("/tmp/fail")
            .unwrap_or_default()
            .starts_with(test_case.as_bytes())
    {
        panic!("intentionally failing due to {test_case}");
    }
}

impl SinkContext {
    pub async fn new(
        config: &mut SinkConfig,
        schema: ArroyoSchemaRef,
        task_info: Arc<TaskInfo>,
    ) -> DataflowResult<Self> {
        let mut table_format = config
            .table_format
            .take()
            .expect("table format has already been consumed");

        let provider = table_format
            .get_storage_provider(
                task_info.clone(),
                &config.config,
                &schema.schema_without_timestamp(),
            )
            .await?;

        let mut iceberg_schema = None;

        let commit_state = match table_format {
            TableFormat::Delta => CommitState::DeltaLake {
                last_version: -1,
                table: Box::new(
                    load_or_create_table(&provider, &schema.schema_without_timestamp())
                        .await
                        .map_err(|e| {
                            connector_err!(
                                User,
                                NoRetry,
                                source: e,
                                "failed to load or create delta table"
                            )
                        })?,
                ),
            },
            TableFormat::Iceberg(mut table) => {
                let t = table
                    .load_or_create(task_info.clone(), &schema.schema)
                    .await?;
                iceberg_schema = Some(t.metadata().current_schema().clone());
                CommitState::Iceberg(Some(table))
            }
            TableFormat::None => CommitState::VanillaParquet,
        };

        Ok(SinkContext {
            storage_provider: Arc::new(provider),
            partitioner: Arc::new(Partitioner::new(
                config.partitioner_mode.clone(),
                &schema.schema,
            )?),
            schema,
            iceberg_schema,
            task_info: task_info.clone(),
            commit_state,
        })
    }
}

impl<BBW: BatchBufferingWriter> ActiveState<BBW> {
    fn next_file_path(
        &mut self,
        config: &SinkConfig,
        context: &SinkContext,
        partition: &Option<OwnedRow>,
    ) -> String {
        let filename_strategy = config.file_naming.strategy.unwrap_or_default();

        // This forms the base for naming files depending on strategy
        let filename_base = match filename_strategy {
            FilenameStrategy::Serial => {
                format!(
                    "{:>05}-{:>03}",
                    self.max_file_index, context.task_info.task_index
                )
            }
            FilenameStrategy::Ulid => Ulid::new().to_string(),
            FilenameStrategy::Uuid => Uuid::new_v4().to_string(),
            FilenameStrategy::UuidV7 => Uuid::now_v7().to_string(),
        };

        let mut filename = add_suffix_prefix(
            filename_base,
            config.file_naming.prefix.as_ref(),
            config.file_naming.suffix.as_ref().unwrap(),
        );

        if let Some(partition) = partition
            && let Some(hive) = context.partitioner.hive_path(partition)
        {
            filename = format!("{hive}/{filename}");
        }

        filename
    }

    fn get_or_create_file(
        &mut self,
        config: &SinkConfig,
        logger: FsEventLogger,
        context: &SinkContext,
        partition: &Option<OwnedRow>,
        representative_ts: SystemTime,
    ) -> DataflowResult<&mut OpenFile<BBW>> {
        let file = self
            .active_partitions
            .get(partition)
            .and_then(|f| self.open_files.get(f));

        if file.is_none() || !file.unwrap().is_writable() {
            let file_path = self.next_file_path(config, context, partition);
            let path = Arc::new(Path::from(file_path));

            let batch_writer = BBW::new(
                &config.config,
                config.format.clone(),
                context.schema.clone(),
                context.iceberg_schema.clone(),
                logger.clone(),
            )?;

            let open_file = OpenFile::new(
                path.clone(),
                batch_writer,
                logger,
                context.storage_provider.clone(),
                representative_ts,
                config,
            );

            self.active_partitions
                .insert(partition.clone(), path.clone());
            self.open_files.insert(path, open_file);

            self.max_file_index += 1;
        }

        let file_path = self.active_partitions.get(partition).unwrap();
        Ok(self.open_files.get_mut(file_path).unwrap())
    }
}

pub struct FileSystemSinkV2<BBW: BatchBufferingWriter + 'static> {
    config: SinkConfig,

    context: Option<SinkContext>,

    // state
    active: ActiveState<BBW>,
    upload: UploadState,

    event_logger: FsEventLogger,
    watermark: Option<SystemTime>,

    iceberg_commit: Arc<Mutex<Option<IcebergCommit>>>,
    // the final checkpoint's epoch, whose commit must finish before the operator exits
    stopping_epoch: Option<u32>,
}

struct IcebergCommit {
    epoch: u32,
    handle: JoinHandle<DataflowResult<Box<IcebergTable>>>,
}

impl Drop for IcebergCommit {
    fn drop(&mut self) {
        // don't leave the commit running if the operator is torn down
        self.handle.abort();
    }
}

type IcebergCommitResult = (u32, Result<DataflowResult<Box<IcebergTable>>, JoinError>);

async fn wait_for_commit(commit: Arc<Mutex<Option<IcebergCommit>>>) -> IcebergCommitResult {
    let mut guard = commit.lock().await;
    let Some(c) = guard.as_mut() else {
        return futures::future::pending().await;
    };
    let result = (&mut c.handle).await;
    (guard.take().unwrap().epoch, result)
}

struct UploadState {
    pending_uploads: Arc<Mutex<FuturesUnordered<UploadFuture>>>,
    files_to_commit: Vec<FileToCommit>,
}

impl UploadState {
    async fn roll_file_if_ready<BBW: BatchBufferingWriter>(
        &mut self,
        policies: &[RollingPolicy],
        watermark: Option<SystemTime>,
        f: &mut OpenFile<BBW>,
    ) -> DataflowResult<bool> {
        Ok(
            if f.is_writable()
                && let Some(p) = policies.iter().find(|p| p.should_roll(&f.stats, watermark))
            {
                debug!(file = ?f.path, policy = ?p, message = "rolling file due to policy");

                let futures = f.close()?;

                let mut ps = self.pending_uploads.lock().await;
                ps.extend(futures);
                true
            } else {
                false
            },
        )
    }
}

impl<BBW: BatchBufferingWriter + Send + 'static> FileSystemSinkV2<BBW> {
    pub fn new(
        config: config::FileSystemSink,
        table_format: TableFormat,
        format: Format,
        partitioner_mode: PartitionerMode,
        connection_id: Option<String>,
    ) -> Self {
        let mut file_naming = config.file_naming.clone();
        if file_naming.suffix.is_none() {
            file_naming.suffix = Some(BBW::suffix_for_format(&format).to_owned());
        }

        let connection_id_str = connection_id.clone().unwrap_or_default();
        let output_format = format.name();
        let table_format_name = table_format.name();

        Self {
            config: SinkConfig {
                rolling_policies: RollingPolicy::from_file_settings(&config),
                config,
                format,
                table_format: Some(table_format),
                file_naming,
                partitioner_mode,
            },
            context: None,
            active: ActiveState {
                active_partitions: HashMap::new(),
                open_files: HashMap::new(),
                max_file_index: 0,
                pending_local_commits: vec![],
            },
            upload: UploadState {
                pending_uploads: Arc::new(Mutex::new(FuturesUnordered::new())),
                files_to_commit: Vec::new(),
            },
            event_logger: FsEventLogger {
                task_info: None,
                connection_id: connection_id_str.into(),
                output_format,
                table_format: table_format_name,
            },
            watermark: None,
            iceberg_commit: Arc::new(Mutex::new(None)),
            stopping_epoch: None,
        }
    }

    fn commit_strategy(&self) -> CommitStrategy {
        match self.context.as_ref().unwrap().commit_state {
            CommitState::DeltaLake { .. } | CommitState::Iceberg(_) => CommitStrategy::PerOperator,
            CommitState::VanillaParquet => CommitStrategy::PerSubtask,
        }
    }

    async fn process_upload_result(&mut self, result: FsResponse) -> DataflowResult<()> {
        let Some(file) = self.active.open_files.get_mut(&result.path) else {
            warn!("received multipart init for unknown file: {}", result.path);
            return Ok(());
        };

        let futures = self.upload.pending_uploads.lock().await;
        for future in file.handle_event(result.data)? {
            futures.push(future);
        }

        Ok(())
    }

    async fn flush_pending_uploads(&mut self) -> DataflowResult<()> {
        let mut count = 0;
        loop {
            let result = {
                let mut uploads = self.upload.pending_uploads.lock().await;
                if uploads.is_empty() {
                    info!("flush_pending_uploads: completed after {} uploads", count);
                    break;
                }
                debug!(
                    "flush_pending_uploads: waiting for upload (have {} pending)",
                    uploads.len()
                );
                uploads.next().await
            };

            if let Some(result) = result {
                count += 1;
                self.process_upload_result(result?).await?;
            }
        }
        Ok(())
    }

    async fn finish_iceberg_commit(
        &mut self,
        (epoch, result): IcebergCommitResult,
        ctx: &mut OperatorContext,
    ) -> DataflowResult<()> {
        let table = result.map_err(|e| {
            connector_err!(Internal, WithBackoff, "iceberg commit task failed: {e}")
        })??;

        if let CommitState::Iceberg(t) = &mut self.context.as_mut().unwrap().commit_state {
            *t = Some(table);
        }

        send_commit_ack(ctx, epoch).await;
        Ok(())
    }

    async fn wait_for_iceberg_commit(&mut self, ctx: &mut OperatorContext) -> DataflowResult<()> {
        if self.iceberg_commit.lock().await.is_none() {
            return Ok(());
        }

        let result = wait_for_commit(self.iceberg_commit.clone()).await;
        self.finish_iceberg_commit(result, ctx).await
    }

    /// Get the delta version if using Delta Lake.
    fn delta_version(&self) -> i64 {
        match &self.context.as_ref().unwrap().commit_state {
            CommitState::DeltaLake { last_version, .. } => *last_version,
            _ => -1,
        }
    }

    async fn write_partitions(
        &mut self,
        partitions: Vec<(Option<OwnedRow>, RecordBatch)>,
    ) -> DataflowResult<()> {
        let timestamp_index = self.context.as_ref().unwrap().schema.timestamp_index;
        for (partition_key, sub_batch) in partitions {
            let representative_timestamp =
                representitive_timestamp(sub_batch.column(timestamp_index)).map_err(|e| {
                    connector_err!(
                        Internal,
                        NoRetry,
                        source: e,
                        "failed to get representative timestamp"
                    )
                })?;

            let file = self.active.get_or_create_file(
                &self.config,
                self.event_logger.clone(),
                self.context.as_ref().unwrap(),
                &partition_key,
                representative_timestamp,
            )?;
            let future = file.add_batch(&sub_batch)?;

            if let Some(future) = future {
                let futures = self.upload.pending_uploads.lock().await;
                futures.push(future);
            }

            if self
                .upload
                .roll_file_if_ready(&self.config.rolling_policies, self.watermark, file)
                .await?
            {
                self.active.active_partitions.remove(&partition_key);
            }
        }

        Ok(())
    }
}

#[async_trait]
impl<BBW: BatchBufferingWriter + Send + 'static> ArrowOperator for FileSystemSinkV2<BBW> {
    fn name(&self) -> String {
        "filesystem_sink".to_string()
    }

    fn tables(&self) -> HashMap<String, TableConfig> {
        let mut tables = arroyo_state::global_table_config_with_version(
            "r",
            "recovery data",
            FilesCheckpointV3::VERSION,
        );
        tables.insert(
            "p".into(),
            TableConfig {
                table_type: TableEnum::GlobalKeyValue.into(),
                config: GlobalKeyedTableConfig {
                    table_name: "p".into(),
                    description: "pre-commit data".into(),
                    uses_two_phase_commit: true,
                }
                .encode_to_vec(),
                state_version: 1,
            },
        );
        tables
    }

    fn is_committing(&self) -> bool {
        true
    }

    fn tick_interval(&self) -> Option<Duration> {
        Some(Duration::from_secs(1))
    }

    async fn on_start(&mut self, ctx: &mut OperatorContext) -> DataflowResult<()> {
        let schema = ctx.in_schemas.first().unwrap().clone();
        self.event_logger.task_info = Some(ctx.task_info.clone());
        self.context =
            Some(SinkContext::new(&mut self.config, schema, ctx.task_info.clone()).await?);

        let recovery_state: &mut GlobalKeyedView<usize, FilesCheckpointV3> = ctx
            .table_manager
            .get_global_keyed_state_migratable("r")
            .await?;
        let state = recovery_state.take();

        for s in state.values() {
            self.active.max_file_index = self.active.max_file_index.max(s.file_index);
        }

        if ctx.task_info.task_index == 0 {
            let files = state.into_values().flat_map(|s| s.open_files).collect();

            for f in load_file_data(recovery_state, files).await? {
                debug!(path = f.path, buffered_size = f.data.len(),
                    state = ?f.state, "recovering and finishing open file");

                let mut open_file = OpenFile::from_checkpoint(
                    f,
                    self.context.as_ref().unwrap().storage_provider.clone(),
                    &self.config,
                    self.event_logger.clone(),
                )?;
                self.upload
                    .pending_uploads
                    .lock()
                    .await
                    .extend(open_file.close()?);
                self.active
                    .open_files
                    .insert(open_file.path.clone(), open_file);
            }

            let pre_commit_state: &mut GlobalKeyedView<String, FileToCommit> = ctx
                .table_manager
                .get_global_keyed_state("p")
                .await
                .expect("should be able to get table");

            for f in pre_commit_state.take().into_values() {
                let open_file = OpenFile::from_commit(
                    f,
                    self.context.as_ref().unwrap().storage_provider.clone(),
                    &self.config,
                    self.event_logger.clone(),
                )?;
                self.active
                    .open_files
                    .insert(open_file.path.clone(), open_file);
            }
        }

        maybe_cause_failure("after_start");

        Ok(())
    }

    async fn process_batch(
        &mut self,
        batch: RecordBatch,
        _ctx: &mut OperatorContext,
        _collector: &mut dyn Collector,
    ) -> DataflowResult<()> {
        let partitioner = &self.context.as_ref().unwrap().partitioner;

        let partitions: Vec<(Option<OwnedRow>, RecordBatch)> = if partitioner.is_partitioned() {
            partitioner
                .partition(&batch)?
                .into_iter()
                .map(|(k, b)| (Some(k), b))
                .collect()
        } else {
            vec![(None, batch)]
        };

        self.write_partitions(partitions).await
    }

    fn fallback_partition_exprs(&self) -> Option<Vec<Arc<dyn PhysicalExpr>>> {
        self.context.as_ref()?.partitioner.partition_exprs()
    }

    fn flush_before_watermark(&self) -> bool {
        self.config.config.rolling_policy.watermark_expiration
    }

    async fn process_partitioned(
        &mut self,
        batch: PartitionedBatch,
        _: &mut OperatorContext,
        _: &mut dyn Collector,
    ) -> DataflowResult<()> {
        let partitions = batch
            .iter()
            .map(|p| (Some(p.key.owned()), p.batch))
            .collect();
        self.write_partitions(partitions).await
    }

    fn future_to_poll(
        &mut self,
    ) -> Option<Pin<Box<dyn Future<Output = Box<dyn Any + Send>> + Send>>> {
        let futures = self.upload.pending_uploads.clone();
        let commit = self.iceberg_commit.clone();

        let uploads = async move {
            let mut guard = futures.lock().await;

            if guard.is_empty() {
                // No pending uploads - wait indefinitely
                // Will be canceled when checkpoint/new batch arrives
                drop(guard);
                futures::future::pending::<()>().await;
                unreachable!()
            }

            // Poll the next upload to completion
            let result: Option<DataflowResult<FsResponse>> = guard.next().await;
            result
        };

        Some(Box::pin(async move {
            tokio::select! {
                result = uploads => Box::new(result) as Box<dyn Any + Send>,
                result = wait_for_commit(commit) => Box::new(result),
            }
        }))
    }

    async fn handle_future_result(
        &mut self,
        result: Box<dyn Any + Send>,
        ctx: &mut OperatorContext,
        _collector: &mut dyn Collector,
    ) -> DataflowResult<()> {
        let result = match result.downcast::<IcebergCommitResult>() {
            Ok(commit) => return self.finish_iceberg_commit(*commit, ctx).await,
            Err(result) => result,
        };

        let result: Option<DataflowResult<FsResponse>> = *result
            .downcast()
            .map_err(|_| connector_err!(Internal, NoRetry, "failed to downcast future result"))?;

        match result {
            None => Ok(()), // FuturesUnordered was empty
            Some(Err(e)) => Err(e),
            Some(Ok(upload_result)) => self.process_upload_result(upload_result).await,
        }
    }

    async fn handle_watermark(
        &mut self,
        watermark: Watermark,
        _ctx: &mut OperatorContext,
        _collector: &mut dyn Collector,
    ) -> DataflowResult<Option<Watermark>> {
        if let Watermark::EventTime(ts) = watermark {
            self.watermark = Some(ts);
        }

        Ok(Some(watermark))
    }

    async fn handle_checkpoint(
        &mut self,
        barrier: CheckpointBarrier,
        ctx: &mut OperatorContext,
        _collector: &mut dyn Collector,
    ) -> DataflowResult<()> {
        // if stopping, close all open files
        if barrier.then_stop {
            self.stopping_epoch = Some(barrier.epoch);
            let pending = self.upload.pending_uploads.lock().await;
            for f in self.active.open_files.values_mut() {
                for fut in f.close()? {
                    pending.push(fut);
                }
            }
        }

        let commit_strategy = self.commit_strategy();

        maybe_cause_failure("checkpoint_start");

        // then we wait for all pending uploads to finish
        self.flush_pending_uploads().await?;

        maybe_cause_failure("after_flush");

        let mut open_files = vec![];
        let mut files_ready_to_commit = vec![];

        for (file_path, file) in &mut self.active.open_files {
            if file.ready_to_finalize() {
                files_ready_to_commit.push(file.path.clone());
            } else {
                let chk = file.as_checkpoint()?;
                debug!(
                    path = ?file_path,
                    state = ?chk.state,
                    "checkpointing in-progress file",
                );
                open_files.push(chk);
            }
        }

        maybe_cause_failure("after_finalize");

        let mut files_to_commit = vec![];
        mem::swap(&mut self.upload.files_to_commit, &mut files_to_commit);

        let mut upload_futures = FuturesUnordered::new();

        for path in files_ready_to_commit {
            let file = self.active.open_files.remove(&path).unwrap();
            match file.prepare_for_commit(commit_strategy)? {
                CommitPreparation::Serializable(ftc) => {
                    files_to_commit.push(ftc);
                }
                CommitPreparation::UploadThenSerialize(fut) => {
                    upload_futures.push(fut);
                }
                CommitPreparation::LocalCommit(pending) => {
                    open_files.push(pending.as_checkpoint());
                    self.active.pending_local_commits.push(pending);
                }
            }
        }

        // Wait for PerOperator single file uploads to complete
        while let Some(result) = upload_futures.next().await {
            files_to_commit.push(result?);
        }

        // Save recovery state
        let recovery_state: &mut GlobalKeyedView<usize, FilesCheckpointV3> = ctx
            .table_manager
            .get_global_keyed_state_migratable("r")
            .await?;

        let checkpoint = FilesCheckpointV3 {
            open_files: store_file_data(recovery_state, barrier.epoch, open_files).await?,
            file_index: self.active.max_file_index,
            delta_version: self.delta_version(),
        };

        recovery_state
            .insert(ctx.task_info.task_index as usize, checkpoint)
            .await;

        // Handle pre-commit data
        let serialized =
            bincode::encode_to_vec(&files_to_commit, bincode_config::standard()).unwrap();
        ctx.table_manager
            .insert_committing_data("p", serialized)
            .await;

        maybe_cause_failure("after_checkpoint");
        Ok(())
    }

    async fn handle_commit(
        &mut self,
        epoch: u32,
        commit_data: &HashMap<String, HashMap<u32, Vec<u8>>>,
        ctx: &mut OperatorContext,
    ) -> DataflowResult<()> {
        maybe_cause_failure("commit_start");

        // upload single files in PerSubtask mode
        let mut uploads = FuturesUnordered::new();
        for pending in self.active.pending_local_commits.drain(..) {
            uploads.push(pending.finalize());
        }

        while let Some(result) = uploads.next().await {
            let _ = result?;
        }

        if ctx.task_info.task_index == 0 {
            let files_to_commit: Vec<_> = commit_data
                .get("p")
                .ok_or_else(|| {
                    DataflowError::StateError(StateError::NoRegisteredTable {
                        table: "p".to_string(),
                    })
                })?
                .values()
                .flat_map(|serialized| {
                    let v: Vec<FileToCommit> =
                        bincode::decode_from_slice(serialized, bincode_config::standard())
                            .unwrap()
                            .0;
                    v
                })
                .collect();

            // Separate single files (already uploaded) from multipart files (need finalization)
            let mut finished_files = vec![];
            let mut multipart_files = vec![];

            for file in files_to_commit {
                debug!(path = ?file.path, data = ?file.typ, "Processing file for commit");

                match file.typ {
                    checkpoint::FileToCommitType::Single { total_size } => {
                        // Single files are already uploaded during checkpoint,
                        // just add them directly to finished_files
                        finished_files.push(FinishedFile {
                            filename: file.path,
                            // unused, retained for backwards compatibility
                            partition: None,
                            size: total_size,
                            metadata: file.iceberg_metadata,
                        });
                    }
                    checkpoint::FileToCommitType::Multipart { .. } => {
                        multipart_files.push(file);
                    }
                }
            }

            // Finalize multipart uploads
            let context = self.context.as_ref().unwrap();
            // Only skip missing outputs for plain files, not table formats.
            let skip_missing_output = matches!(context.commit_state, CommitState::VanillaParquet);
            let mut futures = FuturesUnordered::new();
            let mut files = HashMap::new();
            for file in multipart_files {
                let mut file: OpenFile<BBW> = OpenFile::from_commit(
                    file,
                    context.storage_provider.clone(),
                    &self.config,
                    self.event_logger.clone(),
                )?;
                futures.push(file.finalize(skip_missing_output)?);
                files.insert(file.path.clone(), file);
            }

            // wait for multipart files to be finalized
            while let Some(event) = futures.next().await {
                let event = event?;
                let file = files.get_mut(&event.path).ok_or_else(|| {
                    connector_err!(
                        Internal,
                        WithBackoff,
                        "received file event for unknown file during committing: {}",
                        event.path
                    )
                })?;
                futures.extend(file.handle_event(event.data)?);
            }

            if !files.is_empty() {
                maybe_cause_failure("commit_after_finalize");
            }

            maybe_cause_failure("commit_middle");

            // Add finalized multipart files to finished_files
            for f in files.into_values() {
                let filename = f.path.to_string();
                let (total_size, metadata) = f.metadata_for_closed()?;

                finished_files.push(FinishedFile {
                    filename,
                    partition: None,
                    size: total_size,
                    metadata,
                })
            }

            // finally, commit them if we're using a table format
            match &mut self.context.as_mut().unwrap().commit_state {
                CommitState::DeltaLake {
                    last_version,
                    table,
                } => {
                    if let Some(new_version) = commit_files_to_delta(
                        &finished_files,
                        table,
                        *last_version,
                    )
                        .await
                        .map_err(
                            |e| connector_err!(External, WithBackoff, source: e, "failed to commit to delta: {e}"),
                        )? {
                        *last_version = new_version;
                    }
                }
                CommitState::Iceberg(table) => {
                    let mut table = table.take().expect("iceberg commit already in progress");
                    let handle = tokio::spawn(async move {
                        table.commit(epoch, &finished_files).await?;
                        Ok(table)
                    });
                    *self.iceberg_commit.lock().await = Some(IcebergCommit { epoch, handle });

                    // otherwise, we'll ack in handle_future_result once the commit finishes
                    if self.stopping_epoch == Some(epoch) {
                        self.wait_for_iceberg_commit(ctx).await?;
                    }
                    return Ok(());
                }
                CommitState::VanillaParquet => {
                    // Nothing to do
                }
            }
        }

        send_commit_ack(ctx, epoch).await;
        Ok(())
    }

    async fn on_close(
        &mut self,
        _final_message: &Option<SignalMessage>,
        ctx: &mut OperatorContext,
        _collector: &mut dyn Collector,
    ) -> DataflowResult<()> {
        self.wait_for_iceberg_commit(ctx).await
    }

    async fn handle_tick(
        &mut self,
        _tick: u64,
        _ctx: &mut OperatorContext,
        _collector: &mut dyn Collector,
    ) -> DataflowResult<()> {
        let mut to_remove = vec![];
        for (partition, path) in self.active.active_partitions.iter() {
            let Some(of) = self.active.open_files.get_mut(path) else {
                warn!(file = ?path, "file referenced in active_partitions is missing from open_files!");
                to_remove.push(partition.clone());
                continue;
            };

            if self
                .upload
                .roll_file_if_ready(&self.config.rolling_policies, self.watermark, of)
                .await?
            {
                to_remove.push(partition.clone());
            }
        }

        for p in to_remove {
            self.active.active_partitions.remove(&p);
        }

        Ok(())
    }
}

async fn send_commit_ack(ctx: &mut OperatorContext, epoch: u32) {
    maybe_cause_failure("commit_before_ack");

    ctx.control_tx
        .send(arroyo_rpc::ControlResp::CheckpointEvent(CheckpointEvent {
            checkpoint_epoch: epoch as u64,
            operator_idx: ctx.task_info.operator_idx,
            operator_id: ctx.task_info.operator_id.clone(),
            subtask_idx: ctx.task_info.task_index,
            time: SystemTime::now(),
            event_type: arroyo_rpc::grpc::rpc::TaskCheckpointEventType::FinishedCommit,
        }))
        .await
        .expect("sent commit event");

    maybe_cause_failure("commit_after_ack");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sink::checkpoint::InProgressFileState;
    use arroyo_state::tables::ErasedTable;
    use arroyo_state::tables::global_keyed_map::GlobalKeyedTable;
    use arroyo_state::{StateMessage, TableData};
    use arroyo_types::get_test_task_info;
    use bytes::Bytes;
    use tokio::sync::mpsc;

    async fn recovery_view(
        dir: &std::path::Path,
    ) -> (
        GlobalKeyedView<usize, FilesCheckpointV3>,
        mpsc::Receiver<StateMessage>,
        Arc<StorageProvider>,
    ) {
        let storage = Arc::new(
            StorageProvider::for_url(&format!("file://{}/", dir.display()))
                .await
                .unwrap(),
        );
        let config = arroyo_state::global_table_config_with_version(
            "r",
            "recovery data",
            FilesCheckpointV3::VERSION,
        )
        .remove("r")
        .unwrap();
        let table = GlobalKeyedTable::from_config(
            config,
            Arc::new(get_test_task_info()),
            storage.clone(),
            None,
        )
        .unwrap();
        let (tx, rx) = mpsc::channel(16);
        let view = table.memory_view_migratable(tx).await.unwrap();
        (view, rx, storage)
    }

    fn file(path: &str, buffered: &[Bytes], trailer: &'static [u8]) -> InProgressFile<FileTail> {
        InProgressFile {
            path: path.to_string(),
            total_size: 0,
            data: FileTail {
                buffered: buffered.iter().cloned().collect(),
                trailer: Bytes::from_static(trailer).into(),
            },
            metadata: None,
            state: InProgressFileState::New,
        }
    }

    fn expected_data(files: &[InProgressFile<FileTail>]) -> Vec<(String, Bytes)> {
        files
            .iter()
            .map(|f| (f.path.clone(), f.data.clone().into_rope().to_bytes()))
            .collect()
    }

    fn loaded_data(files: &[InProgressFile<ByteRope>]) -> Vec<(String, Bytes)> {
        files
            .iter()
            .map(|f| (f.path.clone(), f.data.to_bytes()))
            .collect()
    }

    #[tokio::test]
    async fn small_file_data_is_stored_inline() {
        let dir = tempfile::tempdir().unwrap();
        let (mut view, mut rx, _) = recovery_view(dir.path()).await;
        let files = vec![
            file(
                "a",
                &[Bytes::from_static(b"ab"), Bytes::from_static(b"c")],
                b"footer",
            ),
            file("b", &[], b""),
        ];
        let expected = expected_data(&files);

        let stored = store_file_data(&mut view, 1, files).await.unwrap();
        assert!(stored.iter().all(|f| matches!(f.data, FileData::Inline(_))));
        assert!(rx.try_recv().is_err(), "no blob should be written");

        let loaded = load_file_data(&view, stored).await.unwrap();
        assert_eq!(loaded_data(&loaded), expected);
    }

    #[tokio::test]
    async fn large_file_data_is_stored_as_segments_without_copying() {
        let dir = tempfile::tempdir().unwrap();
        let (mut view, mut rx, storage) = recovery_view(dir.path()).await;
        let big = Bytes::from(vec![7u8; MAX_INLINE_RECOVERY_BYTES]);
        let files = vec![
            file("a", &[Bytes::from_static(b"head"), big.clone()], b"footer"),
            file("empty", &[], b""),
            file("b", &[Bytes::from_static(b"tail")], b""),
        ];
        let expected = expected_data(&files);

        let stored = store_file_data(&mut view, 1, files).await.unwrap();
        let segments: Vec<_> = stored
            .iter()
            .map(|f| match &f.data {
                FileData::Segments { stream, trailer } => (stream.clone(), trailer.clone()),
                FileData::Inline(_) => panic!("expected segments for {}", f.path),
            })
            .collect();

        // every range is in the epoch's one blob object, one after another
        let a_len = MAX_INLINE_RECOVERY_BYTES as u64 + 4;
        let (a_stream, a_trailer) = &segments[0];
        let path = &a_stream[0].path;
        let range = |r: &BlobRef| {
            assert_eq!(&r.path, path);
            (r.offset, r.len)
        };
        assert_eq!(a_stream.iter().map(range).collect::<Vec<_>>(), [(0, a_len)]);
        assert_eq!(a_trailer.as_ref().map(range), Some((a_len, 6)));
        assert_eq!(segments[1], (vec![], None));
        let (b_stream, b_trailer) = &segments[2];
        assert_eq!(
            b_stream.iter().map(range).collect::<Vec<_>>(),
            [(a_len + 6, 4)]
        );
        assert_eq!(*b_trailer, None);

        // the chunks handed to the state backend are the writer's buffers, not copies
        let mut chunks = vec![];
        while let Ok(msg) = rx.try_recv() {
            let StateMessage::TableData {
                data: TableData::Blob { path, chunks: c },
                ..
            } = msg
            else {
                panic!("unexpected message {msg:?}");
            };
            assert_eq!(path, a_stream[0].path);
            chunks.extend(c);
        }
        assert!(chunks.iter().any(|c| c.as_ptr() == big.as_ptr()));

        // write the blob object as the checkpoint would, then restore from it
        let object: ByteRope = chunks.into_iter().collect();
        storage
            .put_payload(
                &object_store::path::Path::from(a_stream[0].path.as_str()),
                object.into(),
            )
            .await
            .unwrap();

        let loaded = load_file_data(&view, stored).await.unwrap();
        assert_eq!(loaded_data(&loaded), expected);
    }
}
