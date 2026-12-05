use anyhow::{Context as _, bail};
use async_trait::async_trait;
use bincode::{Decode, Encode};
use futures::FutureExt;
use governor::{Quota, RateLimiter as GovernorRateLimiter};
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer};
use rdkafka::{ClientConfig, Message as KMessage, Offset, TopicPartitionList};
use std::collections::HashMap;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;
use tokio::select;
use tokio::time::MissedTickBehavior;
use tracing::{debug, error, info, warn};

use arroyo_formats::de::FieldValueType;
use arroyo_operator::SourceFinishType;
use arroyo_operator::context::{SourceCollector, SourceContext};
use arroyo_operator::operator::SourceOperator;
use arroyo_rpc::errors::DataflowResult;
use arroyo_rpc::formats::{BadData, Format, Framing};
use arroyo_rpc::grpc::rpc::TableConfig;
use arroyo_rpc::schema_resolver::SchemaResolver;
use arroyo_rpc::{ControlMessage, MetadataField, connector_err, grpc::rpc::StopMode};
use arroyo_types::*;

use super::{Context, SourceOffset, StreamConsumer};

#[cfg(test)]
mod test;

pub struct KafkaSourceFunc {
    pub topic: String,
    pub bootstrap_servers: String,
    pub group_id: Option<String>,
    pub group_id_prefix: Option<String>,
    pub offset_mode: SourceOffset,
    pub format: Format,
    pub framing: Option<Framing>,
    pub bad_data: Option<BadData>,
    pub schema_resolver: Option<Arc<dyn SchemaResolver + Sync>>,
    pub client_configs: HashMap<String, String>,
    pub context: Context,
    pub messages_per_second: NonZeroU32,
    pub metadata_fields: Vec<MetadataField>,
}

#[derive(Copy, Clone, Debug, Encode, Decode, PartialEq, PartialOrd)]
pub struct KafkaState {
    partition: i32,
    offset: i64,
}

impl KafkaSourceFunc {
    /// Creates the consumer, assigns our partitions and returns, for every assigned
    /// partition, the offset of the next record that will be read from it.
    ///
    /// Every assigned partition gets a concrete position here, even the ones that
    /// will not receive a record during this run, so that every checkpoint describes
    /// the complete assignment (see the checkpoint handling in `run_int`).
    async fn get_consumer(
        &mut self,
        ctx: &mut SourceContext,
    ) -> anyhow::Result<(StreamConsumer, HashMap<i32, i64>)> {
        info!("Creating kafka consumer for {}", self.bootstrap_servers);
        let mut client_config = ClientConfig::new();

        let group_id = match (&self.group_id, &self.group_id_prefix) {
            (Some(group_id), prefix) => {
                if prefix.is_some() {
                    warn!(
                        "both group_id and group_id_prefix are set for Kafka source; using group_id"
                    );
                }
                group_id.clone()
            }
            (None, Some(prefix)) => {
                format!(
                    "{}-arroyo-{}-{}",
                    prefix, ctx.task_info.job_id, ctx.task_info.operator_id
                )
            }
            (None, None) => {
                format!(
                    "arroyo-{}-{}-consumer",
                    ctx.task_info.job_id, ctx.task_info.operator_id
                )
            }
        };

        for (key, value) in &self.client_configs {
            client_config.set(key, value);
        }
        let consumer: StreamConsumer = client_config
            .set("bootstrap.servers", &self.bootstrap_servers)
            .set("enable.partition.eof", "false")
            .set("enable.auto.commit", "false")
            .set("group.id", group_id)
            .create_with_context(self.context.clone())?;

        // NOTE: this is required to trigger an oauth token refresh (when using
        // OAUTHBEARER auth).
        if consumer.recv().now_or_never().is_some() {
            bail!("unexpected recv before assignments");
        }

        let state: Vec<_> = ctx
            .table_manager
            .get_global_keyed_state::<i32, KafkaState>("k")
            .await?
            .get_all()
            .values()
            .collect();

        // did we restore any partitions?
        let has_state = !state.is_empty();

        let state: HashMap<i32, KafkaState> = state.iter().map(|s| (s.partition, **s)).collect();
        let metadata = consumer.fetch_metadata(Some(&self.topic), Duration::from_secs(30))?;

        info!("Fetched metadata for topic {}", self.topic);

        let our_partitions: Vec<i32> = metadata.topics()[0]
            .partitions()
            .iter()
            .enumerate()
            .filter(|(i, _)| {
                i % ctx.task_info.parallelism as usize == ctx.task_info.task_index as usize
            })
            .map(|(_, p)| p.id())
            .collect();

        // Every assigned partition gets a concrete next offset before the consumer is
        // assigned, so that every checkpoint describes the complete assignment (see the
        // checkpoint handling in `run_int`). Resolution order:
        //   1. the restored state, which needs no network call: this is the steady
        //      state, every partition of a pipeline that has checkpointed at least once;
        //   2. for partitions missing from the state, the consumer group's committed
        //      offset, read in one call for all of them;
        //   3. for what is left, the broker watermarks, see `resolve_missing_start_offsets`.
        let mut next_offsets: HashMap<i32, i64> = HashMap::new();
        let mut origins: Vec<(i32, StartOrigin)> = vec![];
        let mut missing = vec![];
        // `state` is the operator's global table: it holds the partitions of every
        // subtask, so `has_state` and `max_state_partition` describe the whole operator,
        // not only this subtask.
        let max_state_partition = state.keys().max().copied();
        for partition in &our_partitions {
            match state.get(partition) {
                Some(s) => {
                    next_offsets.insert(*partition, s.offset);
                    origins.push((*partition, StartOrigin::State));
                }
                None => missing.push(*partition),
            }
        }

        if !missing.is_empty() {
            let resolved = resolve_missing_start_offsets(
                client_config.clone(),
                self.context.clone(),
                self.topic.clone(),
                missing,
                self.offset_mode,
                max_state_partition,
                self.client_configs.get("auto.offset.reset").cloned(),
            )
            .await
            .with_context(|| format!("resolving start offsets for {}", self.topic))?;
            for (partition, (offset, origin)) in resolved {
                next_offsets.insert(partition, offset);
                origins.push((partition, origin));
            }
        }

        origins.sort_by_key(|(p, _)| *p);
        for (partition, origin) in &origins {
            START_ORIGIN_COUNTER
                .with_label_values(&[self.topic.as_str(), origin.label()])
                .inc();
            if has_state && !matches!(origin, StartOrigin::State | StartOrigin::GroupCommit) {
                warn!(
                    "partition {}-{} restored without a checkpointed or committed position: {:?} at {}",
                    self.topic, partition, origin, next_offsets[partition]
                );
            }
        }
        info!(
            "start offsets for {}-{}: {:?}",
            self.topic,
            ctx.task_info.task_index,
            origins
                .iter()
                .map(|(p, origin)| (*p, next_offsets[p], *origin))
                .collect::<Vec<_>>()
        );

        let assignment: HashMap<_, _> = next_offsets
            .iter()
            .map(|(p, o)| ((self.topic.clone(), *p), Offset::Offset(*o)))
            .collect();
        let topic_partitions = TopicPartitionList::from_topic_map(&assignment)?;
        consumer.assign(&topic_partitions)?;

        Ok((consumer, next_offsets))
    }

    async fn run_int(
        &mut self,
        ctx: &mut SourceContext,
        collector: &mut SourceCollector,
    ) -> DataflowResult<SourceFinishType> {
        // `offsets` holds, for every assigned partition, the offset of the next record
        // to read. It starts fully populated from the restored state (or from the
        // resolved start offsets) and is advanced by every record received.
        let (consumer, mut offsets) = self
            .get_consumer(ctx)
            .await
            .context("creating kafka consumer")?;

        let rate_limiter = GovernorRateLimiter::direct(Quota::per_second(self.messages_per_second));

        if consumer.assignment().unwrap().count() == 0 {
            warn!(
                "Kafka Consumer {}-{} is subscribed to no partitions, as there are more subtasks than partitions... setting idle",
                ctx.task_info.operator_id, ctx.task_info.task_index
            );
            collector
                .broadcast(SignalMessage::Watermark(Watermark::Idle))
                .await;
        }

        if let Some(schema_resolver) = &self.schema_resolver {
            collector.initialize_deserializer_with_resolver(
                self.format.clone(),
                self.framing.clone(),
                self.bad_data.clone(),
                &self.metadata_fields,
                schema_resolver.clone(),
            );
        } else {
            collector.initialize_deserializer(
                self.format.clone(),
                self.framing.clone(),
                self.bad_data.clone(),
                &self.metadata_fields,
            );
        }

        let mut flush_ticker = tokio::time::interval(Duration::from_millis(50));
        flush_ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);

        loop {
            select! {
                message = consumer.recv() => {
                    match message {
                        Ok(msg) => {
                            if let Some(v) = msg.payload() {
                                let timestamp = msg.timestamp().to_millis()
                                    .ok_or_else(|| connector_err!(External, NoRetry, "Failed to read timestamp from Kafka record: The message read from Kafka did not contain a message timestamp"))?;

                                let topic = msg.topic();

                                let connector_metadata = if !self.metadata_fields.is_empty() {
                                    let mut connector_metadata = HashMap::new();
                                    for f in &self.metadata_fields {
                                        connector_metadata.insert(f.field_name.as_str(), match f.key.as_str() {
                                            "key" => FieldValueType::Bytes(msg.key()),
                                            "offset_id" => FieldValueType::Int64(Some(msg.offset())),
                                            "partition" => FieldValueType::Int32(Some(msg.partition())),
                                            "topic" => FieldValueType::String(Some(topic)),
                                            "timestamp" => FieldValueType::Int64(Some(timestamp)),
                                            k => unreachable!("Invalid metadata key '{}'", k),
                                        });
                                    }
                                    Some(connector_metadata)
                                } else {
                                    None
                                };

                                collector.deserialize_slice(v, from_millis(timestamp.max(0) as u64), connector_metadata.as_ref()).await?;

                                if collector.should_flush() {
                                    collector.flush_buffer().await?;
                                }

                                offsets.insert(msg.partition(), msg.offset() + 1);
                                rate_limiter.until_ready().await;
                            }
                        },
                        Err(err) => {
                            error!("encountered error {}", err)
                        }
                    }
                }
                _ = flush_ticker.tick() => {
                    if collector.should_flush() {
                        collector.flush_buffer().await?;
                    }
                }
                control_message = ctx.control_rx.recv() => {
                    match control_message {
                        Some(ControlMessage::Checkpoint(c)) => {
                            debug!("starting checkpointing {}", ctx.task_info.task_index);
                            // Every assigned partition is written on every checkpoint, whether or
                            // not it received a record during this run. The table is regenerated
                            // at each epoch, so a partition left out here would be absent from the
                            // checkpoint and would restore at the beginning of the topic.
                            let mut topic_partitions = TopicPartitionList::new();
                            let s = ctx.table_manager.get_global_keyed_state("k").await?;
                            for (partition, next_offset) in &offsets {
                                s.insert(*partition, KafkaState {
                                    partition: *partition,
                                    offset: *next_offset,
                                }).await;
                                topic_partitions.add_partition_offset(
                                    &self.topic, *partition, Offset::Offset(*next_offset)).unwrap();
                            }
                            debug!("checkpointing kafka offsets for {}-{}: {:?}",
                                self.topic, ctx.task_info.task_index, offsets);

                            // The committed group offset is only used for progress tracking (the
                            // position that matters is the one in state), so a failure here is
                            // not fatal. The commit is asynchronous: its outcome is reported by
                            // `Context::commit_callback`.
                            if let Err(e) = consumer.commit(&topic_partitions, CommitMode::Async) {
                                warn!("Failed to commit offset to Kafka {:?}", e);
                            }
                            if self.start_checkpoint(c, ctx, collector).await {
                                return Ok(SourceFinishType::Immediate);
                            }
                        },
                        Some(ControlMessage::Stop { mode }) => {
                            info!("Stopping kafka source: {:?}", mode);

                            match mode {
                                StopMode::Graceful => {
                                    return Ok(SourceFinishType::Graceful);
                                }
                                StopMode::Immediate => {
                                    return Ok(SourceFinishType::Immediate);
                                }
                            }
                        }
                        Some(ControlMessage::Commit { .. }) => {
                            unreachable!("sources shouldn't receive commit messages");
                        }
                        Some(ControlMessage::LoadCompacted {compacted}) => {
                            ctx.load_compacted(compacted).await;
                        }
                        Some(ControlMessage::NoOp) => {}
                        None => {

                        }
                    }
                }
            }
        }
    }
}

/// Where the start position of a partition came from. Logged at every start: a
/// partition that restores from `Reset*` or `NewPartition` when a state was expected is
/// the signal that something lost the position.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StartOrigin {
    /// The position stored in the restored checkpoint.
    State,
    /// The consumer group's committed offset (the next offset to read).
    GroupCommit,
    /// A partition absent from a restored state and without commit, whose id is above
    /// every id in the state: a partition added to the topic since the last checkpoint.
    /// Read from its beginning so that nothing is dropped.
    NewPartition,
    /// A partition absent from a restored state and without commit, whose id is below the
    /// highest id in the state. Partition ids are contiguous, so it cannot be new: its
    /// position was lost. Read from its beginning (nothing dropped, records replayed) and
    /// warned about.
    LostPosition,
    /// No state: `source.offset = 'earliest'`.
    SourceOffsetEarliest,
    /// No state: `source.offset = 'latest'`.
    SourceOffsetLatest,
    /// No state and no commit, `source.offset = 'group'`: `auto.offset.reset` resolved to
    /// the beginning of the partition.
    ResetEarliest,
    /// No state and no commit, `source.offset = 'group'`: `auto.offset.reset` unset or
    /// `latest` (the librdkafka default), resolved to the end of the partition.
    ResetLatest,
}

impl StartOrigin {
    fn label(&self) -> &'static str {
        match self {
            StartOrigin::State => "state",
            StartOrigin::GroupCommit => "group_commit",
            StartOrigin::NewPartition => "new_partition",
            StartOrigin::LostPosition => "lost_position",
            StartOrigin::SourceOffsetEarliest => "source_offset_earliest",
            StartOrigin::SourceOffsetLatest => "source_offset_latest",
            StartOrigin::ResetEarliest => "reset_earliest",
            StartOrigin::ResetLatest => "reset_latest",
        }
    }
}

/// Partitions started, per topic and per origin of their start position. With a restored
/// state, anything but `state` and `group_commit` means a position was missing: this is
/// the signal before a replay, where a rewind alert only sees it after.
static START_ORIGIN_COUNTER: std::sync::LazyLock<prometheus::IntCounterVec> =
    std::sync::LazyLock::new(|| {
        prometheus::register_int_counter_vec!(
            "arroyo_kafka_source_start_origin_total",
            "Kafka source partitions started, by origin of their start position",
            &["topic", "origin"]
        )
        .expect("registering arroyo_kafka_source_start_origin_total")
    });

const START_OFFSET_TIMEOUT: Duration = Duration::from_secs(10);

/// Resolves a concrete next offset for the partitions that are not in the restored state.
///
/// Runs on a blocking thread with a short-lived consumer of its own, so that the
/// synchronous broker calls never block the async runtime, and makes at most one
/// `committed_offsets` call for all the partitions plus one `fetch_watermarks` call per
/// partition still unresolved. In the steady state this function is not called at all.
///
/// A committed offset written by an Arroyo version that committed the last offset read
/// instead of the next one replays one record per partition. That is a duplicate, never a
/// loss.
async fn resolve_missing_start_offsets(
    config: ClientConfig,
    context: Context,
    topic: String,
    missing: Vec<i32>,
    mode: SourceOffset,
    // The highest partition id of the restored state, `None` when nothing was restored.
    max_state_partition: Option<i32>,
    auto_offset_reset: Option<String>,
) -> anyhow::Result<HashMap<i32, (i64, StartOrigin)>> {
    tokio::task::spawn_blocking(move || {
        // Not exercised with OAUTHBEARER: a client that has never polled may not have a
        // token yet when it issues these calls.
        let consumer: BaseConsumer<Context> = config.create_with_context(context)?;
        let mut resolved = HashMap::new();

        let has_state = max_state_partition.is_some();
        if matches!(mode, SourceOffset::Group) || has_state {
            let mut tpl = TopicPartitionList::new();
            for partition in &missing {
                tpl.add_partition(&topic, *partition);
            }
            let committed = consumer.committed_offsets(tpl, START_OFFSET_TIMEOUT)?;
            for element in committed.elements() {
                if let Offset::Offset(o) = element.offset() {
                    resolved.insert(element.partition(), (o, StartOrigin::GroupCommit));
                }
            }
        }

        for partition in missing {
            if resolved.contains_key(&partition) {
                continue;
            }
            let (low, high) = consumer.fetch_watermarks(&topic, partition, START_OFFSET_TIMEOUT)?;
            let start = if has_state {
                if max_state_partition.is_some_and(|max| partition < max) {
                    (low, StartOrigin::LostPosition)
                } else {
                    (low, StartOrigin::NewPartition)
                }
            } else {
                match mode {
                    SourceOffset::Earliest => (low, StartOrigin::SourceOffsetEarliest),
                    SourceOffset::Latest => (high, StartOrigin::SourceOffsetLatest),
                    SourceOffset::Group => match auto_offset_reset.as_deref() {
                        Some("earliest") | Some("smallest") | Some("beginning") => {
                            (low, StartOrigin::ResetEarliest)
                        }
                        Some("error") => bail!(
                            "partition {topic}-{partition} has no checkpointed position and no \
                             offset committed for this consumer group, and \
                             auto.offset.reset = error: commit a start position for the group \
                             before starting the pipeline"
                        ),
                        _ => (high, StartOrigin::ResetLatest),
                    },
                }
            };
            resolved.insert(partition, start);
        }
        Ok(resolved)
    })
    .await?
}

#[async_trait]
impl SourceOperator for KafkaSourceFunc {
    async fn run(
        &mut self,
        ctx: &mut SourceContext,
        collector: &mut SourceCollector,
    ) -> DataflowResult<SourceFinishType> {
        self.run_int(ctx, collector).await
    }

    fn name(&self) -> String {
        format!("kafka-{}", self.topic)
    }

    fn tables(&self) -> HashMap<String, TableConfig> {
        arroyo_state::global_table_config("k", "kafka offsets")
    }
}
