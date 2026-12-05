use anyhow::{Context as _, anyhow, bail};
use async_trait::async_trait;
use bincode::{Decode, Encode};
use futures::FutureExt;
use governor::{Quota, RateLimiter as GovernorRateLimiter};
use rdkafka::consumer::{CommitMode, Consumer};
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

        let our_partitions: HashMap<_, _> = {
            let partitions = metadata.topics()[0].partitions();
            partitions
                .iter()
                .enumerate()
                .filter(|(i, _)| {
                    i % ctx.task_info.parallelism as usize == ctx.task_info.task_index as usize
                })
                .map(|(_, p)| {
                    let offset = state
                        .get(&p.id())
                        .map(|s| Offset::Offset(s.offset))
                        .unwrap_or_else(|| {
                            if has_state {
                                // if we've restored partitions and we don't know about this one, that means it's
                                // new, and we want to start from the beginning so we don't drop data
                                Offset::Beginning
                            } else {
                                self.offset_mode.get_offset()
                            }
                        });

                    ((self.topic.clone(), p.id()), offset)
                })
                .collect()
        };

        info!(
            "partition map for {}-{}: {:?}",
            self.topic, ctx.task_info.task_index, our_partitions
        );

        let topic_partitions = TopicPartitionList::from_topic_map(&our_partitions)?;

        consumer.assign(&topic_partitions)?;

        let mut next_offsets = HashMap::new();
        for ((_, partition), offset) in &our_partitions {
            let next = self
                .resolve_start_offset(&consumer, *partition, offset)
                .with_context(|| {
                    format!(
                        "resolving start offset for {}-{} assigned at {:?}",
                        self.topic, partition, offset
                    )
                })?;
            next_offsets.insert(*partition, next);
        }

        info!(
            "resolved start offsets for {}-{}: {:?}",
            self.topic, ctx.task_info.task_index, next_offsets
        );

        Ok((consumer, next_offsets))
    }

    /// Translates the offset a partition was assigned at, which may be a logical one
    /// (beginning, end, stored), into the concrete offset of the next record the
    /// consumer will read from it. This is the value the checkpoint records for a
    /// partition that receives no record during the run.
    fn resolve_start_offset(
        &self,
        consumer: &StreamConsumer,
        partition: i32,
        offset: &Offset,
    ) -> anyhow::Result<i64> {
        let timeout = Duration::from_secs(30);
        let watermarks = || consumer.fetch_watermarks(&self.topic, partition, timeout);

        Ok(match offset {
            Offset::Offset(o) => *o,
            Offset::Beginning => watermarks()?.0,
            Offset::End => watermarks()?.1,
            Offset::OffsetTail(n) => (watermarks()?.1 - n).max(0),
            Offset::Stored => {
                let mut tpl = TopicPartitionList::new();
                tpl.add_partition(&self.topic, partition);
                let committed = consumer.committed_offsets(tpl, timeout)?;
                match committed.elements().first().map(|e| e.offset()) {
                    Some(Offset::Offset(o)) => o,
                    _ => {
                        // Nothing committed for this group: librdkafka falls back to
                        // `auto.offset.reset`, whose default is the end of the partition.
                        let (low, high) = watermarks()?;
                        match self
                            .client_configs
                            .get("auto.offset.reset")
                            .map(|s| s.as_str())
                        {
                            Some("earliest") | Some("smallest") | Some("beginning") => low,
                            _ => high,
                        }
                    }
                }
            }
            other => return Err(anyhow!("unsupported start offset {:?}", other)),
        })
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
