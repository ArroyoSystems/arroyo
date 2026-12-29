use anyhow::Context as _;
use arroyo_formats::de::FieldValueType;
use arroyo_operator::SourceFinishType;
use arroyo_operator::context::{SourceCollector, SourceContext};
use arroyo_operator::operator::SourceOperator;
use arroyo_rpc::errors::{DataflowError, DataflowResult};
use arroyo_rpc::formats::{BadData, Format, Framing};
use arroyo_rpc::grpc::rpc::{StopMode, TableConfig};
use arroyo_rpc::{ControlMessage, MetadataField, connector_err};
use arroyo_state::global_table_config;
use arroyo_types::*;
use async_trait::async_trait;
use bincode::{Decode, Encode};
use governor::{Quota, RateLimiter};
use iggy::prelude::{
    Consumer, IggyClient, IggyDuration, IggyError, Partition, PartitionReader, PollOptions,
    PolledMessages, PollingStrategy, ReadError,
};
use std::collections::HashMap;
use std::future::pending;
use std::num::NonZeroU32;
use std::time::Duration;
use tokio::select;
use tokio::time::MissedTickBehavior;
use tracing::{debug, info, warn};

use crate::{IggyConfig, SourceOffset, connect, get_topic, identifier};

const STATE_TABLE: &str = "i";
const MAX_POLL_MESSAGES: u32 = 1000;
const MAX_POLL_WAIT: Duration = Duration::from_secs(5);

pub struct IggySourceFunc {
    pub config: IggyConfig,
    pub stream: String,
    pub topic: String,
    pub offset_mode: SourceOffset,
    pub format: Format,
    pub framing: Option<Framing>,
    pub bad_data: Option<BadData>,
    pub messages_per_second: NonZeroU32,
    pub metadata_fields: Vec<MetadataField>,
}

#[derive(Copy, Clone, Debug, Encode, Decode, PartialEq, PartialOrd)]
pub struct IggyState {
    partition: u32,
    /// The next offset to read
    offset: u64,
}

/// The offset after the last message of a partition. An empty partition reports the same current
/// offset as one that holds a single message.
fn end_offset(partition: &Partition) -> u64 {
    if partition.messages_count == 0 && partition.current_offset == 0 {
        0
    } else {
        partition.current_offset + 1
    }
}

fn start_offset(
    partition: &Partition,
    state: &HashMap<u32, IggyState>,
    offset_mode: SourceOffset,
) -> u64 {
    match state.get(&partition.id) {
        Some(state) => state.offset,
        // if we've restored partitions and we don't know about this one, that means it's
        // new, and we want to start from the beginning so we don't drop data
        None if !state.is_empty() => 0,
        None => match offset_mode {
            SourceOffset::Earliest => 0,
            SourceOffset::Latest => end_offset(partition),
        },
    }
}

/// The reader retries most errors by itself. These ones stop a partition, so ignoring them would
/// silently stop reading it.
fn fatal_error(e: &ReadError) -> Option<DataflowError> {
    if e.skip.is_some() {
        Some(connector_err!(
            External,
            NoRetry,
            "failed to decode message from Iggy: {e}"
        ))
    } else if e.is_lasting_refusal()
        || matches!(
            e.error,
            IggyError::HistoryUnavailable | IggyError::ClientShutdown
        )
    {
        Some(connector_err!(
            External,
            WithBackoff,
            "failed to read from Iggy: {e}"
        ))
    } else {
        None
    }
}

async fn next_batch(
    reader: &mut Option<PartitionReader>,
) -> Result<PolledMessages, Box<ReadError>> {
    match reader {
        Some(reader) => reader.next().await.map_err(Box::new),
        None => pending().await,
    }
}

impl IggySourceFunc {
    /// Returns the start offset of each partition of this subtask, and a reader over them.
    async fn get_reader(
        &self,
        client: &IggyClient,
        ctx: &mut SourceContext,
    ) -> anyhow::Result<(HashMap<u32, u64>, Option<PartitionReader>)> {
        let state = ctx
            .table_manager
            .get_global_keyed_state::<u32, IggyState>(STATE_TABLE)
            .await?
            .get_all()
            .clone();

        let topic = get_topic(client, &self.stream, &self.topic).await?;

        let mut offsets = HashMap::new();
        for partition in topic
            .partitions
            .iter()
            .filter(|p| p.id % ctx.task_info.parallelism == ctx.task_info.task_index)
        {
            let offset = start_offset(partition, &state, self.offset_mode);
            if offset > end_offset(partition) {
                warn!(
                    "restored offset {} is past the end of partition {} of topic {}; the topic may have been recreated",
                    offset, partition.id, self.topic
                );
            }
            offsets.insert(partition.id, offset);
        }

        info!(
            "partition map for {}/{}-{}: {:?}",
            self.stream, self.topic, ctx.task_info.task_index, offsets
        );

        if offsets.is_empty() {
            return Ok((offsets, None));
        }

        // The consumer only names the reads. Progress is kept in our state, so the reader never
        // stores offsets on the server.
        let consumer = Consumer::new(identifier(&format!(
            "arroyo-{}-{}",
            ctx.task_info.job_id, ctx.task_info.operator_id
        ))?);

        let mut reader = client
            .reader(
                &identifier(&self.stream)?,
                &identifier(&self.topic)?,
                &consumer,
            )
            .partitions(offsets.keys().copied())
            .start(PollingStrategy::first())
            .options(PollOptions {
                // a batch is rate limited as a whole, so this bounds the delay of a checkpoint
                count: self.messages_per_second.get().min(MAX_POLL_MESSAGES),
                ..PollOptions::wait(IggyDuration::from(MAX_POLL_WAIT))
            })
            .build()
            .await
            .context("creating Iggy reader")?;

        for (partition, offset) in &offsets {
            reader
                .seek(*partition, PollingStrategy::offset(*offset))
                .await
                .with_context(|| format!("seeking partition {partition} to offset {offset}"))?;
        }

        Ok((offsets, Some(reader)))
    }

    async fn process_batch(
        &self,
        batch: &PolledMessages,
        collector: &mut SourceCollector,
        rate_limiter: &governor::DefaultDirectRateLimiter,
    ) -> DataflowResult<()> {
        for message in &batch.messages {
            let metadata = (!self.metadata_fields.is_empty()).then(|| {
                self.metadata_fields
                    .iter()
                    .map(|f| {
                        let value = match f.key.as_str() {
                            "offset_id" => {
                                FieldValueType::Int64(Some(message.header.offset as i64))
                            }
                            "partition" => FieldValueType::Int32(Some(batch.partition_id as i32)),
                            "stream" => FieldValueType::String(Some(&self.stream)),
                            "topic" => FieldValueType::String(Some(&self.topic)),
                            "timestamp" => {
                                FieldValueType::Int64(Some(message.header.timestamp as i64))
                            }
                            k => unreachable!("Invalid metadata key '{}'", k),
                        };
                        (f.field_name.as_str(), value)
                    })
                    .collect::<HashMap<_, _>>()
            });

            collector
                .deserialize_slice(
                    &message.payload,
                    from_micros(message.header.timestamp),
                    metadata.as_ref(),
                )
                .await?;

            if collector.should_flush() {
                collector.flush_buffer().await?;
            }

            rate_limiter.until_ready().await;
        }

        Ok(())
    }

    async fn run_int(
        &mut self,
        ctx: &mut SourceContext,
        collector: &mut SourceCollector,
    ) -> DataflowResult<SourceFinishType> {
        let client = connect(&self.config).await?;
        let (mut offsets, mut reader) = self.get_reader(&client, ctx).await?;

        if reader.is_none() {
            warn!(
                "Iggy source {}-{} has no partitions, as there are more subtasks than partitions... setting idle",
                ctx.task_info.operator_id, ctx.task_info.task_index
            );
            collector
                .broadcast(SignalMessage::Watermark(Watermark::Idle))
                .await;
        }

        collector.initialize_deserializer(
            self.format.clone(),
            self.framing.clone(),
            self.bad_data.clone(),
            &self.metadata_fields,
        );

        let rate_limiter = RateLimiter::direct(Quota::per_second(self.messages_per_second));

        let mut flush_ticker = tokio::time::interval(Duration::from_millis(50));
        flush_ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);

        loop {
            select! {
                batch = next_batch(&mut reader) => {
                    match batch {
                        Ok(batch) => {
                            self.process_batch(&batch, collector, &rate_limiter).await?;
                            if let Some(last) = batch.messages.last() {
                                offsets.insert(batch.partition_id, last.header.offset + 1);
                            }
                        }
                        Err(e) => {
                            warn!("error reading from Iggy: {}", e);
                            if let Some(e) = fatal_error(&e) {
                                return Err(e);
                            }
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
                            let s = ctx.table_manager.get_global_keyed_state(STATE_TABLE).await?;
                            // This includes partitions that have not returned a message yet, so
                            // that a restart does not move the start of a `latest` source.
                            for (partition, offset) in &offsets {
                                s.insert(*partition, IggyState {
                                    partition: *partition,
                                    offset: *offset,
                                }).await;
                            }

                            if self.start_checkpoint(c, ctx, collector).await {
                                return Ok(SourceFinishType::Immediate);
                            }
                        }
                        Some(ControlMessage::Stop { mode }) => {
                            info!("Stopping Iggy source: {:?}", mode);

                            return Ok(match mode {
                                StopMode::Graceful => SourceFinishType::Graceful,
                                StopMode::Immediate => SourceFinishType::Immediate,
                            });
                        }
                        Some(ControlMessage::Commit { .. }) => {
                            unreachable!("sources shouldn't receive commit messages");
                        }
                        Some(ControlMessage::LoadCompacted { compacted }) => {
                            ctx.load_compacted(compacted).await;
                        }
                        Some(ControlMessage::NoOp) | None => {}
                    }
                }
            }
        }
    }
}

#[async_trait]
impl SourceOperator for IggySourceFunc {
    fn name(&self) -> String {
        format!("iggy-{}-{}", self.stream, self.topic)
    }

    fn tables(&self) -> HashMap<String, TableConfig> {
        global_table_config(STATE_TABLE, "iggy offsets")
    }

    async fn run(
        &mut self,
        ctx: &mut SourceContext,
        collector: &mut SourceCollector,
    ) -> DataflowResult<SourceFinishType> {
        self.run_int(ctx, collector).await
    }
}
