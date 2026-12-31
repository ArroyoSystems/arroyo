use anyhow::Context as _;
use arrow::array::RecordBatch;
use arroyo_formats::ser::ArrowSerializer;
use arroyo_operator::context::{Collector, OperatorContext};
use arroyo_operator::operator::ArrowOperator;
use arroyo_rpc::connector_err;
use arroyo_rpc::errors::DataflowResult;
use async_trait::async_trait;
use iggy::prelude::{IggyClient, IggyMessage, MessageClient, Partitioning};
use std::time::Duration;
use tracing::warn;

use crate::{IggyConfig, connect, identifier};

const MAX_ATTEMPTS: u32 = 5;
const INITIAL_BACKOFF: Duration = Duration::from_millis(250);
const MAX_REQUEST_MESSAGES: usize = 1000;
const MAX_REQUEST_BYTES: usize = 1024 * 1024;

pub struct IggySinkFunc {
    config: IggyConfig,
    stream: String,
    topic: String,
    partitioning: Partitioning,
    client: Option<IggyClient>,
    serializer: ArrowSerializer,
}

impl IggySinkFunc {
    pub fn new(
        config: IggyConfig,
        stream: String,
        topic: String,
        partition_id: Option<u32>,
        serializer: ArrowSerializer,
    ) -> Self {
        Self {
            config,
            stream,
            topic,
            partitioning: partition_id
                .map(Partitioning::partition_id)
                .unwrap_or_else(Partitioning::balanced),
            client: None,
            serializer,
        }
    }

    async fn try_send(&mut self, messages: &mut [IggyMessage]) -> anyhow::Result<()> {
        let client = match &mut self.client {
            Some(client) => client,
            None => self.client.insert(connect(&self.config).await?),
        };

        client
            .send_messages(
                &identifier(&self.stream)?,
                &identifier(&self.topic)?,
                &self.partitioning,
                messages,
            )
            .await?;

        Ok(())
    }

    async fn send(
        &mut self,
        messages: &mut [IggyMessage],
        ctx: &mut OperatorContext,
    ) -> DataflowResult<()> {
        let mut backoff = INITIAL_BACKOFF;

        for attempt in 1.. {
            let Err(e) = self.try_send(messages).await else {
                break;
            };

            // A send with an unknown outcome blocks later sends on the same client, so each
            // retry connects again.
            self.client = None;

            if attempt == MAX_ATTEMPTS {
                return Err(connector_err!(
                    External,
                    WithBackoff,
                    source: e,
                    "could not write to Iggy after {MAX_ATTEMPTS} attempts"
                ));
            }

            warn!(
                "failed to write to Iggy, retrying in {:?}: {:#}",
                backoff, e
            );
            ctx.report_error("Could not write to Iggy", format!("{e:#}"))
                .await;
            tokio::time::sleep(backoff).await;
            backoff *= 2;
        }

        Ok(())
    }
}

#[async_trait]
impl ArrowOperator for IggySinkFunc {
    fn name(&self) -> String {
        format!("iggy-sink-{}-{}", self.stream, self.topic)
    }

    async fn on_start(&mut self, _: &mut OperatorContext) -> DataflowResult<()> {
        self.client = Some(connect(&self.config).await?);
        Ok(())
    }

    /// Each send waits for the server to accept it, so there is nothing left to flush when a
    /// checkpoint arrives.
    async fn process_batch(
        &mut self,
        batch: RecordBatch,
        ctx: &mut OperatorContext,
        _: &mut dyn Collector,
    ) -> DataflowResult<()> {
        let mut messages = vec![];
        let mut bytes = 0;

        let rows: Vec<_> = self.serializer.serialize(&batch).collect();
        for row in rows {
            if row.is_empty() {
                return Err(connector_err!(
                    User,
                    NoRetry,
                    "cannot write an empty message to Iggy; filter out empty and NULL values, or use a format such as json"
                ));
            }

            if !messages.is_empty()
                && (messages.len() == MAX_REQUEST_MESSAGES || bytes + row.len() > MAX_REQUEST_BYTES)
            {
                self.send(&mut messages, ctx).await?;
                messages.clear();
                bytes = 0;
            }

            bytes += row.len();
            messages.push(
                IggyMessage::builder()
                    .payload(row.into())
                    .build()
                    .context("creating Iggy message")?,
            );
        }

        if !messages.is_empty() {
            self.send(&mut messages, ctx).await?;
        }

        Ok(())
    }
}
