use super::new_task_context;
use arrow::compute::kernels;
use arrow_array::RecordBatch;
use arroyo_operator::context::{Collector, OperatorContext};
use arroyo_operator::get_timestamp_col;
use arroyo_operator::operator::{
    ArrowOperator, AsDisplayable, ConstructedOperator, DisplayableOperator, OperatorConstructor,
    Registry,
};
use arroyo_rpc::df::ArroyoSchema;
use arroyo_rpc::errors::DataflowResult;
use arroyo_rpc::grpc::api::ExpressionWatermarkConfig;
use arroyo_rpc::grpc::rpc::TableConfig;
use arroyo_state::global_table_config;
use arroyo_types::{CheckpointBarrier, SignalMessage, Watermark, from_nanos, to_millis};
use async_trait::async_trait;
use bincode::{Decode, Encode};
use datafusion::physical_expr::PhysicalExpr;
use datafusion_proto::physical_plan::DefaultPhysicalExtensionCodec;
use datafusion_proto::physical_plan::from_proto::parse_physical_expr;
use datafusion_proto::protobuf::PhysicalExprNode;
use prost::Message;
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tracing::{debug, info};

#[derive(Encode, Decode, Copy, Clone, Debug, PartialEq)]
pub struct WatermarkGeneratorState {
    last_watermark_emitted_at: SystemTime,
    max_watermark: SystemTime,
}

pub struct WatermarkGenerator {
    interval: Duration,
    state_cache: WatermarkGeneratorState,
    idle_time: Option<Duration>,
    last_event: SystemTime,
    idle: bool,
    expression: Arc<dyn PhysicalExpr>,
}

impl WatermarkGenerator {
    pub fn expression(
        interval: Duration,
        idle_time: Option<Duration>,
        expression: Arc<dyn PhysicalExpr>,
    ) -> WatermarkGenerator {
        WatermarkGenerator {
            interval,
            state_cache: WatermarkGeneratorState {
                last_watermark_emitted_at: SystemTime::UNIX_EPOCH,
                max_watermark: SystemTime::UNIX_EPOCH,
            },
            idle_time,
            last_event: SystemTime::now(),
            idle: false,
            expression,
        }
    }
}

pub struct WatermarkGeneratorConstructor;

impl OperatorConstructor for WatermarkGeneratorConstructor {
    type ConfigT = ExpressionWatermarkConfig;
    fn with_config(
        &self,
        config: Self::ConfigT,
        registry: Arc<Registry>,
    ) -> anyhow::Result<ConstructedOperator> {
        let task_context = new_task_context(registry.as_ref())?;
        let input_schema: ArroyoSchema = config.input_schema.unwrap().try_into()?;
        let expression = PhysicalExprNode::decode(&mut config.expression.as_slice())?;
        let expression = parse_physical_expr(
            &expression,
            &task_context,
            &input_schema.schema,
            &DefaultPhysicalExtensionCodec {},
        )?;

        Ok(ConstructedOperator::from_operator(Box::new(
            WatermarkGenerator::expression(
                Duration::from_micros(config.period_micros),
                config.idle_time_micros.map(Duration::from_micros),
                expression,
            ),
        )))
    }
}

#[async_trait]
impl ArrowOperator for WatermarkGenerator {
    fn tables(&self) -> HashMap<String, TableConfig> {
        global_table_config("s", "expression watermark state")
    }

    fn name(&self) -> String {
        "expression_watermark_generator".to_string()
    }

    fn display(&self) -> DisplayableOperator<'_> {
        DisplayableOperator {
            name: Cow::Borrowed("WatermarkGenerator"),
            fields: vec![
                ("interval", AsDisplayable::Debug(&self.interval)),
                ("idle_time", AsDisplayable::Debug(&self.idle_time)),
                ("expression", AsDisplayable::Debug(&self.expression)),
            ],
        }
    }

    fn tick_interval(&self) -> Option<Duration> {
        Some(Duration::from_secs(1))
    }

    async fn on_start(&mut self, ctx: &mut OperatorContext) -> DataflowResult<()> {
        let gs = ctx.table_manager.get_global_keyed_state("s").await?;
        self.last_event = SystemTime::now();

        let state = *(gs
            .get(&ctx.task_info.task_index)
            .unwrap_or(&WatermarkGeneratorState {
                last_watermark_emitted_at: SystemTime::UNIX_EPOCH,
                max_watermark: SystemTime::UNIX_EPOCH,
            }));

        self.state_cache = state;
        Ok(())
    }

    async fn on_close(
        &mut self,
        final_message: &Option<SignalMessage>,
        _: &mut OperatorContext,
        collector: &mut dyn Collector,
    ) -> DataflowResult<()> {
        if let Some(SignalMessage::EndOfData) = final_message {
            // send final watermark on close
            collector
                .broadcast_watermark(
                    // this is in the year 2554, far enough out be close to infinity,
                    // but can still be formatted.
                    Watermark::EventTime(from_nanos(u64::MAX as u128)),
                )
                .await?;
        }
        Ok(())
    }

    async fn process_batch(
        &mut self,
        record: RecordBatch,
        ctx: &mut OperatorContext,
        collector: &mut dyn Collector,
    ) -> DataflowResult<()> {
        collector.collect(record.clone()).await?;
        self.last_event = SystemTime::now();

        let timestamp_column = get_timestamp_col(&record, ctx);
        let Some(max_timestamp) = kernels::aggregate::max(timestamp_column) else {
            return Ok(());
        };
        let max_timestamp = from_nanos(max_timestamp as u128);

        // calculate watermark using expression
        let watermark = self
            .expression
            .evaluate(&record)?
            .into_array(record.num_rows())?;

        let watermark = watermark
            .as_any()
            .downcast_ref::<arrow::array::TimestampNanosecondArray>()
            .unwrap();

        let watermark = from_nanos(kernels::aggregate::min(watermark).unwrap() as u128);

        if self.idle
            || max_timestamp
                .duration_since(self.state_cache.last_watermark_emitted_at)
                .unwrap_or(Duration::ZERO)
                > self.interval
        {
            // A late batch can wake an idle input. Reassert the last emitted time
            // without advancing to a value suppressed by the emission interval.
            let watermark = self.state_cache.max_watermark.max(watermark);
            debug!(
                "[{}] Emitting expression watermark {}",
                ctx.task_info.task_index,
                to_millis(watermark)
            );
            collector
                .broadcast_watermark(Watermark::EventTime(watermark))
                .await?;
            self.state_cache.max_watermark = watermark;
            self.state_cache.last_watermark_emitted_at = max_timestamp;
            self.idle = false;
        }
        Ok(())
    }

    async fn handle_checkpoint(
        &mut self,
        _: CheckpointBarrier,
        ctx: &mut OperatorContext,
        _: &mut dyn Collector,
    ) -> DataflowResult<()> {
        let gs = ctx.table_manager.get_global_keyed_state("s").await?;

        gs.insert(ctx.task_info.task_index, self.state_cache).await;
        Ok(())
    }

    async fn handle_tick(
        &mut self,
        _: u64,
        ctx: &mut OperatorContext,
        collector: &mut dyn Collector,
    ) -> DataflowResult<()> {
        if let Some(idle_time) = self.idle_time
            && self.last_event.elapsed().unwrap_or(Duration::ZERO) > idle_time
            && !self.idle
        {
            info!(
                "Setting partition {} to idle after {:?}",
                ctx.task_info.task_index, idle_time
            );
            collector.broadcast_watermark(Watermark::Idle).await?;
            self.idle = true;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::TimestampNanosecondArray;
    use arroyo_rpc::TIMESTAMP_FIELD;
    use arroyo_types::{ArrowMessage, TaskInfo};
    use datafusion::physical_expr::expressions::Column;

    #[derive(Default)]
    struct Output(Vec<ArrowMessage>);

    #[async_trait]
    impl Collector for Output {
        async fn collect(&mut self, batch: RecordBatch) -> DataflowResult<()> {
            self.0.push(ArrowMessage::Data(batch));
            Ok(())
        }

        async fn broadcast_watermark(&mut self, watermark: Watermark) -> DataflowResult<()> {
            self.0
                .push(ArrowMessage::Signal(SignalMessage::Watermark(watermark)));
            Ok(())
        }
    }

    fn generator() -> WatermarkGenerator {
        WatermarkGenerator::expression(
            Duration::from_secs(1),
            Some(Duration::from_secs(5)),
            Arc::new(Column::new(TIMESTAMP_FIELD, 0)),
        )
    }

    async fn context() -> OperatorContext {
        let schema = Arc::new(ArroyoSchema::from_fields(vec![]));
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        OperatorContext::new(
            Arc::new(TaskInfo::for_test("test", "watermark")),
            None,
            tx,
            1,
            vec![schema.clone()],
            Some(schema),
            generator().tables(),
        )
        .await
    }

    fn batch(seconds: &[i64]) -> RecordBatch {
        let times =
            TimestampNanosecondArray::from_iter_values(seconds.iter().map(|s| s * 1_000_000_000));
        RecordBatch::try_new(
            ArroyoSchema::from_fields(vec![]).schema,
            vec![Arc::new(times)],
        )
        .unwrap()
    }

    fn event_time(seconds: u64) -> ArrowMessage {
        ArrowMessage::Signal(SignalMessage::Watermark(Watermark::EventTime(
            SystemTime::UNIX_EPOCH + Duration::from_secs(seconds),
        )))
    }

    #[tokio::test]
    async fn idle_resume_preserves_event_time() -> DataflowResult<()> {
        let mut ctx = context().await;
        let mut op = generator();
        let mut out = Output::default();
        op.process_batch(batch(&[60]), &mut ctx, &mut out).await?;
        op.last_event = SystemTime::now() - Duration::from_secs(10);
        op.handle_tick(1, &mut ctx, &mut out).await?;
        op.handle_tick(2, &mut ctx, &mut out).await?;
        op.process_batch(batch(&[55]), &mut ctx, &mut out).await?;
        op.process_batch(batch(&[62]), &mut ctx, &mut out).await?;

        assert_eq!(
            out.0,
            [
                ArrowMessage::Data(batch(&[60])),
                event_time(60),
                ArrowMessage::Signal(SignalMessage::Watermark(Watermark::Idle)),
                ArrowMessage::Data(batch(&[55])),
                event_time(60),
                ArrowMessage::Data(batch(&[62])),
                event_time(62),
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn periodic_watermark_preserves_checkpointed_event_time() -> DataflowResult<()> {
        let mut ctx = context().await;
        let mut op = generator();
        let mut out = Output::default();
        op.process_batch(batch(&[60]), &mut ctx, &mut out).await?;
        let barrier = CheckpointBarrier {
            epoch: 1,
            min_epoch: 1,
            timestamp: SystemTime::now(),
            then_stop: false,
        };
        op.handle_checkpoint(barrier, &mut ctx, &mut out).await?;

        // Reload the saved state from the in-memory table into a fresh generator.
        let mut restored = generator();
        restored.on_start(&mut ctx).await?;
        out.0.clear();
        // The first batch is within the interval. The next one spans the last watermark.
        restored
            .process_batch(batch(&[61]), &mut ctx, &mut out)
            .await?;
        restored
            .process_batch(batch(&[55, 63]), &mut ctx, &mut out)
            .await?;
        restored
            .process_batch(batch(&[65]), &mut ctx, &mut out)
            .await?;
        assert_eq!(
            out.0,
            [
                ArrowMessage::Data(batch(&[61])),
                ArrowMessage::Data(batch(&[55, 63])),
                event_time(60),
                ArrowMessage::Data(batch(&[65])),
                event_time(65),
            ]
        );
        Ok(())
    }
}
