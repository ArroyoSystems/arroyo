//! The ignored tests need an Iggy server. Set `IGGY_TEST_ENDPOINT` if it is not at
//! `localhost:8090`, and run them with `cargo test -p arroyo-connector-iggy -- --ignored`.
//! Set `IGGY_TEST_TLS_CA` to a CA file to run them over TLS.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use arrow::array::{Array, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arroyo_connector_common::test::DummyCollector;
use arroyo_formats::ser::ArrowSerializer;
use arroyo_operator::context::{
    ArrowCollector, BatchReceiver, OperatorContext, SourceCollector, SourceContext, batch_bounded,
};
use arroyo_operator::operator::{ArrowOperator, SourceOperator};
use arroyo_rpc::df::ArroyoSchema;
use arroyo_rpc::errors::{DataflowError, RetryHint};
use arroyo_rpc::formats::{Format, RawStringFormat};
use arroyo_rpc::grpc::rpc::{
    CheckpointMetadata, OperatorCheckpointMetadata, OperatorMetadata, StopMode,
};
use arroyo_rpc::var_str::VarStr;
use arroyo_rpc::{ControlMessage, ControlResp, MetadataField, MetadataOrManifest, TIMESTAMP_FIELD};
use arroyo_state::tables::ErasedTable;
use arroyo_state::tables::global_keyed_map::GlobalKeyedTable;
use arroyo_state::{BackingStore, StateBackend, StorageProviderFor};
use arroyo_types::{
    ArrowMessage, ChainInfo, CheckpointBarrier, SignalMessage, TaskInfo, Watermark,
    get_test_task_info, single_item_hash_map, to_micros,
};
use iggy::prelude::{
    IggyClient, IggyMessage, MessageClient, Partitioning, StreamClient, StreamCreateOptions,
    TopicClient, TopicCreateOptions,
};
use std::num::NonZeroU32;
use tokio::sync::mpsc::{Receiver, Sender, channel};
use tokio::time::timeout;

use crate::sink::IggySinkFunc;
use crate::source::IggySourceFunc;
use crate::{
    IggyConfig, IggyTable, SourceOffset, TableType, connect, identifier, test_table, tls_enabled,
};

const STREAM: &str = "arroyo-test";

fn config() -> IggyConfig {
    let tls_ca = std::env::var("IGGY_TEST_TLS_CA").ok();
    IggyConfig {
        endpoint: std::env::var("IGGY_TEST_ENDPOINT")
            .unwrap_or_else(|_| "localhost:8090".to_string()),
        username: VarStr::new("iggy".to_string()),
        password: VarStr::new("iggy".to_string()),
        tls_enabled: Some(tls_ca.is_some()),
        tls_ca: tls_ca.map(VarStr::new),
    }
}

struct TopicTester {
    client: IggyClient,
    topic: String,
}

impl TopicTester {
    async fn new(name: &str, partitions: u32) -> Self {
        let client = connect(&config()).await.unwrap();
        // fails when another test has created it
        let _ = client
            .create_stream(STREAM, &StreamCreateOptions::default())
            .await;
        let topic = format!("{name}-{}", rand::random::<u32>());
        client
            .create_topic(
                &identifier(STREAM).unwrap(),
                &topic,
                &TopicCreateOptions {
                    partitions_count: Some(partitions),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        Self { client, topic }
    }

    async fn send(&self, partition: u32, values: impl IntoIterator<Item = String>) {
        let mut messages: Vec<_> = values
            .into_iter()
            .map(|v| IggyMessage::builder().payload(v.into()).build().unwrap())
            .collect();
        self.client
            .send_messages(
                &identifier(STREAM).unwrap(),
                &identifier(&self.topic).unwrap(),
                &Partitioning::partition_id(partition),
                &mut messages,
            )
            .await
            .unwrap();
    }

    async fn source(
        &self,
        offset_mode: SourceOffset,
        task_info: &TaskInfo,
        restore_from: Option<u32>,
    ) -> RunningSource {
        let metadata_field = |name: &str, data_type| MetadataField {
            field_name: name.to_string(),
            key: name.to_string(),
            data_type: Some(data_type),
        };

        let mut source = IggySourceFunc {
            config: config(),
            stream: STREAM.to_string(),
            topic: self.topic.clone(),
            offset_mode,
            format: Format::RawString(RawStringFormat {}),
            framing: None,
            bad_data: None,
            messages_per_second: NonZeroU32::MAX,
            metadata_fields: vec![
                metadata_field("partition", DataType::Int32),
                metadata_field("offset_id", DataType::Int64),
            ],
        };

        let (control_tx, control_rx) = channel(128);
        let (command_tx, resp_rx) = channel(128);
        let (data_tx, data_rx) = batch_bounded(128);

        let restore_from = restore_from.map(|epoch| {
            MetadataOrManifest::Metadata(CheckpointMetadata {
                job_id: task_info.job_id.to_string(),
                epoch,
                min_epoch: 1,
                start_time: to_micros(SystemTime::now()),
                finish_time: to_micros(SystemTime::now()),
                operator_ids: vec![task_info.operator_id.clone()],
            })
        });

        let out_schema = Some(Arc::new(ArroyoSchema::new_unkeyed(
            Arc::new(Schema::new(vec![
                Field::new(
                    TIMESTAMP_FIELD,
                    DataType::Timestamp(TimeUnit::Nanosecond, None),
                    false,
                ),
                Field::new("value", DataType::Utf8, false),
                Field::new("partition", DataType::Int32, false),
                Field::new("offset_id", DataType::Int64, false),
            ])),
            0,
        )));

        let task_info = Arc::new(task_info.clone());
        let ctx = OperatorContext::new(
            task_info.clone(),
            restore_from.as_ref(),
            command_tx.clone(),
            1,
            vec![],
            out_schema,
            source.tables(),
        )
        .await;

        let chain_info = Arc::new(ChainInfo {
            job_id: task_info.job_id.clone(),
            task_id: task_info.operator_idx,
            description: "iggy source".to_string(),
            task_index: task_info.task_index,
        });

        let mut ctx = SourceContext::from_operator(ctx, chain_info.clone(), control_rx);
        let arrow_collector = ArrowCollector::new(
            chain_info,
            Some(ctx.out_schema.clone()),
            vec![vec![data_tx]],
        );
        let mut collector = SourceCollector::new(
            ctx.out_schema.clone(),
            arrow_collector,
            command_tx,
            &task_info,
        );

        tokio::spawn(async move {
            source.run(&mut ctx, &mut collector).await.unwrap();
        });

        RunningSource {
            control_tx,
            resp_rx,
            data_rx,
        }
    }
}

struct RunningSource {
    control_tx: Sender<ControlMessage>,
    resp_rx: Receiver<ControlResp>,
    data_rx: BatchReceiver,
}

impl RunningSource {
    /// Reads `count` rows as (partition, offset, value), sorted.
    async fn read(&mut self, count: usize) -> Vec<(i32, i64, String)> {
        let mut rows = vec![];
        while rows.len() < count {
            let message = timeout(Duration::from_secs(20), self.data_rx.recv())
                .await
                .unwrap_or_else(|_| panic!("timed out after {} of {count} rows", rows.len()))
                .unwrap();
            let ArrowMessage::Data(batch) = message else {
                panic!("expected data, got {message:?}");
            };
            let values = batch.column(1).as_any().downcast_ref::<StringArray>();
            let partitions = batch.column(2).as_any().downcast_ref::<Int32Array>();
            let offsets = batch.column(3).as_any().downcast_ref::<Int64Array>();
            for i in 0..batch.num_rows() {
                rows.push((
                    partitions.unwrap().value(i),
                    offsets.unwrap().value(i),
                    values.unwrap().value(i).to_string(),
                ));
            }
        }
        rows.sort();
        rows
    }

    async fn assert_no_rows(&mut self) {
        if let Ok(message) = timeout(Duration::from_secs(2), self.data_rx.recv()).await {
            panic!("expected no rows, got {message:?}");
        }
    }

    async fn checkpoint(&mut self, epoch: u32, task_info: &TaskInfo) {
        self.control_tx
            .send(ControlMessage::Checkpoint(CheckpointBarrier {
                epoch,
                min_epoch: 0,
                timestamp: SystemTime::now(),
                then_stop: false,
            }))
            .await
            .unwrap();

        let completed = loop {
            if let ControlResp::CheckpointCompleted(c) = self.resp_rx.recv().await.unwrap() {
                break c;
            }
        };
        let barrier = self.data_rx.recv().await.unwrap();
        assert!(matches!(
            barrier,
            ArrowMessage::Signal(SignalMessage::Barrier(_))
        ));

        let subtask = completed.subtask_metadata;
        let table = GlobalKeyedTable::merge_checkpoint_metadata(
            subtask.table_configs.get("i").unwrap().clone(),
            single_item_hash_map(0u32, subtask.table_metadata.get("i").unwrap().clone()),
        )
        .unwrap()
        .unwrap();

        StateBackend::write_operator_checkpoint_metadata(
            &StorageProviderFor::Worker,
            OperatorCheckpointMetadata {
                start_time: 0,
                finish_time: 0,
                table_checkpoint_metadata: single_item_hash_map("i", table),
                table_configs: subtask.table_configs,
                operator_metadata: Some(OperatorMetadata {
                    job_id: task_info.job_id.clone(),
                    operator_id: task_info.operator_id.clone(),
                    epoch,
                    min_watermark: Some(0),
                    max_watermark: Some(0),
                    parallelism: 1,
                }),
            },
        )
        .await
        .unwrap();

        StateBackend::write_checkpoint_metadata(
            &StorageProviderFor::Worker,
            CheckpointMetadata {
                job_id: task_info.job_id.clone(),
                epoch,
                min_epoch: 1,
                start_time: 0,
                finish_time: 0,
                operator_ids: vec![task_info.operator_id.clone()],
            },
        )
        .await
        .unwrap();
    }

    async fn stop(self) {
        self.control_tx
            .send(ControlMessage::Stop {
                mode: StopMode::Immediate,
            })
            .await
            .unwrap();
    }
}

fn task_info() -> TaskInfo {
    let mut task_info = get_test_task_info();
    task_info.job_id = format!("iggy-job-{}", rand::random::<u64>());
    task_info
}

fn row(partition: i32, offset: i64, value: &str) -> (i32, i64, String) {
    (partition, offset, value.to_string())
}

#[tokio::test]
#[ignore = "requires an Iggy server"]
async fn source_reads_all_partitions_and_resumes_from_state() {
    let topic = TopicTester::new("source", 3).await;
    for p in 0..3 {
        topic.send(p, (0..1500).map(|i| format!("{p}-{i}"))).await;
    }

    let task_info = task_info();
    let mut source = topic.source(SourceOffset::Earliest, &task_info, None).await;

    let expected: Vec<_> = (0..3)
        .flat_map(|p| (0..1500).map(move |i| (p, i, format!("{p}-{i}"))))
        .collect();
    assert_eq!(source.read(4500).await, expected);

    source.checkpoint(1, &task_info).await;
    topic.send(1, ["after".to_string()]).await;
    assert_eq!(source.read(1).await, [row(1, 1500, "after")]);
    source.stop().await;

    // the row after the checkpoint is read again, and nothing before it
    let mut source = topic
        .source(SourceOffset::Earliest, &task_info, Some(1))
        .await;
    assert_eq!(source.read(1).await, [row(1, 1500, "after")]);
    source.assert_no_rows().await;
    source.stop().await;
}

#[tokio::test]
#[ignore = "requires an Iggy server"]
async fn latest_source_keeps_its_start_across_a_restart() {
    let topic = TopicTester::new("latest", 2).await;
    topic.send(0, ["old".to_string()]).await;

    let task_info = task_info();
    let mut source = topic.source(SourceOffset::Latest, &task_info, None).await;
    source.assert_no_rows().await;
    source.checkpoint(1, &task_info).await;
    source.stop().await;

    // written while the source is down, to partitions that it has read nothing from
    topic.send(0, ["new-0".to_string()]).await;
    topic.send(1, ["new-1".to_string()]).await;

    let mut source = topic
        .source(SourceOffset::Latest, &task_info, Some(1))
        .await;
    assert_eq!(
        source.read(2).await,
        [row(0, 1, "new-0"), row(1, 0, "new-1")]
    );
    source.assert_no_rows().await;
    source.stop().await;
}

#[tokio::test]
#[ignore = "requires an Iggy server"]
async fn subtasks_share_the_partitions() {
    let topic = TopicTester::new("subtasks", 3).await;
    for p in 0..3 {
        topic.send(p, [format!("p{p}")]).await;
    }

    let mut task_info = task_info();
    task_info.parallelism = 2;
    let mut source = topic.source(SourceOffset::Earliest, &task_info, None).await;
    assert_eq!(source.read(2).await, [row(0, 0, "p0"), row(2, 0, "p2")]);
    source.assert_no_rows().await;
    source.stop().await;

    // a subtask without a partition must not hold back the watermark
    task_info.parallelism = 4;
    task_info.task_index = 3;
    let mut source = topic.source(SourceOffset::Earliest, &task_info, None).await;
    assert!(matches!(
        source.data_rx.recv().await.unwrap(),
        ArrowMessage::Signal(SignalMessage::Watermark(Watermark::Idle))
    ));
    source.stop().await;
}

async fn sink(
    topic: &str,
    partition_id: Option<u32>,
) -> (IggySinkFunc, OperatorContext, Receiver<ControlResp>) {
    let mut sink = IggySinkFunc::new(
        config(),
        STREAM.to_string(),
        topic.to_string(),
        partition_id,
        ArrowSerializer::new(Format::RawString(RawStringFormat {})),
    );
    let (command_tx, resp_rx) = channel(128);
    let mut ctx = OperatorContext::new(
        Arc::new(get_test_task_info()),
        None,
        command_tx,
        1,
        vec![Arc::new(ArroyoSchema::new_unkeyed(sink_schema(), 0))],
        None,
        HashMap::new(),
    )
    .await;
    sink.on_start(&mut ctx).await.unwrap();
    (sink, ctx, resp_rx)
}

fn sink_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Utf8,
        false,
    )]))
}

fn sink_batch(values: impl IntoIterator<Item = String>) -> RecordBatch {
    let values = StringArray::from_iter_values(values);
    RecordBatch::try_new(sink_schema(), vec![Arc::new(values)]).unwrap()
}

#[tokio::test]
#[ignore = "requires an Iggy server"]
async fn sink_writes_every_row_in_order() {
    let topic = TopicTester::new("sink", 2).await;
    let (mut sink, mut ctx, _resp_rx) = sink(&topic.topic, Some(1)).await;

    // more rows than one request holds
    let batch = sink_batch((0..2500).map(|i| i.to_string()));
    sink.process_batch(batch, &mut ctx, &mut DummyCollector {})
        .await
        .unwrap();

    let mut source = topic
        .source(SourceOffset::Earliest, &task_info(), None)
        .await;
    let expected: Vec<_> = (0..2500).map(|i| (1, i, i.to_string())).collect();
    assert_eq!(source.read(2500).await, expected);
    source.stop().await;
}

#[tokio::test]
#[ignore = "requires an Iggy server"]
async fn sink_fails_when_it_cannot_write() {
    let (mut sink, mut ctx, _resp_rx) = sink("missing", None).await;

    let result = sink
        .process_batch(
            sink_batch(["a".to_string()]),
            &mut ctx,
            &mut DummyCollector {},
        )
        .await;
    assert!(matches!(result, Err(DataflowError::ConnectorError { .. })));
}

#[tokio::test]
#[ignore = "requires an Iggy server"]
async fn sink_refuses_empty_messages() {
    let topic = TopicTester::new("empty", 1).await;
    let (mut sink, mut ctx, _resp_rx) = sink(&topic.topic, None).await;

    let result = sink
        .process_batch(
            sink_batch(["".to_string()]),
            &mut ctx,
            &mut DummyCollector {},
        )
        .await;
    assert!(matches!(
        result,
        Err(DataflowError::ConnectorError {
            retry: RetryHint::NoRetry,
            ..
        })
    ));
}

#[test]
fn tls_ca_requires_tls() {
    let mut config = IggyConfig {
        tls_enabled: None,
        tls_ca: Some(VarStr::new("ca.pem".to_string())),
        ..config()
    };
    assert!(tls_enabled(&config).is_err());

    config.tls_enabled = Some(true);
    assert!(tls_enabled(&config).unwrap());
}

#[tokio::test]
#[ignore = "requires an Iggy server"]
async fn connection_test_reports_bad_settings() {
    let topic = TopicTester::new("connection", 2).await;
    let table = |topic: &str, partition_id| IggyTable {
        stream: STREAM.to_string(),
        topic: topic.to_string(),
        type_: TableType::Sink { partition_id },
    };

    test_table(&config(), &table(&topic.topic, Some(1)))
        .await
        .unwrap();
    test_table(&config(), &table(&topic.topic, Some(2)))
        .await
        .unwrap_err();
    test_table(&config(), &table("missing", None))
        .await
        .unwrap_err();

    let bad_password = IggyConfig {
        password: VarStr::new("wrong".to_string()),
        ..config()
    };
    assert!(connect(&bad_password).await.is_err());

    let bad_endpoint = IggyConfig {
        endpoint: "localhost:1".to_string(),
        ..config()
    };
    assert!(connect(&bad_endpoint).await.is_err());

    // the test server's CA is not a public one
    if config().tls_ca.is_some() {
        let untrusted = IggyConfig {
            tls_ca: None,
            ..config()
        };
        assert!(connect(&untrusted).await.is_err());
    }
}
