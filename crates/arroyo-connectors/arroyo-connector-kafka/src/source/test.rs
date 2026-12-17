use arrow::datatypes::{DataType, Field, Schema};

use arroyo_state::tables::ErasedTable;
use arroyo_state::tables::global_keyed_map::GlobalKeyedTable;
use arroyo_state::{BackingStore, StateBackend, StorageProviderFor};
use rand::random;

use crate::SourceOffset;
use arrow::array::{Array, StringArray};
use arrow::datatypes::DataType::UInt64;
use arrow::datatypes::TimeUnit;
use arroyo_operator::context::{
    ArrowCollector, BatchReceiver, OperatorContext, SourceCollector, SourceContext, batch_bounded,
};
use arroyo_operator::operator::SourceOperator;
use arroyo_rpc::df::ArroyoSchema;
use arroyo_rpc::formats::{Format, RawStringFormat};
use arroyo_rpc::grpc::rpc::{CheckpointMetadata, OperatorCheckpointMetadata, OperatorMetadata};
use arroyo_rpc::{
    CheckpointCompleted, ControlMessage, ControlResp, MetadataField, MetadataOrManifest,
    TIMESTAMP_FIELD,
};
use arroyo_types::{
    ArrowMessage, ChainInfo, CheckpointBarrier, SignalMessage, TaskInfo, single_item_hash_map,
    to_micros,
};
use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic};
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::sync::mpsc::{Receiver, Sender, channel};

use super::KafkaSourceFunc;
use crate::Context;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct TestData {
    i: u64,
}

pub struct KafkaTopicTester {
    topic: String,
    server: String,
    group_id: Option<String>,
    partitions: i32,
    offset_mode: SourceOffset,
}

impl KafkaTopicTester {
    async fn create_topic(&self) {
        let admin_client: AdminClient<_> = ClientConfig::new()
            .set("bootstrap.servers", self.server.to_string())
            .set("enable.auto.commit", "false")
            // TODO: parameterize group id
            .set(
                "group.id",
                format!("{}-{}-producer", "job_id", "operator_id"),
            )
            .create()
            .unwrap();
        admin_client
            .delete_topics(&[&self.topic], &AdminOptions::new())
            .await
            .expect("deletion should have worked");
        tokio::time::sleep(Duration::from_secs(1)).await;
        admin_client
            .create_topics(
                [&NewTopic::new(
                    &self.topic,
                    self.partitions,
                    rdkafka::admin::TopicReplication::Fixed(1),
                )],
                &AdminOptions::new(),
            )
            .await
            .expect("deletion should have worked");
    }
    async fn get_source_with_reader(
        &self,
        task_info: TaskInfo,
        restore_from: Option<u32>,
    ) -> KafkaSourceWithReads {
        let mut kafka = Box::new(KafkaSourceFunc {
            bootstrap_servers: self.server.clone(),
            topic: self.topic.clone(),
            group_id: self.group_id.clone(),
            group_id_prefix: None,
            offset_mode: self.offset_mode,
            format: Format::RawString(RawStringFormat {}),
            framing: None,
            bad_data: None,
            schema_resolver: None,
            client_configs: HashMap::new(),
            context: Context::new(None),
            messages_per_second: NonZeroU32::new(100).unwrap(),
            metadata_fields: vec![],
        });

        let (to_control_tx, control_rx) = channel(128);
        let (command_tx, from_control_rx) = channel(128);
        let (data_tx, recv) = batch_bounded(128);

        let checkpoint_metadata = restore_from.map(|epoch| CheckpointMetadata {
            job_id: task_info.job_id.to_string(),
            epoch,
            min_epoch: 1,
            start_time: to_micros(SystemTime::now()),
            finish_time: to_micros(SystemTime::now()),
            operator_ids: vec![task_info.operator_id.clone()],
        });
        let restore_from = checkpoint_metadata
            .clone()
            .map(MetadataOrManifest::Metadata);

        let out_schema = Some(Arc::new(ArroyoSchema::new_unkeyed(
            Arc::new(Schema::new(vec![
                Field::new(
                    TIMESTAMP_FIELD,
                    DataType::Timestamp(TimeUnit::Nanosecond, None),
                    false,
                ),
                Field::new("value", DataType::Utf8, false),
            ])),
            0,
        )));

        let task_info = Arc::new(task_info);

        let ctx = OperatorContext::new(
            task_info.clone(),
            restore_from.as_ref(),
            command_tx.clone(),
            1,
            vec![],
            out_schema,
            kafka.tables(),
        )
        .await;

        let chain_info = Arc::new(ChainInfo {
            job_id: ctx.task_info.job_id.clone(),
            task_id: ctx.task_info.operator_idx,
            description: "kafka source".to_string(),
            task_index: ctx.task_info.task_index,
        });

        let mut ctx = SourceContext::from_operator(ctx, chain_info.clone(), control_rx);
        let arrow_collector = ArrowCollector::new(
            chain_info.clone(),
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
            kafka.run(&mut ctx, &mut collector).await.unwrap();
        });
        KafkaSourceWithReads {
            to_control_tx,
            from_control_rx,
            data_recv: recv,
        }
    }

    fn get_producer(&mut self) -> KafkaTopicProducer {
        KafkaTopicProducer {
            base_producer: ClientConfig::new()
                .set("bootstrap.servers", self.server.to_string())
                .set("enable.auto.commit", "false")
                // TODO: parameterize group id
                .set(
                    "group.id",
                    format!("{}-{}-producer", "job_id", "operator_id"),
                )
                .create()
                .expect("Consumer creation failed"),
            topic: self.topic.to_string(),
        }
    }
}
struct KafkaTopicProducer {
    base_producer: BaseProducer,
    topic: String,
}

impl KafkaTopicProducer {
    fn send_data(&mut self, data: TestData) {
        let json = serde_json::to_string(&data).unwrap();
        self.base_producer
            .send(BaseRecord::<(), String>::to(&self.topic).payload(&json))
            .expect("could not send message")
    }

    /// Sends `data` to one specific partition and waits for the broker to acknowledge it.
    fn send_data_to(&mut self, partition: i32, data: TestData) -> String {
        let json = serde_json::to_string(&data).unwrap();
        self.base_producer
            .send(
                BaseRecord::<(), String>::to(&self.topic)
                    .partition(partition)
                    .payload(&json),
            )
            .expect("could not send message");
        self.base_producer
            .flush(Duration::from_secs(10))
            .expect("could not flush producer");
        json
    }
}

struct KafkaSourceWithReads {
    to_control_tx: Sender<ControlMessage>,
    from_control_rx: Receiver<ControlResp>,
    data_recv: BatchReceiver,
}

impl KafkaSourceWithReads {
    async fn assert_next_message_record_values(&mut self, mut expected_values: VecDeque<String>) {
        while !expected_values.is_empty() {
            match self.data_recv.recv().await {
                Some(item) => {
                    if let ArrowMessage::Data(record) = item {
                        let a = record.columns()[1]
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .unwrap();

                        for v in a {
                            assert_eq!(
                                expected_values
                                    .pop_front()
                                    .expect("found more elements than expected"),
                                v.unwrap()
                            );
                        }
                    } else {
                        unreachable!("expected data, got {:?}", item);
                    }
                }
                None => {
                    unreachable!("option shouldn't be missing")
                }
            }
        }
    }
    /// Reads exactly `count` record values, in whatever order the partitions deliver them.
    async fn collect_values(&mut self, count: usize) -> HashSet<String> {
        let mut values = HashSet::new();
        while values.len() < count {
            match self.data_recv.recv().await {
                Some(ArrowMessage::Data(record)) => {
                    let a = record.columns()[1]
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap();
                    for v in a {
                        values.insert(v.unwrap().to_string());
                    }
                }
                other => unreachable!("expected data, got {:?}", other),
            }
        }
        assert_eq!(count, values.len(), "found more elements than expected");
        values
    }

    /// A source started at `Latest` only sees records produced after its consumer has
    /// resolved the end of each partition, which happens inside the spawned task. Produces
    /// probe records on `partition` until one comes back, so that the test's own records
    /// are produced from a known position.
    async fn wait_until_positioned(&mut self, producer: &mut KafkaTopicProducer, partition: i32) {
        for probe in 0u64.. {
            producer.send_data_to(
                partition,
                TestData {
                    i: 1_000_000 + probe,
                },
            );
            match tokio::time::timeout(Duration::from_secs(1), self.data_recv.recv()).await {
                Ok(Some(ArrowMessage::Data(_))) => return,
                Ok(other) => unreachable!("expected data, got {:?}", other),
                Err(_) => continue,
            }
        }
    }

    async fn stop(&mut self) {
        self.to_control_tx
            .send(ControlMessage::Stop {
                mode: arroyo_rpc::grpc::rpc::StopMode::Graceful,
            })
            .await
            .unwrap();
    }

    /// Runs a checkpoint at `epoch` and persists it so that a later source can restore from it.
    async fn checkpoint(&mut self, task_info: &TaskInfo, epoch: u32) {
        let barrier = ControlMessage::Checkpoint(CheckpointBarrier {
            epoch,
            min_epoch: 0,
            timestamp: SystemTime::now(),
            then_stop: false,
        });
        self.to_control_tx.send(barrier).await.unwrap();
        let completed = self.assert_control_checkpoint(epoch).await;
        self.assert_next_message_checkpoint(epoch).await;
        persist_checkpoint(completed, task_info, epoch).await;
    }

    async fn assert_next_message_checkpoint(&mut self, expected_epoch: u32) {
        match self.data_recv.recv().await {
            Some(item) => {
                if let ArrowMessage::Signal(SignalMessage::Barrier(barrier)) = item {
                    assert_eq!(expected_epoch, barrier.epoch);
                } else {
                    unreachable!("expected a record, got {:?}", item);
                }
            }
            None => {
                unreachable!("option shouldn't be missing")
            }
        }
    }

    async fn assert_control_checkpoint(&mut self, expected_epoch: u32) -> CheckpointCompleted {
        loop {
            let control_response = self
                .from_control_rx
                .recv()
                .await
                .expect("should be a valid message");

            if let ControlResp::CheckpointCompleted(checkpoint) = control_response {
                assert_eq!(expected_epoch as u64, checkpoint.checkpoint_epoch);
                return checkpoint;
            }
        }
    }
}

/// Writes the metadata of a completed checkpoint the way the controller does, so that a
/// source created with `restore_from: Some(epoch)` restores from it.
async fn persist_checkpoint(
    checkpoint_completed: CheckpointCompleted,
    task_info: &TaskInfo,
    epoch: u32,
) {
    let subtask_metadata = checkpoint_completed.subtask_metadata;
    let table_metadata = GlobalKeyedTable::merge_checkpoint_metadata(
        subtask_metadata.table_configs.get("k").unwrap().clone(),
        single_item_hash_map(
            0u32,
            subtask_metadata.table_metadata.get("k").unwrap().clone(),
        ),
    )
    .unwrap()
    .unwrap();

    StateBackend::write_operator_checkpoint_metadata(
        &StorageProviderFor::Worker,
        OperatorCheckpointMetadata {
            start_time: 0,
            finish_time: 0,
            table_checkpoint_metadata: single_item_hash_map("k", table_metadata),
            table_configs: subtask_metadata.table_configs,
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

#[tokio::test]
async fn test_kafka() {
    let mut kafka_topic_tester = KafkaTopicTester {
        topic: "__arroyo-source-test".to_string(),
        server: "0.0.0.0:9092".to_string(),
        group_id: Some("test-consumer-group".to_string()),
        partitions: 1,
        offset_mode: SourceOffset::Earliest,
    };

    let mut task_info = arroyo_types::get_test_task_info();
    task_info.job_id = format!("kafka-job-{}", random::<u64>());

    kafka_topic_tester.create_topic().await;
    let mut reader = kafka_topic_tester
        .get_source_with_reader(task_info.clone(), None)
        .await;
    let mut producer = kafka_topic_tester.get_producer();

    let mut expected = vec![];
    for message in 1u64..20 {
        let data = TestData { i: message };
        expected.push(serde_json::to_string(&data).unwrap());
        producer.send_data(data);
    }

    reader
        .assert_next_message_record_values(expected.into())
        .await;

    let barrier = ControlMessage::Checkpoint(CheckpointBarrier {
        epoch: 1,
        min_epoch: 0,
        timestamp: (SystemTime::now()),
        then_stop: false,
    });
    reader.to_control_tx.send(barrier).await.unwrap();
    let checkpoint_completed = reader.assert_control_checkpoint(1).await;
    producer.send_data(TestData { i: 20 });

    reader.assert_next_message_checkpoint(1).await;
    persist_checkpoint(checkpoint_completed, &task_info, 1).await;

    reader
        .assert_next_message_record_values(
            vec![serde_json::to_string(&TestData { i: 20 }).unwrap()].into(),
        )
        .await;

    reader
        .to_control_tx
        .send(ControlMessage::Stop {
            mode: arroyo_rpc::grpc::rpc::StopMode::Graceful,
        })
        .await
        .unwrap();

    let mut reader = kafka_topic_tester
        .get_source_with_reader(task_info, Some(1))
        .await;

    // leftover metric
    reader
        .assert_next_message_record_values(
            vec![serde_json::to_string(&TestData { i: 20 }).unwrap()].into(),
        )
        .await;

    producer.send_data(TestData { i: 21 });
    reader
        .assert_next_message_record_values(
            vec![serde_json::to_string(&TestData { i: 21 }).unwrap()].into(),
        )
        .await;
}

#[tokio::test]
async fn test_kafka_with_metadata_fields() {
    let mut kafka_topic_tester = KafkaTopicTester {
        topic: "__arroyo-source-test_metadata".to_string(),
        server: "0.0.0.0:9092".to_string(),
        group_id: Some("test-consumer-group".to_string()),
        partitions: 1,
        offset_mode: SourceOffset::Earliest,
    };

    let mut task_info = arroyo_types::get_test_task_info();
    task_info.job_id = format!("kafka-job-{}", random::<u64>());
    let task_info = Arc::new(task_info);

    kafka_topic_tester.create_topic().await;

    // Prepare metadata fields
    let metadata_fields = vec![MetadataField {
        field_name: "offset".to_string(),
        key: "offset_id".to_string(),
        data_type: Some(UInt64),
    }];

    // Set metadata fields in KafkaSourceFunc
    let mut kafka = KafkaSourceFunc {
        bootstrap_servers: kafka_topic_tester.server.clone(),
        topic: kafka_topic_tester.topic.clone(),
        group_id: kafka_topic_tester.group_id.clone(),
        group_id_prefix: None,
        offset_mode: SourceOffset::Earliest,
        format: Format::RawString(RawStringFormat {}),
        framing: None,
        bad_data: None,
        schema_resolver: None,
        client_configs: HashMap::new(),
        context: Context::new(None),
        messages_per_second: NonZeroU32::new(100).unwrap(),
        metadata_fields,
    };

    let (_to_control_tx, control_rx) = channel(128);
    let (command_tx, _from_control_rx) = channel(128);
    let (data_tx, _recv) = batch_bounded(128);

    let checkpoint_metadata = None;

    let ctx = OperatorContext::new(
        task_info.clone(),
        checkpoint_metadata.as_ref(),
        command_tx.clone(),
        1,
        vec![],
        Some(Arc::new(ArroyoSchema::new_unkeyed(
            Arc::new(Schema::new(vec![
                Field::new(
                    TIMESTAMP_FIELD,
                    DataType::Timestamp(TimeUnit::Nanosecond, None),
                    false,
                ),
                Field::new("value", DataType::Utf8, false),
                Field::new("offset", DataType::Int64, false),
            ])),
            0,
        ))),
        kafka.tables(),
    )
    .await;

    let chain_info = Arc::new(ChainInfo {
        job_id: ctx.task_info.job_id.clone(),
        task_id: ctx.task_info.operator_idx,
        description: "kafka source".to_string(),
        task_index: ctx.task_info.task_index,
    });

    let mut ctx = SourceContext::from_operator(ctx, chain_info.clone(), control_rx);
    let arrow_collector = ArrowCollector::new(
        chain_info.clone(),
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
        kafka.run(&mut ctx, &mut collector).await.unwrap();
    });

    let mut reader = kafka_topic_tester
        .get_source_with_reader((*task_info).clone(), None)
        .await;
    let mut producer = kafka_topic_tester.get_producer();

    // Send test data
    let expected_messages: Vec<_> = (1u64..=21)
        .map(|i| {
            let data = TestData { i };
            producer.send_data(data.clone());
            serde_json::to_string(&data).unwrap()
        })
        .collect();

    // Verify received messages
    reader
        .assert_next_message_record_values(expected_messages.into())
        .await;

    reader
        .to_control_tx
        .send(ControlMessage::Stop {
            mode: arroyo_rpc::grpc::rpc::StopMode::Graceful,
        })
        .await
        .unwrap();
}

/// A partition that receives no record during a run must restore at its position, not at
/// the beginning of the topic.
///
/// Here the silent partition has never delivered a record to the source: the source starts
/// at the end of a topic whose partition 1 already holds records, only partition 0 receives
/// traffic before the checkpoint, and the restored source must not replay partition 1.
#[tokio::test]
async fn test_kafka_silent_partition_never_read_restores_at_position() {
    let mut kafka_topic_tester = KafkaTopicTester {
        topic: "__arroyo-source-test-silent-never-read".to_string(),
        server: "0.0.0.0:9092".to_string(),
        group_id: Some("test-consumer-group-silent-never-read".to_string()),
        partitions: 2,
        offset_mode: SourceOffset::Latest,
    };

    let mut task_info = arroyo_types::get_test_task_info();
    task_info.job_id = format!("kafka-job-{}", random::<u64>());

    kafka_topic_tester.create_topic().await;
    let mut producer = kafka_topic_tester.get_producer();

    // records that predate the pipeline on the partition that will stay silent
    for i in 1u64..=5 {
        producer.send_data_to(1, TestData { i });
    }

    let mut reader = kafka_topic_tester
        .get_source_with_reader(task_info.clone(), None)
        .await;
    reader.wait_until_positioned(&mut producer, 0).await;

    let mut expected = HashSet::new();
    for i in 10u64..=12 {
        expected.insert(producer.send_data_to(0, TestData { i }));
    }
    assert_eq!(expected, reader.collect_values(3).await);

    reader.checkpoint(&task_info, 1).await;
    reader.stop().await;

    let mut reader = kafka_topic_tester
        .get_source_with_reader(task_info.clone(), Some(1))
        .await;

    let mut expected = HashSet::new();
    expected.insert(producer.send_data_to(1, TestData { i: 20 }));
    expected.insert(producer.send_data_to(0, TestData { i: 21 }));
    assert_eq!(
        expected,
        reader.collect_values(2).await,
        "the silent partition must resume at its position, not replay from the beginning"
    );
    reader.stop().await;
}

/// Same guarantee across two runs: a partition that delivered records in the first run and
/// nothing in the second must restore, after the second run's checkpoint, at the position
/// recorded by the first run.
#[tokio::test]
async fn test_kafka_silent_partition_keeps_restored_position() {
    let mut kafka_topic_tester = KafkaTopicTester {
        topic: "__arroyo-source-test-silent-restored".to_string(),
        server: "0.0.0.0:9092".to_string(),
        group_id: Some("test-consumer-group-silent-restored".to_string()),
        partitions: 2,
        offset_mode: SourceOffset::Earliest,
    };

    let mut task_info = arroyo_types::get_test_task_info();
    task_info.job_id = format!("kafka-job-{}", random::<u64>());

    kafka_topic_tester.create_topic().await;
    let mut producer = kafka_topic_tester.get_producer();

    // first run: both partitions deliver records
    let mut reader = kafka_topic_tester
        .get_source_with_reader(task_info.clone(), None)
        .await;
    let mut expected = HashSet::new();
    for i in 1u64..=3 {
        expected.insert(producer.send_data_to(1, TestData { i }));
        expected.insert(producer.send_data_to(0, TestData { i: i + 10 }));
    }
    assert_eq!(expected, reader.collect_values(6).await);
    reader.checkpoint(&task_info, 1).await;
    reader.stop().await;

    // second run: only partition 0 delivers records
    let mut reader = kafka_topic_tester
        .get_source_with_reader(task_info.clone(), Some(1))
        .await;
    let mut expected = HashSet::new();
    for i in 20u64..=21 {
        expected.insert(producer.send_data_to(0, TestData { i }));
    }
    assert_eq!(expected, reader.collect_values(2).await);
    reader.checkpoint(&task_info, 2).await;
    reader.stop().await;

    // third run: partition 1 must resume where the first run left it
    let mut reader = kafka_topic_tester
        .get_source_with_reader(task_info.clone(), Some(2))
        .await;
    let mut expected = HashSet::new();
    expected.insert(producer.send_data_to(1, TestData { i: 30 }));
    expected.insert(producer.send_data_to(0, TestData { i: 31 }));
    assert_eq!(
        expected,
        reader.collect_values(2).await,
        "the partition silent during the second run must not replay the first run's records"
    );
    reader.stop().await;
}

/// Partitions missing from the restored state: the group's committed offset comes first,
/// then the watermarks, according to whether a state was restored (new partition), the
/// `source.offset` mode and `auto.offset.reset`.
#[tokio::test]
async fn test_kafka_resolve_missing_start_offsets() {
    use super::{StartOrigin, resolve_missing_start_offsets};
    use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer};
    use rdkafka::{ClientConfig, Offset, TopicPartitionList};

    let mut kafka_topic_tester = KafkaTopicTester {
        topic: format!("__arroyo-source-test-resolve-{}", random::<u64>()),
        server: "0.0.0.0:9092".to_string(),
        group_id: None,
        partitions: 3,
        offset_mode: SourceOffset::Group,
    };
    kafka_topic_tester.create_topic().await;
    let mut producer = kafka_topic_tester.get_producer();
    for p in 0..3 {
        for i in 0u64..5 {
            producer.send_data_to(p, TestData { i });
        }
    }

    let group = format!("test-resolve-group-{}", random::<u64>());
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", &kafka_topic_tester.server)
        .set("enable.auto.commit", "false")
        .set("group.id", &group);

    // the group has committed partition 0 at offset 3, nothing for 1 and 2
    let committer: BaseConsumer = config.create().unwrap();
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(&kafka_topic_tester.topic, 0, Offset::Offset(3))
        .unwrap();
    committer.commit(&tpl, CommitMode::Sync).unwrap();
    drop(committer);

    let topic = kafka_topic_tester.topic.clone();
    let resolve_with =
        |missing: Vec<i32>, mode: SourceOffset, max_state: Option<i32>, reset: Option<&str>| {
            resolve_missing_start_offsets(
                config.clone(),
                Context::new(None),
                topic.clone(),
                missing,
                mode,
                max_state,
                reset.map(|s| s.to_string()),
            )
        };
    let resolve = |mode: SourceOffset, has_state: bool, reset: Option<&str>| {
        // with a restored state holding partition 0 only
        resolve_with(vec![0, 1, 2], mode, has_state.then_some(0), reset)
    };

    // fresh pipeline in group mode, librdkafka default reset (latest)
    let r = resolve(SourceOffset::Group, false, None).await.unwrap();
    assert_eq!(r[&0], (3, StartOrigin::GroupCommit));
    assert_eq!(r[&1], (5, StartOrigin::ResetLatest));
    assert_eq!(r[&2], (5, StartOrigin::ResetLatest));

    // fresh pipeline in group mode, reset = earliest
    let r = resolve(SourceOffset::Group, false, Some("earliest"))
        .await
        .unwrap();
    assert_eq!(r[&0], (3, StartOrigin::GroupCommit));
    assert_eq!(r[&1], (0, StartOrigin::ResetEarliest));

    // a state was restored: an uncommitted missing partition is new, read from its
    // beginning; a committed one restores at its commit, never at the beginning
    let r = resolve(SourceOffset::Group, true, None).await.unwrap();
    assert_eq!(r[&0], (3, StartOrigin::GroupCommit));
    assert_eq!(r[&1], (0, StartOrigin::NewPartition));

    // same with source.offset = latest: the commit still wins over the beginning
    let r = resolve(SourceOffset::Latest, true, None).await.unwrap();
    assert_eq!(r[&0], (3, StartOrigin::GroupCommit));
    assert_eq!(r[&2], (0, StartOrigin::NewPartition));

    // fresh pipeline with an explicit source.offset ignores the group
    let r = resolve(SourceOffset::Latest, false, None).await.unwrap();
    assert_eq!(r[&0], (5, StartOrigin::SourceOffsetLatest));
    let r = resolve(SourceOffset::Earliest, false, None).await.unwrap();
    assert_eq!(r[&1], (0, StartOrigin::SourceOffsetEarliest));

    // a state holding partition 2 and missing partition 1: ids are contiguous, so 1 is
    // not new, its position was lost
    let r = resolve_with(vec![1], SourceOffset::Group, Some(2), None)
        .await
        .unwrap();
    assert_eq!(r[&1], (0, StartOrigin::LostPosition));
    // a state holding only partition 0: partition 2 is above it, a new partition
    let r = resolve_with(vec![2], SourceOffset::Group, Some(0), None)
        .await
        .unwrap();
    assert_eq!(r[&2], (0, StartOrigin::NewPartition));

    // reset = error refuses to choose for an uncommitted partition
    let err = resolve(SourceOffset::Group, false, Some("error"))
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("auto.offset.reset = error"),
        "unexpected error: {err:#}"
    );
}
