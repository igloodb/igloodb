//! Kafka wire contract and single-owner Arrow source.
//!
//! Each configured topic maps to a relation name and Arrow schema. An
//! ordinary record value is a complete Arrow IPC stream containing exactly one
//! batch. A record whose key is exactly `b"tundra.watermark"` instead carries
//! exactly 16 bytes: event time and ingest time, in that order, as little-endian
//! signed i64 microseconds. It emits one offset-bearing progress event.
//!
//! One instance explicitly owns all partitions of its topics; it is not group
//! balanced, and partition changes require a new seek. Checkpoints contain
//! exclusive offsets. Automatic offset storage and commits are disabled; only
//! `acknowledge` commits, after the caller has made its checkpoint durable.
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use crate::{
    checkpoint::SourcePartition,
    pipeline::PipelineError,
    source::{FeedBatch, Source, SourceEvent},
    workload::validate_batch_schema,
};
use arrow::{buffer::Buffer, datatypes::SchemaRef, record_batch::RecordBatch};
use arrow_ipc::reader::StreamDecoder;
use async_trait::async_trait;
use rdkafka::{
    consumer::{CommitMode, Consumer, StreamConsumer},
    message::Message,
    ClientConfig, Offset, TopicPartitionList,
};

const PROGRESS_KEY: &[u8] = b"tundra.watermark";

/// Expected relation name and Arrow schema for a Kafka topic.
#[derive(Debug, Clone)]
pub struct TopicSchema {
    pub relation: String,
    pub schema: SchemaRef,
}
impl TopicSchema {
    pub fn new(relation: impl Into<String>, schema: SchemaRef) -> Self {
        Self {
            relation: relation.into(),
            schema,
        }
    }
}

/// A Kafka consumer with explicit, exclusive checkpoint-based partition ownership.
pub struct KafkaSource {
    consumer: Arc<StreamConsumer>,
    topics: BTreeMap<String, TopicSchema>,
    assigned: BTreeSet<SourcePartition>,
}

impl KafkaSource {
    pub fn new(
        mut config: ClientConfig,
        topics: BTreeMap<String, TopicSchema>,
    ) -> Result<Self, PipelineError> {
        if topics.is_empty()
            || topics
                .iter()
                .any(|(topic, binding)| topic.is_empty() || binding.relation.is_empty())
        {
            return Err(PipelineError::Source(
                "Kafka topics and relation names must be nonempty".into(),
            ));
        }
        config
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("isolation.level", "read_committed")
            .set("auto.offset.reset", "error");
        let consumer = config
            .create()
            .map_err(|e: rdkafka::error::KafkaError| PipelineError::Source(e.to_string()))?;
        Ok(Self {
            consumer: Arc::new(consumer),
            topics,
            assigned: BTreeSet::new(),
        })
    }
}

fn decode_batch(topic: &TopicSchema, payload: &[u8]) -> Result<RecordBatch, PipelineError> {
    let mut input = Buffer::from(payload.to_vec());
    let mut decoder = StreamDecoder::new();
    let mut batch = None;
    while !input.is_empty() {
        if let Some(next) = decoder.decode(&mut input)? {
            if batch.replace(next).is_some() {
                return Err(PipelineError::Source(
                    "IPC stream contains multiple batches".into(),
                ));
            }
        }
    }
    decoder.finish()?;
    let batch =
        batch.ok_or_else(|| PipelineError::Source("IPC stream contains no batch".into()))?;
    validate_batch_schema(&topic.schema, &topic.relation, &batch)?;
    Ok(batch)
}

fn decode_event(
    topic: &TopicSchema,
    partition: SourcePartition,
    offset: i64,
    key: Option<&[u8]>,
    payload: Option<&[u8]>,
) -> Result<SourceEvent, PipelineError> {
    if offset < 0 {
        return Err(PipelineError::Source(
            "negative Kafka message offset".into(),
        ));
    }
    let payload =
        payload.ok_or_else(|| PipelineError::Source("Kafka message has no payload".into()))?;
    if key == Some(PROGRESS_KEY) {
        let bytes: &[u8; 16] = payload
            .try_into()
            .map_err(|_| PipelineError::Source("invalid Kafka progress frame length".into()))?;
        return Ok(SourceEvent::Progress {
            partition,
            offset,
            event_ts: i64::from_le_bytes([
                bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
            ]),
            ingest_ts: i64::from_le_bytes([
                bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14],
                bytes[15],
            ]),
        });
    }
    Ok(SourceEvent::Batch(FeedBatch {
        partition,
        offset,
        relation: topic.relation.clone(),
        batch: decode_batch(topic, payload)?,
    }))
}

fn validate_offsets(
    offsets: &BTreeMap<SourcePartition, i64>,
    assigned: &BTreeSet<SourcePartition>,
) -> Result<(), PipelineError> {
    for (partition, offset) in offsets {
        if *offset < 0 || !assigned.contains(partition) {
            return Err(PipelineError::Source(format!(
                "invalid Kafka checkpoint for {} partition {}: {}",
                partition.topic, partition.partition, offset
            )));
        }
    }
    Ok(())
}

#[async_trait]
impl Source for KafkaSource {
    async fn seek(
        &mut self,
        offsets: &BTreeMap<SourcePartition, i64>,
    ) -> Result<(), PipelineError> {
        let consumer = Arc::clone(&self.consumer);
        let topics: Vec<_> = self.topics.keys().cloned().collect();
        let offsets = offsets.clone();
        let assigned = tokio::task::spawn_blocking(move || -> Result<_, PipelineError> {
            let mut assigned = BTreeSet::new();
            for topic in &topics {
                let metadata = consumer
                    .fetch_metadata(Some(topic), Duration::from_secs(10))
                    .map_err(|e| PipelineError::Source(e.to_string()))?;
                let entry = metadata
                    .topics()
                    .iter()
                    .find(|t| t.name() == topic)
                    .ok_or_else(|| PipelineError::Source(format!("missing Kafka topic {topic}")))?;
                if let Some(e) = entry.error() {
                    return Err(PipelineError::Source(format!("{e:?}")));
                }
                if entry.partitions().is_empty() {
                    return Err(PipelineError::Source(format!(
                        "Kafka topic {topic} has no partitions"
                    )));
                }
                for partition in entry.partitions() {
                    if let Some(e) = partition.error() {
                        return Err(PipelineError::Source(format!("{e:?}")));
                    }
                    if partition.id() < 0 {
                        return Err(PipelineError::Source("negative Kafka partition".into()));
                    }
                    assigned.insert(SourcePartition {
                        topic: topic.clone(),
                        partition: partition.id(),
                    });
                }
            }
            validate_offsets(&offsets, &assigned)?;
            let mut list = TopicPartitionList::new();
            for partition in &assigned {
                let offset = offsets
                    .get(partition)
                    .copied()
                    .map(Offset::Offset)
                    .unwrap_or(Offset::Beginning);
                list.add_partition_offset(&partition.topic, partition.partition, offset)
                    .map_err(|e| PipelineError::Source(e.to_string()))?;
            }
            consumer
                .assign(&list)
                .map_err(|e| PipelineError::Source(e.to_string()))?;
            Ok(assigned)
        })
        .await
        .map_err(|e| PipelineError::Source(e.to_string()))??;
        self.assigned = assigned;
        Ok(())
    }

    async fn next(&mut self) -> Result<Option<SourceEvent>, PipelineError> {
        let message = self
            .consumer
            .recv()
            .await
            .map_err(|e| PipelineError::Source(e.to_string()))?;
        let partition = SourcePartition {
            topic: message.topic().to_owned(),
            partition: message.partition(),
        };
        if !self.assigned.contains(&partition) {
            return Err(PipelineError::Source(
                "received unassigned Kafka partition".into(),
            ));
        }
        let topic = self
            .topics
            .get(message.topic())
            .ok_or_else(|| PipelineError::Source("received unconfigured topic".into()))?;
        decode_event(
            topic,
            partition,
            message.offset(),
            message.key(),
            message.payload(),
        )
        .map(Some)
    }

    async fn acknowledge(
        &mut self,
        offsets: &BTreeMap<SourcePartition, i64>,
    ) -> Result<(), PipelineError> {
        validate_offsets(offsets, &self.assigned)?;
        if offsets.is_empty() {
            return Ok(());
        }
        let consumer = Arc::clone(&self.consumer);
        let offsets = offsets.clone();
        tokio::task::spawn_blocking(move || {
            let mut list = TopicPartitionList::new();
            for (partition, offset) in offsets {
                list.add_partition_offset(
                    &partition.topic,
                    partition.partition,
                    Offset::Offset(offset),
                )
                .map_err(|e| PipelineError::Source(e.to_string()))?;
            }
            consumer
                .commit(&list, CommitMode::Sync)
                .map_err(|e| PipelineError::Source(e.to_string()))
        })
        .await
        .map_err(|e| PipelineError::Source(e.to_string()))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::{
        array::{ArrayRef, Int64Array, StringArray},
        datatypes::{DataType, Field, Schema},
    };
    use arrow_ipc::writer::StreamWriter;

    fn ticks_topic() -> TopicSchema {
        TopicSchema::new(
            "ticks",
            Arc::new(Schema::new(vec![
                Field::new("symbol", DataType::Utf8, false),
                Field::new("ts", DataType::Int64, false),
            ])),
        )
    }

    fn other_topic() -> TopicSchema {
        TopicSchema::new(
            "other",
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Utf8, false),
                Field::new("qty", DataType::Int64, false),
            ])),
        )
    }

    fn stream(batches: usize) -> Vec<u8> {
        let schema = ticks_topic().schema;
        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(vec!["ABC"])),
            Arc::new(Int64Array::from(vec![10])),
        ];
        let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
        let mut bytes = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut bytes, &schema).unwrap();
            for _ in 0..batches {
                writer.write(&batch).unwrap();
            }
            writer.finish().unwrap();
        }
        bytes
    }
    fn partition() -> SourcePartition {
        SourcePartition {
            topic: "ticks".into(),
            partition: 0,
        }
    }

    #[test]
    fn ipc_batch_and_schema_validation() {
        let ticks = ticks_topic();
        let other = other_topic();
        let bytes = stream(1);
        let batch = decode_batch(&ticks, &bytes).unwrap();
        assert_eq!(batch.schema(), ticks.schema);
        assert_eq!(batch.num_rows(), 1);
        assert!(decode_batch(&other, &bytes).is_err());
        assert!(decode_batch(&ticks, &stream(0)).is_err());
        assert!(decode_batch(&ticks, &stream(2)).is_err());
        assert!(decode_batch(&ticks, &bytes[..bytes.len() - 2]).is_err());
    }
    #[test]
    fn progress_and_reserved_key() {
        let ticks = ticks_topic();
        let mut frame = Vec::new();
        frame.extend_from_slice(&(-42i64).to_le_bytes());
        frame.extend_from_slice(&123i64.to_le_bytes());
        match decode_event(&ticks, partition(), 7, Some(PROGRESS_KEY), Some(&frame)).unwrap() {
            SourceEvent::Progress {
                partition: p,
                offset,
                event_ts,
                ingest_ts,
            } => {
                assert_eq!(p, partition());
                assert_eq!((offset, event_ts, ingest_ts), (7, -42, 123));
            }
            _ => panic!("expected progress"),
        }
        assert!(decode_event(
            &ticks,
            partition(),
            7,
            Some(PROGRESS_KEY),
            Some(&frame[..15])
        )
        .is_err());
        assert!(decode_event(&ticks, partition(), 7, Some(PROGRESS_KEY), None).is_err());
        assert!(
            decode_event(&ticks, partition(), 7, Some(PROGRESS_KEY), Some(&stream(1))).is_err()
        );
        assert!(matches!(
            decode_event(
                &ticks,
                partition(),
                7,
                Some(b"tundra.watermark.extra"),
                Some(&stream(1))
            )
            .unwrap(),
            SourceEvent::Batch(_)
        ));
    }
    #[test]
    fn checkpoint_validation() {
        let assigned = BTreeSet::from([partition()]);
        assert!(validate_offsets(&BTreeMap::from([(partition(), 0)]), &assigned).is_ok());
        assert!(validate_offsets(&BTreeMap::from([(partition(), -1)]), &assigned).is_err());
        assert!(validate_offsets(
            &BTreeMap::from([(
                SourcePartition {
                    topic: "other".into(),
                    partition: 0
                },
                0
            )]),
            &assigned
        )
        .is_err());
    }
    #[test]
    fn rejects_empty_topics() {
        assert!(KafkaSource::new(ClientConfig::new(), BTreeMap::new()).is_err());
        assert!(KafkaSource::new(
            ClientConfig::new(),
            BTreeMap::from([("".into(), ticks_topic())])
        )
        .is_err());
        assert!(KafkaSource::new(
            ClientConfig::new(),
            BTreeMap::from([("ticks".into(), TopicSchema::new("", ticks_topic().schema))])
        )
        .is_err());
    }
}
