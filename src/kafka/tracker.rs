use rdkafka::TopicPartitionList;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::{debug, error};

pub enum TrackerMessage {
    Inflight {
        partition: i32,
        offset: i64,
        document_id: String,
    },
    Ack {
        partition: i32,
        offset: i64,
        document_id: String,
    },
}

struct PartitionState {
    inflight: BTreeMap<i64, String>,
    highest_acked: i64,
    last_committed: i64,
}

impl PartitionState {
    fn new() -> Self {
        Self { inflight: BTreeMap::new(), highest_acked: -1, last_committed: -1 }
    }

    fn handle_inflight(&mut self, offset: i64, document_id: String) {
        if self.last_committed == -1 {
            self.last_committed = offset - 1;
        }
        self.inflight.insert(offset, document_id);
    }

    fn handle_ack(&mut self, offset: i64, document_id: &str) -> Option<i64> {
        if offset > self.highest_acked {
            self.highest_acked = offset;
        }

        self.inflight.retain(|&k, v| !(k <= offset && v == document_id));

        let safe_offset = self.inflight.keys().next()
            .map(|&min_inflight| min_inflight - 1)
            .unwrap_or(self.highest_acked);

        if safe_offset > self.last_committed {
            self.last_committed = safe_offset;
            Some(safe_offset)
        } else {
            None
        }
    }
}

pub struct OffsetTracker {
    partitions: HashMap<i32, PartitionState>,
    consumer: Arc<StreamConsumer>,
    topic: String,
}

impl OffsetTracker {
    pub fn new(consumer: Arc<StreamConsumer>, topic: String) -> Self {
        Self { partitions: HashMap::new(), consumer, topic }
    }

    pub async fn run(mut self, mut rx: mpsc::Receiver<TrackerMessage>) {
        while let Some(msg) = rx.recv().await {
            match msg {
                TrackerMessage::Inflight { partition, offset, document_id } => {
                    let state = self.partitions.entry(partition).or_insert_with(PartitionState::new);
                    state.handle_inflight(offset, document_id);
                }
                TrackerMessage::Ack { partition, offset, document_id } => {
                    let state = self.partitions.entry(partition).or_insert_with(PartitionState::new);

                    if let Some(safe_offset) = state.handle_ack(offset, &document_id) {
                        self.commit_to_kafka(partition, safe_offset);
                    }
                }
            }
        }
    }

    fn commit_to_kafka(&self, partition: i32, safe_offset: i64) {
        debug!(partition, safe_offset, "Watermark advanced, committing offset to Kafka");
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(&self.topic, partition, rdkafka::Offset::Offset(safe_offset + 1)).unwrap();

        if let Err(e) = self.consumer.commit(&tpl, CommitMode::Async) {
            error!(error = %e, partition, safe_offset, "Failed to commit offset");
        }
    }
}


#[cfg(test)]
mod tests {
    use super::PartitionState;

    #[test]
    fn test_sequential_acks_advance_watermark() {
        let mut state = PartitionState::new();

        state.handle_inflight(10, "doc_A".to_string());
        state.handle_inflight(11, "doc_B".to_string());

        // First Ack should advance watermark to 10
        assert_eq!(state.handle_ack(10, "doc_A"), Some(10));

        // Second Ack should advance watermark to 11
        assert_eq!(state.handle_ack(11, "doc_B"), Some(11));
    }

    #[test]
    fn test_out_of_order_acks_block_watermark() {
        let mut state = PartitionState::new();

        state.handle_inflight(10, "doc_A".to_string());
        state.handle_inflight(11, "doc_B".to_string());
        state.handle_inflight(12, "doc_C".to_string());

        // 11 and 12 finish earlier than 10.
        // The watermark MUST NOT advance because 10 is still inflight.
        assert_eq!(state.handle_ack(11, "doc_B"), None);
        assert_eq!(state.handle_ack(12, "doc_C"), None);

        // When 10 finally finishes, the watermark should jump directly to 12.
        assert_eq!(state.handle_ack(10, "doc_A"), Some(12));
    }

    #[test]
    fn test_multiple_acks_for_same_document() {
        let mut state = PartitionState::new();

        state.handle_inflight(10, "doc_A".to_string());
        state.handle_inflight(15, "doc_A".to_string());

        // Actor sends an Ack for offset 15, meaning everything up to 15 is saved.
        assert_eq!(state.handle_ack(15, "doc_A"), Some(15));

        // The inflight tree should be cleared for this document
        assert!(state.inflight.is_empty());
    }

    #[test]
    fn test_stale_ack_is_ignored() {
        let mut state = PartitionState::new();

        state.handle_inflight(20, "doc_A".to_string());
        state.handle_ack(20, "doc_A");

        // A delayed Ack arrives from a previous HTTP retry,
        // but the watermark is already past it.
        // It should return None and not revert the watermark.
        assert_eq!(state.handle_ack(15, "doc_A"), None);
        assert_eq!(state.highest_acked, 20);
    }
}