use std::time::Duration;
use tokio::{sync::mpsc, time};
use tracing::{debug, error, info};
use y_octo::Doc;

use crate::{
    http::FsClient,
    kafka::{DocumentEvent, TrackerMessage},
};

struct ActorState {
    is_dirty: bool,
    highest_offset: i64,
    partition: i32,
}

impl ActorState {
    fn new() -> Self {
        Self {
            is_dirty: false,
            highest_offset: 0,
            partition: 0,
        }
    }

    fn record_update(&mut self, partition: i32, offset: i64) {
        self.is_dirty = true;
        self.highest_offset = offset;
        self.partition = partition;
    }

    fn mark_flushed(&mut self) {
        self.is_dirty = false;
    }
}

pub struct DocumentActor {
    document_id: String,
    rx: mpsc::Receiver<DocumentEvent>,
    tracker_tx: mpsc::Sender<TrackerMessage>,
    fs_client: FsClient,
    debounce_duration: Duration,
}

impl DocumentActor {
    pub fn new(
        document_id: String,
        rx: mpsc::Receiver<DocumentEvent>,
        tracker_tx: mpsc::Sender<TrackerMessage>,
        fs_client: FsClient,
        debounce_ms: u64,
    ) -> Self {
        Self {
            document_id,
            rx,
            tracker_tx,
            fs_client,
            debounce_duration: Duration::from_millis(debounce_ms),
        }
    }

    pub async fn run(mut self) {
        info!(document_id = %self.document_id, "Document Actor started");

        let mut doc = Doc::new();
        let mut state = ActorState::new();

        let debounce_sleep = time::sleep(self.debounce_duration);
        tokio::pin!(debounce_sleep);

        loop {
            tokio::select! {
                Some(event) = self.rx.recv() => {
                    self.apply_update(&mut doc, &event);
                    state.record_update(event.partition, event.offset);
                    debounce_sleep.as_mut().reset(time::Instant::now() + self.debounce_duration);
                }

                () = &mut debounce_sleep, if state.is_dirty => {
                    debug!(
                        document_id = %self.document_id,
                        "Debounce timer expired, generating plain text"
                    );

                    let Some(plain_text) = self.extract_plain_text(&doc) else {
                        continue;
                    };

                    if self.flush_to_filesystem(&plain_text, state.highest_offset, state.partition).await {
                        state.mark_flushed();
                    } else {
                        debounce_sleep.as_mut().reset(time::Instant::now() + Duration::from_secs(5));
                    }
                }

                else => {
                    info!(document_id = %self.document_id, "Actor channel closed, checking for unsaved changes");
                    if state.is_dirty {
                        self.perform_final_flush(&doc, state.highest_offset, state.partition).await;
                    }
                    break;
                }
            }
        }
    }

    fn apply_update(&self, doc: &mut Doc, event: &DocumentEvent) {
        if let Err(e) = doc.apply_update_from_binary_v1(&event.payload) {
            error!(
                error = %e,
                document_id = %self.document_id,
                "Failed to apply Yjs update to document"
            );
        }
    }

    fn extract_plain_text(&self, doc: &Doc) -> Option<String> {
        match doc.get_or_create_text("collaboration") {
            Ok(text) => Some(text.to_string()),
            Err(e) => {
                error!(
                    error = %e,
                    document_id = %self.document_id,
                    "Failed to get text object from document"
                );
                None
            }
        }
    }

    async fn flush_to_filesystem(&self, plain_text: &str, offset: i64, partition: i32) -> bool {

        println!("\n--- DEBUG: DOKUMENTUM MENTÉSE ({}) ---", self.document_id);
        println!("text: {}", plain_text);
        println!("--------------------------------------------------\n");

        match self
            .fs_client
            .update_document(&self.document_id, plain_text)
            .await
        {
            Ok(_) => {
                info!(
                    document_id = %self.document_id,
                    offset = offset,
                    "Document successfully saved to Filesystem MS"
                );

                let _ = self
                    .tracker_tx
                    .send(TrackerMessage::Ack {
                        partition,
                        offset,
                        document_id: self.document_id.clone(),
                    })
                    .await;

                true
            }
            Err(e) => {
                error!(
                    error = %e,
                    document_id = %self.document_id,
                    "Failed to save document to Filesystem MS"
                );
                false
            }
        }
    }

    async fn perform_final_flush(&self, doc: &Doc, offset: i64, partition: i32) {
        info!(document_id = %self.document_id, "Flushing unsaved changes before shutdown");

        let Some(plain_text) = self.extract_plain_text(doc) else {
            return;
        };

        loop {
            if self
                .flush_to_filesystem(&plain_text, offset, partition)
                .await
            {
                info!(document_id = %self.document_id, "Final flush successful");
                break;
            }
            error!(document_id = %self.document_id, "Final flush failed, retrying...");
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_actor_state_initialization() {
        let state = ActorState::new();
        assert!(!state.is_dirty);
        assert_eq!(state.highest_offset, 0);
    }

    #[test]
    fn test_actor_state_records_update() {
        let mut state = ActorState::new();

        state.record_update(2, 105);

        assert!(state.is_dirty);
        assert_eq!(state.partition, 2);
        assert_eq!(state.highest_offset, 105);
    }

    #[test]
    fn test_actor_state_clears_dirty_flag_on_flush() {
        let mut state = ActorState::new();
        state.record_update(2, 105);

        // Simulating a successful HTTP flush
        state.mark_flushed();

        assert!(!state.is_dirty);
        // Offset and partition should remain intact for reference
        assert_eq!(state.highest_offset, 105);
    }

    #[test]
    fn test_actor_state_retains_dirty_flag_on_failed_flush() {
        let mut state = ActorState::new();
        state.record_update(2, 105);

        // Simulating a failed HTTP flush: mark_flushed() is NOT called.
        // The state must remain dirty to trigger a retry.
        assert!(state.is_dirty);
    }
}