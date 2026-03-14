use std::collections::{HashMap, hash_map::Entry};
use tokio::sync::mpsc;
use tracing::{debug, error, info};

use super::actor::DocumentActor;
use crate::{
    http::FsClient,
    kafka::{DocumentEvent, TrackerMessage},
};

pub struct DocumentRouter {
    active_actors: HashMap<String, mpsc::Sender<DocumentEvent>>,
    tracker_tx: mpsc::Sender<TrackerMessage>,
    fs_client: FsClient,
    debounce_ms: u64,
}

impl DocumentRouter {
    pub fn new(
        tracker_tx: mpsc::Sender<TrackerMessage>,
        fs_client: FsClient,
        debounce_ms: u64,
    ) -> Self {
        Self {
            active_actors: HashMap::new(),
            tracker_tx,
            fs_client,
            debounce_ms,
        }
    }

    pub async fn run(mut self, mut router_rx: mpsc::Receiver<DocumentEvent>) {
        info!("Starting Router task");

        while let Some(event) = router_rx.recv().await {
            self.route_event(event).await;
        }

        info!("Router task shut down");
    }

    async fn route_event(&mut self, event: DocumentEvent) {
        let document_id = event.document_id.clone();

        self.ensure_actor_running(&document_id);
        self.dispatch_to_actor(&document_id, event).await;
    }

    fn ensure_actor_running(&mut self, document_id: &str) {
        if let Entry::Vacant(entry) = self.active_actors.entry(document_id.to_string()) {
            debug!(document_id = %document_id, "Spawning new Document Actor");

            let (tx, rx) = mpsc::channel(100);

            let actor = DocumentActor::new(
                document_id.to_string(),
                rx,
                self.tracker_tx.clone(),
                self.fs_client.clone(),
                self.debounce_ms,
            );

            tokio::spawn(async move {
                actor.run().await;
            });

            entry.insert(tx);
        }
    }

    async fn dispatch_to_actor(&mut self, document_id: &str, event: DocumentEvent) {
        let actor_tx = self
            .active_actors
            .get(document_id)
            .expect("Actor should exist");

        if let Err(e) = actor_tx.send(event).await {
            error!(
                error = %e,
                document_id = %document_id,
                "Failed to route event to Document Actor, channel closed. Cleaning up."
            );

            self.active_actors.remove(document_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::FsClient;
    use tokio::sync::mpsc;

    #[tokio::test]
    async fn test_ensure_actor_running_prevents_duplicates() {
        let (tracker_tx, _) = mpsc::channel(10);

        // We initialize a dummy client since we don't test HTTP here
        let fs_client = FsClient::new("http://localhost:3000".to_string());
        let mut router = DocumentRouter::new(tracker_tx, fs_client, 2000);

        let doc_id = "test_doc";

        // Step 1: No actor exists, should spawn one and add to active_actors
        assert!(!router.active_actors.contains_key(doc_id));
        router.ensure_actor_running(doc_id);
        assert!(router.active_actors.contains_key(doc_id));

        // Step 2: Actor already exists, ensure_actor_running should NOT overwrite it
        let initial_channel_capacity = router.active_actors.get(doc_id).unwrap().capacity();
        router.ensure_actor_running(doc_id);

        // Size should remain 1, preventing duplicate actors for the same document
        assert_eq!(router.active_actors.len(), 1);
        assert_eq!(router.active_actors.get(doc_id).unwrap().capacity(), initial_channel_capacity);
    }

    #[tokio::test]
    async fn test_dead_actor_cleanup_on_dispatch() {
        let (tracker_tx, _) = mpsc::channel(10);
        let fs_client = FsClient::new("http://localhost".to_string());
        let mut router = DocumentRouter::new(tracker_tx, fs_client, 2000);

        let doc_id = "test_doc";
        router.ensure_actor_running(doc_id);

        // Manually drop the receiver to simulate an actor crash/shutdown
        // To do this properly without accessing the spawned task, we can just replace
        // the sender in the map with a closed channel.
        let (tx, rx) = mpsc::channel(1);
        drop(rx); // Close the channel
        router.active_actors.insert(doc_id.to_string(), tx);

        let dummy_event = DocumentEvent {
            document_id: doc_id.to_string(),
            payload: vec![],
            partition: 0,
            offset: 1,
        };

        // Dispatch should detect the closed channel and remove the actor from the map
        router.dispatch_to_actor(doc_id, dummy_event).await;

        assert!(!router.active_actors.contains_key(doc_id));
    }
}