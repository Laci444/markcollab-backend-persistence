use rdkafka::Message;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::BorrowedMessage;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info};

use super::DocumentEvent;
use super::tracker::TrackerMessage;

pub fn create_consumer(
    brokers: &str,
    group_id: &str,
    topic: &str,
) -> anyhow::Result<Arc<StreamConsumer>> {
    let consumer: StreamConsumer = ClientConfig::new()
        .set("group.id", group_id)
        .set("bootstrap.servers", brokers)
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest")
        .create()?;

    consumer.subscribe(&[topic])?;

    Ok(Arc::new(consumer))
}

fn try_parse_event(msg: &BorrowedMessage<'_>) -> Option<DocumentEvent> {
    let payload = msg.payload()?.to_vec();
    let document_id = msg.key_view::<str>()?.ok()?.to_string();

    Some(DocumentEvent {
        document_id,
        payload,
        partition: msg.partition(),
        offset: msg.offset(),
    })
}

pub async fn run_consumer_loop(
    consumer: Arc<StreamConsumer>,
    router_tx: mpsc::Sender<DocumentEvent>,
    tracker_tx: mpsc::Sender<TrackerMessage>,
    cancel_token: CancellationToken,
) {
    info!("Starting Kafka consumer loop");

    loop {
        let msg = tokio::select! {
            _ = cancel_token.cancelled() => {
                info!("Consumer received cancellation signal, stopping loop");
                break;
            }
            res = consumer.recv() => {
                match res {
                    Ok(m) => m,
                    Err(e) => {
                        error!(error = %e, "Kafka consumer error");
                        continue;
                    }
                }
            }
        };

        let Some(event) = try_parse_event(&msg) else {
            error!(
                partition = msg.partition(),
                offset = msg.offset(),
                "Failed to parse Kafka message (missing key or payload)"
            );
            continue;
        };

        if let Err(e) = tracker_tx
            .send(TrackerMessage::Inflight {
                partition: event.partition,
                offset: event.offset,
                document_id: event.document_id.clone(),
            })
            .await
        {
            error!(error = %e, "Failed to send Inflight message to tracker");
            break;
        }

        debug!(
            document_id = %event.document_id,
            partition = event.partition,
            offset = event.offset,
            "Received message from Kafka"
        );

        if let Err(e) = router_tx.send(event).await {
            error!(error = %e, "Failed to send message to router channel, shutting down loop");
            break;
        }
    }
}
