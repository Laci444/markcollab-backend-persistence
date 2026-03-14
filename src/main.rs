use tokio::signal;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

mod config;
pub mod document;
mod http;
pub mod kafka;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    init_tracing();
    info!("Starting Persistence MS...");

    let cfg = config::load()?;
    info!("Configuration loaded");

    let fs_client = http::FsClient::new(cfg.filesystem_ms_url);
    info!("HTTP client initialized");

    let kafka_consumer =
        kafka::create_consumer(&cfg.kafka_brokers, &cfg.kafka_group_id, &cfg.kafka_topic)?;
    info!("Kafka consumer initialized");

    let (router_tx, router_rx) = mpsc::channel(10000);
    let (tracker_tx, tracker_rx) = mpsc::channel(10000);

    let cancel_token = CancellationToken::new();

    let consumer_for_tracker = kafka_consumer.clone();
    let topic_for_tracker = cfg.kafka_topic.clone();
    let tracker = kafka::OffsetTracker::new(consumer_for_tracker, topic_for_tracker);
    let tracker_handle = tokio::spawn(async move {
        tracker.run(tracker_rx).await;
    });

    let tracker_tx_for_consumer = tracker_tx.clone();
    let cancel_token_for_consumer = cancel_token.clone();
    let consumer_handle = tokio::spawn(async move {
        kafka::run_consumer_loop(
            kafka_consumer,
            router_tx,
            tracker_tx_for_consumer,
            cancel_token_for_consumer,
        )
        .await;
    });

    let debounce_ms = cfg.debounce_ms;
    let tracker_tx_for_router = tracker_tx.clone();
    let router = document::DocumentRouter::new(tracker_tx_for_router, fs_client, debounce_ms);
    let router_handle = tokio::spawn(async move {
        router.run(router_rx).await;
    });

    match signal::ctrl_c().await {
        Ok(()) => {
            warn!("Received SIGINT, starting graceful shutdown pipeline...");
            cancel_token.cancel();
        }
        Err(err) => {
            error!("Error listening for shutdown signal: {}", err);
        }
    }

    let _ = consumer_handle.await;
    info!("Kafka Consumer stopped.");

    let _ = router_handle.await;
    info!("Router and all Document Actors stopped.");

    drop(tracker_tx);

    let _ = tracker_handle.await;
    info!("Offset Tracker stopped and final offsets committed.");

    info!("Persistence MS stopped gracefully.");
    Ok(())
}

fn init_tracing() {
    let env_filter = tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
        tracing_subscriber::EnvFilter::new(
            "info,markcollab_backend_core=debug,axum=info,tower_http=info",
        )
    });

    let formatting_layer = tracing_subscriber::fmt::layer()
        .with_target(true)
        .with_thread_ids(true)
        .with_level(true)
        .with_file(true)
        .with_line_number(true)
        .pretty();

    tracing_subscriber::registry()
        .with(env_filter)
        .with(formatting_layer)
        .init();

    info!("Tracing initialized");
}
