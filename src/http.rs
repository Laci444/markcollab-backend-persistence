use reqwest::Client;
use std::time::Duration;
use anyhow::{anyhow, Context};
use tracing::warn;

#[derive(Clone, Debug)]
pub struct FsClient {
    http: Client,
    base_url: String,
}

impl FsClient {
    pub fn new(base_url: String) -> Self {
        let http = Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .expect("Failed to initialize HTTP client");

        // Trim trailing slash to ensure consistent URL formatting
        let base_url = base_url.trim_end_matches('/').to_string();

        Self { http, base_url }
    }

    pub async fn update_document(&self, document_id: &str, plain_text: &str) -> anyhow::Result<()> {
        let url = format!("{}/internal/files/{}/content", self.base_url, document_id);

        let response = self
            .http
            .put(&url)
            .header("Content-Type", "text/plain; charset=utf-8")
            .body(plain_text.to_string())
            .send()
            .await
            .context("Failed to send HTTP request to Filesystem MS")?;

        if !response.status().is_success() {
            warn!("{}", response.text().await?);
            return Err(anyhow!("error"));
        }
        /*
        // Converts HTTP status codes like 4xx or 5xx into an error.
        // This is crucial for the DocumentActor's retry (backoff) logic to kick in!
        response
            .error_for_status()
            .context("Filesystem MS returned an error status code")?;

         */

        Ok(())
    }
}
