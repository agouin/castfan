//! Thin async client over the daemon's REST + SSE API. All payloads are
//! `castfan-types` so the GUI can't drift from the daemon.

use anyhow::{anyhow, Context};
use castfan_types::{ApiEvent, DeviceInfo, Health, NowPlaying, SetDelay, SetEnabled, SetVolume};
use futures_util::StreamExt;
use serde::de::DeserializeOwned;
use serde::Serialize;

#[derive(Clone)]
pub struct Client {
    base: String,
    http: reqwest::Client,
}

impl Client {
    pub fn new(base: impl Into<String>) -> Self {
        let mut base = base.into();
        while base.ends_with('/') {
            base.pop();
        }
        // read_timeout doubles as SSE staleness detection: the daemon sends
        // keep-alives every 15 s, so 45 s of silence means the connection is
        // dead (silent partition) and the subscription loop reconnects.
        // Whole-request deadlines are per-request (REST only) — a global
        // timeout would kill the endless SSE response.
        let http = reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_secs(5))
            .read_timeout(std::time::Duration::from_secs(45))
            .build()
            .expect("building HTTP client");
        Client { base, http }
    }

    fn rest_timeout() -> std::time::Duration {
        std::time::Duration::from_secs(10)
    }

    pub fn base(&self) -> &str {
        &self.base
    }

    async fn get_json<T: DeserializeOwned>(&self, path: &str) -> anyhow::Result<T> {
        Ok(self
            .http
            .get(format!("{}{path}", self.base))
            .timeout(Self::rest_timeout())
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }

    async fn post_json<B: Serialize>(&self, path: &str, body: &B) -> anyhow::Result<()> {
        let res = self
            .http
            .post(format!("{}{path}", self.base))
            .timeout(Self::rest_timeout())
            .json(body)
            .send()
            .await?;
        if res.status().is_success() {
            Ok(())
        } else {
            let status = res.status();
            let text = res.text().await.unwrap_or_default();
            Err(anyhow!("{status}: {text}"))
        }
    }

    pub async fn devices(&self) -> anyhow::Result<Vec<DeviceInfo>> {
        self.get_json("/api/devices").await
    }

    pub async fn health(&self) -> anyhow::Result<Health> {
        self.get_json("/api/health").await
    }

    pub async fn now_playing(&self) -> anyhow::Result<NowPlaying> {
        self.get_json("/api/now-playing").await
    }

    pub async fn set_volume(&self, id: &str, v: f32) -> anyhow::Result<()> {
        self.post_json(&format!("/api/devices/{id}/volume"), &SetVolume { v })
            .await
    }

    pub async fn set_delay(&self, id: &str, ms: i64) -> anyhow::Result<()> {
        self.post_json(&format!("/api/devices/{id}/delay"), &SetDelay { ms })
            .await
    }

    pub async fn set_enabled(&self, id: &str, on: bool) -> anyhow::Result<()> {
        self.post_json(&format!("/api/devices/{id}/enabled"), &SetEnabled { on })
            .await
    }

    /// Fetch arbitrary bytes (cover art; may be an external https URL).
    pub async fn fetch_bytes(&self, url: &str) -> anyhow::Result<Vec<u8>> {
        Ok(self
            .http
            .get(url)
            .timeout(Self::rest_timeout())
            .send()
            .await?
            .error_for_status()?
            .bytes()
            .await?
            .to_vec())
    }

    /// Subscribe to `/api/events`; runs until the stream ends or errors.
    /// `on_open` fires once the response is established.
    pub async fn events(
        &self,
        mut on_open: impl FnMut(),
        mut on_event: impl FnMut(ApiEvent),
    ) -> anyhow::Result<()> {
        let res = self
            .http
            .get(format!("{}/api/events", self.base))
            .send()
            .await
            .context("connecting to event stream")?
            .error_for_status()?;
        on_open();

        let mut stream = res.bytes_stream();
        // Buffer BYTES and only decode complete blocks: an event's UTF-8 can
        // be split across network chunks, and the block delimiter (\n\n) is
        // ASCII, so decoding per block is always safe.
        let mut buf: Vec<u8> = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.context("reading event stream")?;
            buf.extend_from_slice(&chunk);
            while let Some(pos) = buf.windows(2).position(|w| w == b"\n\n") {
                let block: Vec<u8> = buf.drain(..pos + 2).collect();
                let block = String::from_utf8_lossy(&block);
                for line in block.lines() {
                    // Keep-alives are comment lines starting with ':'.
                    if let Some(data) = line.strip_prefix("data:") {
                        match serde_json::from_str::<ApiEvent>(data.trim_start()) {
                            Ok(ev) => on_event(ev),
                            Err(e) => tracing::warn!("unparseable event {data:?}: {e}"),
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base_url_is_normalized() {
        assert_eq!(Client::new("http://x:1/").base(), "http://x:1");
        assert_eq!(Client::new("http://x:1///").base(), "http://x:1");
    }
}
