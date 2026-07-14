//! REST API + SSE event stream + audio stream endpoints + embedded web UI.
//!
//! ```text
//! GET  /                          static web UI
//! GET  /stream/{device_id}        infinite WAV (what Cast devices fetch)
//! GET  /api/devices               device list
//! POST /api/devices/{id}/volume   {"v": 0.0–1.0}
//! POST /api/devices/{id}/delay    {"ms": …}
//! POST /api/devices/{id}/enabled  {"on": bool}
//! GET  /api/now-playing
//! GET  /api/events                SSE: ApiEvent JSON, initial snapshot first
//! GET  /api/health
//! ```

use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{header, HeaderMap, Method, StatusCode};
use axum::response::sse::{Event as SseEvent, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use castfan_types::{ApiEvent, DeviceInfo, Health, NowPlaying, SetDelay, SetEnabled, SetVolume};
use futures_util::stream::{self, Stream, StreamExt};
use parking_lot::Mutex;
use tokio_util::sync::CancellationToken;

use crate::events::Bus;
use crate::registry::{Registry, RegistryError};
use crate::ring::RingBuffer;
use crate::stream::wav_stream;

pub struct AppState {
    pub registry: Arc<Registry>,
    pub ring: Arc<RingBuffer>,
    pub bus: Bus,
    pub now_playing: Arc<Mutex<NowPlaying>>,
    pub started: Instant,
    pub spotify_device_name: String,
    /// Where runtime overrides are persisted after each mutation.
    pub state_path: PathBuf,
    /// Ends the otherwise-infinite WAV/SSE bodies on daemon shutdown —
    /// without this, axum's graceful shutdown waits on them forever.
    pub shutdown: CancellationToken,
    /// Serializes state-file writes (save uses one fixed tmp path; two
    /// concurrent API mutations must not interleave write and rename).
    pub persist_lock: Mutex<()>,
}

impl AppState {
    fn persist(&self) {
        let _guard = self.persist_lock.lock();
        if let Err(e) = self.registry.runtime_state().save(&self.state_path) {
            tracing::warn!(
                "failed to persist state to {}: {e}",
                self.state_path.display()
            );
        }
    }

    /// Current full state as self-contained events (SSE snapshot/resync).
    fn snapshot_events(&self) -> std::collections::VecDeque<ApiEvent> {
        self.registry
            .snapshot()
            .into_iter()
            .map(|device| ApiEvent::DeviceChanged { device })
            .chain(std::iter::once(ApiEvent::NowPlayingChanged {
                now_playing: self.now_playing.lock().clone(),
            }))
            .collect()
    }
}

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/stream/{device_id}", get(stream_wav_handler))
        .route("/api/devices", get(list_devices))
        .route("/api/devices/{id}/volume", post(set_volume))
        .route("/api/devices/{id}/delay", post(set_delay))
        .route("/api/devices/{id}/enabled", post(set_enabled))
        .route("/api/now-playing", get(now_playing))
        .route("/api/events", get(sse_events))
        .route("/api/health", get(health))
        .with_state(state)
}

struct ApiError(StatusCode, String);

impl From<RegistryError> for ApiError {
    fn from(e: RegistryError) -> Self {
        match e {
            RegistryError::UnknownDevice => ApiError(StatusCode::NOT_FOUND, e.to_string()),
            RegistryError::InvalidValue(msg) => ApiError(StatusCode::BAD_REQUEST, msg),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(serde_json::json!({ "error": self.1 }))).into_response()
    }
}

async fn index() -> Html<&'static str> {
    Html(include_str!("ui/index.html"))
}

async fn stream_wav_handler(
    State(st): State<Arc<AppState>>,
    Path(device_id): Path<String>,
    method: Method,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    // DLNA renderers get a `.wav`-suffixed URL (some refuse extensionless
    // paths, and query strings trip Yamaha's TrackURI parser). They also
    // want different response framing than Cast devices.
    let dlna = device_id.ends_with(".wav");
    let device_id = device_id.strip_suffix(".wav").unwrap_or(&device_id);
    let device = st
        .registry
        .get(device_id)
        .ok_or(ApiError(StatusCode::NOT_FOUND, "unknown device".into()))?;

    let mut res = Response::builder()
        .header(header::CONTENT_TYPE, "audio/wav")
        .header(header::CACHE_CONTROL, "no-store, no-transform");

    if dlna {
        // Most-compatible DLNA mode (à la swyh-rs): identity framing with a
        // near-u32-max Content-Length instead of chunked; DLNA streaming
        // headers; honor contentFeatures requests; 206 for a `bytes=0-`
        // probe (Linn/Yamaha probing) and 200 for anything else.
        const DLNA_LEN: u64 = u32::MAX as u64 - 1;
        res = res
            .header(header::CONTENT_LENGTH, DLNA_LEN)
            .header("TransferMode.dlna.org", "Streaming");
        if headers.contains_key("getcontentFeatures.dlna.org") {
            res = res.header(
                "contentFeatures.dlna.org",
                "DLNA.ORG_PN=WAV;DLNA.ORG_OP=01;DLNA.ORG_CI=0;DLNA.ORG_FLAGS=03700000000000000000000000000000",
            );
        }
        let full_range = headers
            .get(header::RANGE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|r| r.trim() == "bytes=0-");
        if full_range {
            res = res.status(StatusCode::PARTIAL_CONTENT).header(
                header::CONTENT_RANGE,
                format!("bytes 0-{}/{}", DLNA_LEN - 1, DLNA_LEN),
            );
        }
        if method == Method::HEAD {
            // Probe: same headers, no body (renderers HEAD before GET).
            return Ok(res.body(Body::empty()).expect("static response parts"));
        }
    } else {
        res = res.header(header::ACCEPT_RANGES, "none");
        if method == Method::HEAD {
            return Ok(res.body(Body::empty()).expect("static response parts"));
        }
    }

    tracing::info!(device = %device.id, dlna, "stream client connected");
    let body = Body::from_stream(
        wav_stream(st.ring.clone(), device, st.registry.base_delay_ms)
            .take_until(st.shutdown.clone().cancelled_owned()),
    );
    Ok(res.body(body).expect("static response parts"))
}

async fn list_devices(State(st): State<Arc<AppState>>) -> Json<Vec<DeviceInfo>> {
    Json(st.registry.snapshot())
}

async fn set_volume(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(body): Json<SetVolume>,
) -> Result<Json<DeviceInfo>, ApiError> {
    let info = st.registry.set_volume(&id, body.v)?;
    st.persist();
    Ok(Json(info))
}

async fn set_delay(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(body): Json<SetDelay>,
) -> Result<Json<DeviceInfo>, ApiError> {
    let info = st.registry.set_delay(&id, body.ms)?;
    st.persist();
    Ok(Json(info))
}

async fn set_enabled(
    State(st): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(body): Json<SetEnabled>,
) -> Result<Json<DeviceInfo>, ApiError> {
    let info = st.registry.set_enabled(&id, body.on)?;
    st.persist();
    Ok(Json(info))
}

async fn now_playing(State(st): State<Arc<AppState>>) -> Json<NowPlaying> {
    Json(st.now_playing.lock().clone())
}

async fn health(State(st): State<Arc<AppState>>) -> Json<Health> {
    Json(Health {
        status: "ok".into(),
        version: env!("CARGO_PKG_VERSION").into(),
        spotify_device_name: st.spotify_device_name.clone(),
        uptime_s: st.started.elapsed().as_secs(),
        ring_write_frame: st.ring.write_frame(),
        base_delay_ms: st.registry.base_delay_ms,
        delay_min_ms: st.registry.delay_bounds.0,
        delay_max_ms: st.registry.delay_bounds.1,
    })
}

async fn sse_events(
    State(st): State<Arc<AppState>>,
) -> Sse<impl Stream<Item = Result<SseEvent, Infallible>>> {
    struct SseState {
        rx: tokio::sync::broadcast::Receiver<ApiEvent>,
        /// Snapshot events queued for delivery: the initial state, and a
        /// full re-sync whenever this receiver lagged the bus (events are
        /// self-contained absolute states, so replaying is always safe).
        backlog: std::collections::VecDeque<ApiEvent>,
        app: Arc<AppState>,
    }

    // Subscribe BEFORE snapshotting so no change can fall between the two
    // (a duplicate event is harmless — every event carries absolute state).
    let rx = st.bus.subscribe();
    let backlog = st.snapshot_events();

    let events = stream::unfold(
        SseState {
            rx,
            backlog,
            app: st.clone(),
        },
        |mut s| async move {
            loop {
                if let Some(ev) = s.backlog.pop_front() {
                    return Some((ev, s));
                }
                match s.rx.recv().await {
                    Ok(ev) => return Some((ev, s)),
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                        tracing::debug!("SSE client lagged {n} events; re-syncing with snapshot");
                        s.backlog = s.app.snapshot_events();
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => return None,
                }
            }
        },
    )
    .map(|ev| {
        Ok(SseEvent::default()
            .json_data(&ev)
            .expect("ApiEvent serializes"))
    })
    .take_until(st.shutdown.clone().cancelled_owned());
    Sse::new(events).keep_alive(KeepAlive::default())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Config, RuntimeState};
    use crate::events::new_bus;
    use crate::ring::SAMPLE_RATE;

    fn state() -> Arc<AppState> {
        let cfg: Config = toml::from_str(
            r#"
            [[devices]]
            name = "Kitchen speaker"
            "#,
        )
        .unwrap();
        let bus = new_bus();
        let registry = Arc::new(Registry::new(&cfg, &RuntimeState::default(), bus.clone()));
        Arc::new(AppState {
            registry,
            ring: Arc::new(RingBuffer::new(SAMPLE_RATE)),
            bus,
            now_playing: Arc::new(Mutex::new(NowPlaying::default())),
            started: Instant::now(),
            spotify_device_name: "Whole Home".into(),
            state_path: std::env::temp_dir()
                .join(format!("castfan-api-test-{}.toml", std::process::id())),
            shutdown: CancellationToken::new(),
            persist_lock: Mutex::new(()),
        })
    }

    async fn body_json(res: Response) -> serde_json::Value {
        let bytes = axum::body::to_bytes(res.into_body(), 1 << 20)
            .await
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[tokio::test]
    async fn rest_roundtrip() {
        use tower::ServiceExt; // oneshot

        let app = router(state());

        let res = app
            .clone()
            .oneshot(
                axum::http::Request::get("/api/devices")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let v = body_json(res).await;
        assert_eq!(v[0]["id"], "kitchen-speaker");

        let res = app
            .clone()
            .oneshot(
                axum::http::Request::post("/api/devices/kitchen-speaker/volume")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"v": 0.75}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let body = body_json(res).await;
        // Cast device: the POST sets the INTENT; the displayed volume
        // follows once the device reports progress (volume controller).
        assert_eq!(body["desired_volume"], 0.75);
        assert_eq!(body["volume"], 0.5);

        let res = app
            .clone()
            .oneshot(
                axum::http::Request::post("/api/devices/nope/volume")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"v": 0.5}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::NOT_FOUND);

        let res = app
            .clone()
            .oneshot(
                axum::http::Request::post("/api/devices/kitchen-speaker/delay")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"ms": -99999}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);

        let res = app
            .oneshot(
                axum::http::Request::get("/api/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(body_json(res).await["spotify_device_name"], "Whole Home");
    }

    #[tokio::test]
    async fn stream_endpoint_serves_wav_header() {
        use tower::ServiceExt;

        let st = state();
        st.ring.write(&vec![0i16; 4410 * 2]);
        let app = router(st);
        let res = app
            .oneshot(
                axum::http::Request::get("/stream/kitchen-speaker")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(res.headers()[header::CONTENT_TYPE], "audio/wav");
        // Only check the head of the (infinite) body.
        let mut body = res.into_body().into_data_stream();
        let first = body.next().await.unwrap().unwrap();
        assert_eq!(&first[..4], b"RIFF");
    }
}
