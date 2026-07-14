//! DLNA/UPnP-AV MediaRenderer outputs (AV receivers, smart TVs): SSDP
//! discovery, AVTransport LOAD/play, RenderingControl volume/mute. Pull-
//! based exactly like Cast — the renderer fetches this daemon's WAV stream —
//! so the delay/volume model carries over unchanged.
//!
//! Protocol notes baked in from field research (swyh-rs, Yamaha MusicCast):
//! - resolve control URLs against LOCATION's host:port, never URLBase
//!   (Yamaha firmware advertises a wrong URLBase port);
//! - stream URLs must have NO query string (Yamaha's TrackURI echo emits
//!   unescaped `&`, breaking its own XML) — the `.wav` path suffix also
//!   helps picky renderers;
//! - SOAPACTION value must be double-quoted; serviceType matched by prefix
//!   (version-agnostic) but echoed verbatim in SOAPACTION;
//! - GENA eventing is broken on Yamaha (no transport-state notifications) —
//!   poll GetTransportInfo instead;
//! - volume range comes from the RenderingControl SCPD (not always 0–100).

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Context};
use castfan_types::{ApiEvent, DeviceKind, DeviceState, NowPlaying, PlaybackState};
use parking_lot::Mutex;
use tokio::net::UdpSocket;
use tokio::sync::broadcast::error::RecvError;
use tokio_util::sync::CancellationToken;

use crate::cast::{local_ip_for, wait_for_change};
use crate::events::Bus;
use crate::registry::{Device, Registry};

const SSDP_ADDR: &str = "239.255.255.250:1900";
const MEDIA_RENDERER: &str = "urn:schemas-upnp-org:device:MediaRenderer:1";
/// Re-scan cadence (user-facing "new devices show up within ~10 s").
const SCAN_INTERVAL: Duration = Duration::from_secs(10);
/// How long to collect M-SEARCH responses (MX=3 + slack).
const COLLECT_FOR: Duration = Duration::from_millis(3500);
const TRANSPORT_POLL: Duration = Duration::from_secs(2);

pub struct DlnaOptions {
    pub advertise_host: Option<String>,
    pub http_port: u16,
    pub stream_title: String,
    pub now_playing: Arc<Mutex<NowPlaying>>,
    /// Ring buffer, for latency measurement (head position).
    pub ring: Arc<crate::ring::RingBuffer>,
}

/// Control endpoints extracted from a renderer's description document.
#[derive(Clone, Debug, PartialEq)]
pub struct Endpoints {
    pub friendly_name: String,
    pub av_control: String,
    pub av_service_type: String,
    pub rc_control: String,
    pub rc_service_type: String,
    /// RenderingControl volume maximum (from SCPD; 100 if unknown).
    pub vol_max: u32,
}

type EndpointMap = Arc<Mutex<HashMap<String, (SocketAddr, Endpoints)>>>;

fn http() -> &'static reqwest::Client {
    static CLIENT: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(6))
            .build()
            .expect("building DLNA HTTP client")
    })
}

pub async fn run(
    registry: Arc<Registry>,
    bus: Bus,
    opts: DlnaOptions,
    shutdown: CancellationToken,
) {
    let opts = Arc::new(opts);
    let endpoints: EndpointMap = Arc::new(Mutex::new(HashMap::new()));
    let mut rx = bus.subscribe();
    let mut handles = vec![tokio::spawn(discovery_task(
        registry.clone(),
        endpoints.clone(),
        shutdown.clone(),
    ))];
    let mut supervised = std::collections::HashSet::new();

    let mut spawn_for = |device: Arc<Device>, handles: &mut Vec<tokio::task::JoinHandle<()>>| {
        if device.kind != DeviceKind::Dlna || !supervised.insert(device.id.clone()) {
            return;
        }
        handles.push(tokio::spawn(supervise(
            registry.clone(),
            device,
            bus.clone(),
            opts.clone(),
            endpoints.clone(),
            shutdown.clone(),
        )));
    };

    for device in registry.all() {
        spawn_for(device, &mut handles);
    }
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            ev = rx.recv() => match ev {
                Ok(ApiEvent::DeviceChanged { device: d }) => {
                    if let Some(device) = registry.get(&d.id) {
                        spawn_for(device, &mut handles);
                    }
                }
                Ok(_) => {}
                Err(RecvError::Lagged(_)) => {
                    for device in registry.all() {
                        spawn_for(device, &mut handles);
                    }
                }
                Err(RecvError::Closed) => break,
            }
        }
    }
    for h in handles {
        let _ = h.await;
    }
    tracing::info!("dlna controller stopped");
}

// ---------------------------------------------------------------- discovery

async fn discovery_task(
    registry: Arc<Registry>,
    endpoints: EndpointMap,
    shutdown: CancellationToken,
) {
    // LOCATION → last successful parse; avoids re-fetching descriptions.
    let mut known: HashMap<String, ()> = HashMap::new();
    loop {
        if shutdown.is_cancelled() {
            return;
        }
        match scan().await {
            Ok(locations) => {
                for location in locations {
                    let fresh = !known.contains_key(&location);
                    if !fresh {
                        continue;
                    }
                    match fetch_endpoints(&location).await {
                        Ok((addr, eps)) => {
                            known.insert(location.clone(), ());
                            let name = eps.friendly_name.clone();
                            registry.add_discovered(&name, DeviceKind::Dlna);
                            // Match by friendly name (same rule as Cast).
                            for device in registry.all() {
                                if device.kind == DeviceKind::Dlna && device.name == name {
                                    endpoints
                                        .lock()
                                        .insert(device.id.clone(), (addr, eps.clone()));
                                    if device.addr() != Some(addr) {
                                        tracing::info!(device = %device.id, %addr, %location, "dlna renderer resolved");
                                    }
                                    registry.set_addr(&device.id, Some(addr));
                                }
                            }
                        }
                        Err(e) => {
                            tracing::debug!(%location, "ignoring renderer: {e:#}");
                        }
                    }
                }
            }
            Err(e) => tracing::warn!("ssdp scan failed: {e:#}"),
        }
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep(SCAN_INTERVAL) => {}
        }
    }
}

/// One-shot discovery with parsed endpoints (spike/diagnostic use).
pub async fn discover_once() -> anyhow::Result<Vec<(SocketAddr, Endpoints)>> {
    let mut out = Vec::new();
    for location in scan().await? {
        match fetch_endpoints(&location).await {
            Ok(pair) => out.push(pair),
            Err(e) => tracing::debug!(%location, "skipping: {e:#}"),
        }
    }
    Ok(out)
}

/// One M-SEARCH round: returns deduped LOCATION urls of MediaRenderers.
async fn scan() -> anyhow::Result<Vec<String>> {
    let sock = UdpSocket::bind("0.0.0.0:0")
        .await
        .context("binding ssdp socket")?;
    sock.set_multicast_ttl_v4(2).ok();
    let msearch = format!(
        "M-SEARCH * HTTP/1.1\r\nHOST: {SSDP_ADDR}\r\nMAN: \"ssdp:discover\"\r\nMX: 3\r\nST: {MEDIA_RENDERER}\r\n\r\n"
    );
    // UDP: fire twice for reliability (UDA recommendation).
    for _ in 0..2 {
        sock.send_to(msearch.as_bytes(), SSDP_ADDR)
            .await
            .context("sending M-SEARCH")?;
    }

    let mut locations = Vec::new();
    let mut buf = [0u8; 2048];
    let deadline = tokio::time::Instant::now() + COLLECT_FOR;
    loop {
        let timeout = deadline.saturating_duration_since(tokio::time::Instant::now());
        if timeout.is_zero() {
            break;
        }
        match tokio::time::timeout(timeout, sock.recv_from(&mut buf)).await {
            Ok(Ok((n, _peer))) => {
                let response = String::from_utf8_lossy(&buf[..n]);
                if let Some(loc) = header_value(&response, "location") {
                    if !locations.contains(&loc) {
                        locations.push(loc);
                    }
                }
            }
            Ok(Err(e)) => return Err(e.into()),
            Err(_) => break, // collection window over
        }
    }
    Ok(locations)
}

/// Case-insensitive HTTP-ish header extraction from an SSDP datagram.
fn header_value(datagram: &str, name: &str) -> Option<String> {
    datagram.lines().find_map(|line| {
        let (k, v) = line.split_once(':')?;
        k.trim()
            .eq_ignore_ascii_case(name)
            .then(|| v.trim().to_string())
    })
}

/// Fetch + parse a renderer's description document into control endpoints.
async fn fetch_endpoints(location: &str) -> anyhow::Result<(SocketAddr, Endpoints)> {
    let base = base_url(location)?;
    let addr = {
        let host = base.strip_prefix("http://").unwrap_or(&base);
        tokio::net::lookup_host(host)
            .await
            .ok()
            .and_then(|mut a| a.next())
            .with_context(|| format!("resolving {host}"))?
    };
    let body = http()
        .get(location)
        .send()
        .await
        .and_then(|r| r.error_for_status())
        .with_context(|| format!("fetching {location}"))?
        .text()
        .await?;
    let mut eps = parse_description(&body, &base)?;

    // Volume range lives in the RenderingControl SCPD; 0–100 is only the
    // common case, not the spec.
    if let Some(scpd_url) = parse_scpd_url(&body, &base) {
        if let Ok(resp) = http().get(&scpd_url).send().await {
            if let Ok(text) = resp.text().await {
                if let Some(max) = parse_volume_max(&text) {
                    eps.vol_max = max;
                }
            }
        }
    }
    Ok((addr, eps))
}

/// `http://host:port` part of a URL (control URLs resolve against this —
/// deliberately NOT URLBase; see module docs).
fn base_url(location: &str) -> anyhow::Result<String> {
    let rest = location
        .strip_prefix("http://")
        .ok_or_else(|| anyhow!("unsupported LOCATION {location}"))?;
    let host = rest.split('/').next().unwrap_or(rest);
    Ok(format!("http://{host}"))
}

fn resolve(base: &str, control_url: &str) -> String {
    if control_url.starts_with("http://") || control_url.starts_with("https://") {
        control_url.to_string()
    } else if control_url.starts_with('/') {
        format!("{base}{control_url}")
    } else {
        // Some renderers omit the leading slash (Harman Kardon).
        format!("{base}/{control_url}")
    }
}

fn tag_text<'a>(node: roxmltree::Node<'a, 'a>, tag: &str) -> Option<&'a str> {
    node.descendants()
        .find(|n| n.tag_name().name() == tag)
        .and_then(|n| n.text())
        .map(str::trim)
}

/// Text of a DIRECT child element — needed wherever descendants() could
/// leak into embedded `<deviceList>` devices.
fn child_text<'a>(node: roxmltree::Node<'a, 'a>, tag: &str) -> Option<&'a str> {
    node.children()
        .find(|n| n.tag_name().name() == tag)
        .and_then(|n| n.text())
        .map(str::trim)
}

/// A device's OWN services (its serviceList child), excluding embedded
/// devices' services — combo devices (TV + nested renderer/server) would
/// otherwise cross-wire control URLs between logical devices.
fn own_services<'a>(
    device: roxmltree::Node<'a, 'a>,
) -> impl Iterator<Item = roxmltree::Node<'a, 'a>> {
    device
        .children()
        .filter(|n| n.tag_name().name() == "serviceList")
        .flat_map(|sl| sl.children().filter(|n| n.tag_name().name() == "service"))
}

/// Parse a device description into endpoints. Walks embedded devices too
/// (TVs often nest the MediaRenderer), but each candidate device only
/// contributes its own services.
fn parse_description(xml: &str, base: &str) -> anyhow::Result<Endpoints> {
    let doc = roxmltree::Document::parse(xml).context("parsing description XML")?;
    let mut friendly_name = None;
    let mut av: Option<(String, String)> = None; // (serviceType, controlURL)
    let mut rc: Option<(String, String)> = None;

    for device in doc
        .descendants()
        .filter(|n| n.tag_name().name() == "device")
    {
        let dtype = child_text(device, "deviceType").unwrap_or("");
        if !dtype.starts_with("urn:schemas-upnp-org:device:MediaRenderer:") {
            continue;
        }
        friendly_name = child_text(device, "friendlyName").map(str::to_string);
        for service in own_services(device) {
            let stype = child_text(service, "serviceType").unwrap_or("").to_string();
            let Some(control) = child_text(service, "controlURL") else {
                continue;
            };
            let control = resolve(base, control);
            // Version-agnostic prefix match; SOAPACTION echoes the
            // advertised URN verbatim.
            if stype.starts_with("urn:schemas-upnp-org:service:AVTransport:") {
                av = Some((stype, control));
            } else if stype.starts_with("urn:schemas-upnp-org:service:RenderingControl:") {
                rc = Some((stype, control));
            }
        }
        if av.is_some() {
            break;
        }
    }

    let friendly_name = friendly_name.ok_or_else(|| anyhow!("no MediaRenderer device found"))?;
    let (av_service_type, av_control) = av.ok_or_else(|| anyhow!("no AVTransport service"))?;
    let (rc_service_type, rc_control) = rc.ok_or_else(|| anyhow!("no RenderingControl service"))?;
    Ok(Endpoints {
        friendly_name,
        av_control,
        av_service_type,
        rc_control,
        rc_service_type,
        vol_max: 100,
    })
}

/// SCPDURL of the MediaRenderer's own RenderingControl service.
fn parse_scpd_url(xml: &str, base: &str) -> Option<String> {
    let doc = roxmltree::Document::parse(xml).ok()?;
    for device in doc
        .descendants()
        .filter(|n| n.tag_name().name() == "device")
    {
        let dtype = child_text(device, "deviceType").unwrap_or("");
        if !dtype.starts_with("urn:schemas-upnp-org:device:MediaRenderer:") {
            continue;
        }
        for service in own_services(device) {
            let stype = child_text(service, "serviceType").unwrap_or("");
            if stype.starts_with("urn:schemas-upnp-org:service:RenderingControl:") {
                return child_text(service, "SCPDURL").map(|u| resolve(base, u));
            }
        }
    }
    None
}

/// Maximum of the `Volume` state variable's allowedValueRange in an SCPD.
fn parse_volume_max(scpd_xml: &str) -> Option<u32> {
    let doc = roxmltree::Document::parse(scpd_xml).ok()?;
    for var in doc
        .descendants()
        .filter(|n| n.tag_name().name() == "stateVariable")
    {
        if tag_text(var, "name") == Some("Volume") {
            return tag_text(var, "maximum").and_then(|m| m.parse().ok());
        }
    }
    None
}

// ------------------------------------------------------------------- soap

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

async fn soap(
    control_url: &str,
    service_type: &str,
    action: &str,
    args: &str,
) -> anyhow::Result<String> {
    let body = format!(
        r#"<?xml version="1.0" encoding="utf-8"?><s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/"><s:Body><u:{action} xmlns:u="{service_type}">{args}</u:{action}></s:Body></s:Envelope>"#
    );
    let res = http()
        .post(control_url)
        .header("Content-Type", r#"text/xml; charset="utf-8""#)
        // The quotes around the value are REQUIRED.
        .header("SOAPACTION", format!("\"{service_type}#{action}\""))
        .body(body)
        .send()
        .await
        .with_context(|| format!("{action} to {control_url}"))?;
    let status = res.status();
    let text = res.text().await.unwrap_or_default();
    if !status.is_success() {
        let detail = soap_field(&text, "errorDescription").unwrap_or_default();
        bail!("{action} failed: HTTP {status} {detail}");
    }
    Ok(text)
}

/// Extract a named element's text from a SOAP response (namespace-blind).
fn soap_field(xml: &str, tag: &str) -> Option<String> {
    let doc = roxmltree::Document::parse(xml).ok()?;
    doc.descendants()
        .find(|n| n.tag_name().name() == tag)
        .and_then(|n| n.text())
        .map(|t| t.trim().to_string())
}

fn didl_metadata(title: &str, stream_url: &str) -> String {
    // protocolInfo string proven across renderer zoos incl. Yamaha
    // (swyh-rs WAV_PROT_INFO); FLAGS advertise streaming + http-stalling.
    format!(
        r#"<DIDL-Lite xmlns="urn:schemas-upnp-org:metadata-1-0/DIDL-Lite/" xmlns:dc="http://purl.org/dc/elements/1.1/" xmlns:upnp="urn:schemas-upnp-org:metadata-1-0/upnp/"><item id="1" parentID="0" restricted="0"><dc:title>{}</dc:title><res bitsPerSample="16" nrAudioChannels="2" sampleFrequency="44100" protocolInfo="http-get:*:audio/wav:DLNA.ORG_PN=WAV;DLNA.ORG_OP=01;DLNA.ORG_CI=0;DLNA.ORG_FLAGS=03700000000000000000000000000000" duration="00:00:00">{}</res><upnp:class>object.item.audioItem.musicTrack</upnp:class></item></DIDL-Lite>"#,
        xml_escape(title),
        xml_escape(stream_url),
    )
}

pub async fn set_uri(eps: &Endpoints, stream_url: &str, title: &str) -> anyhow::Result<()> {
    let didl = xml_escape(&didl_metadata(title, stream_url));
    let args = format!(
        "<InstanceID>0</InstanceID><CurrentURI>{}</CurrentURI><CurrentURIMetaData>{didl}</CurrentURIMetaData>",
        xml_escape(stream_url)
    );
    soap(
        &eps.av_control,
        &eps.av_service_type,
        "SetAVTransportURI",
        &args,
    )
    .await?;
    Ok(())
}

pub async fn play(eps: &Endpoints) -> anyhow::Result<()> {
    soap(
        &eps.av_control,
        &eps.av_service_type,
        "Play",
        "<InstanceID>0</InstanceID><Speed>1</Speed>",
    )
    .await?;
    Ok(())
}

pub async fn stop(eps: &Endpoints) -> anyhow::Result<()> {
    soap(
        &eps.av_control,
        &eps.av_service_type,
        "Stop",
        "<InstanceID>0</InstanceID>",
    )
    .await?;
    Ok(())
}

pub async fn transport_state(eps: &Endpoints) -> anyhow::Result<String> {
    let res = soap(
        &eps.av_control,
        &eps.av_service_type,
        "GetTransportInfo",
        "<InstanceID>0</InstanceID>",
    )
    .await?;
    soap_field(&res, "CurrentTransportState")
        .ok_or_else(|| anyhow!("no transport state in response"))
}

pub async fn set_volume(eps: &Endpoints, v: f32) -> anyhow::Result<()> {
    let scaled = (v.clamp(0.0, 1.0) * eps.vol_max as f32).round() as u32;
    let args = format!(
        "<InstanceID>0</InstanceID><Channel>Master</Channel><DesiredVolume>{scaled}</DesiredVolume>"
    );
    soap(&eps.rc_control, &eps.rc_service_type, "SetVolume", &args).await?;
    Ok(())
}

pub async fn get_volume(eps: &Endpoints) -> anyhow::Result<f32> {
    let res = soap(
        &eps.rc_control,
        &eps.rc_service_type,
        "GetVolume",
        "<InstanceID>0</InstanceID><Channel>Master</Channel>",
    )
    .await?;
    let cur: u32 = soap_field(&res, "CurrentVolume")
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| anyhow!("no CurrentVolume in response"))?;
    Ok((cur as f32 / eps.vol_max.max(1) as f32).clamp(0.0, 1.0))
}

pub async fn set_mute(eps: &Endpoints, muted: bool) -> anyhow::Result<()> {
    let args = format!(
        "<InstanceID>0</InstanceID><Channel>Master</Channel><DesiredMute>{}</DesiredMute>",
        muted as u8
    );
    soap(&eps.rc_control, &eps.rc_service_type, "SetMute", &args).await?;
    Ok(())
}

/// Playback position in seconds (RelTime). Parsed with plain string ops:
/// Yamaha's GetPositionInfo response can contain UNESCAPED `&` in TrackURI
/// (firmware bug), which breaks real XML parsers.
pub async fn position_secs(eps: &Endpoints) -> anyhow::Result<Option<f64>> {
    let res = soap(
        &eps.av_control,
        &eps.av_service_type,
        "GetPositionInfo",
        "<InstanceID>0</InstanceID>",
    )
    .await?;
    Ok(extract_reltime_secs(&res))
}

/// `<RelTime>H:MM:SS</RelTime>` → seconds; None for NOT_IMPLEMENTED/absent.
fn extract_reltime_secs(xml: &str) -> Option<f64> {
    let start = xml.find("<RelTime>")? + "<RelTime>".len();
    let end = xml[start..].find("</RelTime>")? + start;
    let raw = xml[start..end].trim();
    let mut parts = raw.split(':');
    let h: f64 = parts.next()?.trim().parse().ok()?;
    let m: f64 = parts.next()?.trim().parse().ok()?;
    // Seconds may carry fractions ("SS.mmm").
    let s: f64 = parts.next()?.trim().parse().ok()?;
    Some(h * 3600.0 + m * 60.0 + s)
}

// -------------------------------------------------------------- supervisor

async fn supervise(
    registry: Arc<Registry>,
    device: Arc<Device>,
    bus: Bus,
    opts: Arc<DlnaOptions>,
    endpoints: EndpointMap,
    shutdown: CancellationToken,
) {
    let mut rx = bus.subscribe();
    let mut backoff = Duration::from_secs(1);
    loop {
        if shutdown.is_cancelled() {
            return;
        }
        if !device.enabled() {
            registry.set_state(&device.id, DeviceState::Disabled);
            if !wait_for_change(&mut rx, &device.id, &shutdown).await {
                return;
            }
            continue;
        }
        let Some((addr, eps)) = endpoints.lock().get(&device.id).cloned() else {
            registry.set_state(&device.id, DeviceState::Discovering);
            if !wait_for_change(&mut rx, &device.id, &shutdown).await {
                return;
            }
            continue;
        };

        registry.set_state(&device.id, DeviceState::Connecting);
        let started = tokio::time::Instant::now();
        let end = session(&registry, &device, &bus, &opts, addr, &eps, &shutdown).await;
        if shutdown.is_cancelled() {
            let _ = stop(&eps).await;
            return;
        }
        match end {
            SessionEnd::Quit => {
                let _ = stop(&eps).await;
                continue;
            }
            SessionEnd::Hijacked => {
                registry.set_state(&device.id, DeviceState::Hijacked);
                tracing::warn!(device = %device.id, "renderer taken over / stopped externally; standing down");
                while device.enabled() && device.state() == DeviceState::Hijacked {
                    if !wait_for_change(&mut rx, &device.id, &shutdown).await {
                        return;
                    }
                }
                backoff = Duration::from_secs(1);
            }
            SessionEnd::Error(e) => {
                if started.elapsed() > Duration::from_secs(60) {
                    backoff = Duration::from_secs(1);
                }
                tracing::warn!(device = %device.id, "dlna session error: {e}; retrying in {backoff:?}");
                registry.set_state(&device.id, DeviceState::Reconnecting);
                tokio::select! {
                    _ = shutdown.cancelled() => return,
                    _ = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(Duration::from_secs(30));
            }
        }
    }
}

enum SessionEnd {
    Quit,
    Hijacked,
    Error(String),
}

/// The DLNA identity framing caps a response at ~u32::MAX bytes (~6.8 h of
/// PCM); re-LOAD proactively before hyper ends the stream, so an
/// end-of-response STOPPED never gets mistaken for an external takeover.
const RELOAD_BEFORE_CAP: Duration = Duration::from_secs(6 * 60 * 60);

/// One renderer session: LOAD + Play, then poll transport state + volume,
/// applying desired-volume changes and pause-mute along the way.
///
/// Event-loss hardening: the bus is subscribed BEFORE the SOAP handshake
/// (a disable/slider change landing mid-connect must not vanish), and the
/// 2 s poll is both a hard deadline (bus chatter can't starve it) and a
/// full reconciliation point — enabled flag, desired volume and mute are
/// re-checked from authoritative state, so even a Lagged receiver only
/// delays convergence by one poll.
async fn session(
    registry: &Registry,
    device: &Arc<Device>,
    bus: &Bus,
    opts: &DlnaOptions,
    addr: SocketAddr,
    eps: &Endpoints,
    shutdown: &CancellationToken,
) -> SessionEnd {
    let host = match &opts.advertise_host {
        Some(h) => h.clone(),
        None => match local_ip_for(addr) {
            Some(ip) => ip.to_string(),
            None => return SessionEnd::Error("no route to renderer".into()),
        },
    };
    // Plain path, no query string (Yamaha TrackURI bug); `.wav` suffix for
    // picky renderers. The api handler strips the extension.
    let stream_url = format!("http://{host}:{}/stream/{}.wav", opts.http_port, device.id);

    // Subscribe FIRST: everything published from here on is observed.
    let mut rx = bus.subscribe();
    let mut applied_desired = device.desired_volume();

    if let Err(e) = set_uri(eps, &stream_url, &opts.stream_title).await {
        return SessionEnd::Error(format!("{e:#}"));
    }
    if let Err(e) = play(eps).await {
        return SessionEnd::Error(format!("{e:#}"));
    }
    let mut loaded_at = tokio::time::Instant::now();
    registry.set_state(&device.id, DeviceState::Connected);
    tracing::info!(device = %device.id, url = %stream_url, "dlna session up");

    // Config-volume devices assert their volume on connect; discovered
    // devices are met where they are (GetVolume polling mirrors them).
    if device.authoritative_volume {
        match set_volume(eps, applied_desired).await {
            Ok(()) => registry.observe_volume(&device.id, applied_desired),
            Err(e) => tracing::warn!(device = %device.id, "initial volume failed: {e:#}"),
        }
    }

    // Assert the mute line either way: a previous run may have left the
    // renderer muted (SetMute is persistent device state).
    let mut muted = opts.now_playing.lock().state == PlaybackState::Paused;
    let _ = set_mute(eps, muted).await;

    let mut playing_yet = false;
    let mut was_paused_externally = false;
    let mut next_poll = tokio::time::Instant::now() + TRANSPORT_POLL;
    let mut poll_tick = 0u32;

    let apply_volume = |desired: f32| async move {
        match set_volume(eps, desired).await {
            Ok(()) => {
                tracing::info!(device = %device.id, volume = desired, "dlna volume set");
                true
            }
            Err(e) => {
                tracing::warn!(device = %device.id, "dlna volume failed: {e:#}");
                false
            }
        }
    };

    loop {
        tokio::select! {
            _ = shutdown.cancelled() => return SessionEnd::Quit,
            // Absolute deadline: bus events must not reset the poll timer.
            _ = tokio::time::sleep_until(next_poll) => {
                next_poll = tokio::time::Instant::now() + TRANSPORT_POLL;
                // Reconciliation point (any event may have been lost).
                if !device.enabled() {
                    return SessionEnd::Quit;
                }
                let desired = device.desired_volume();
                if (desired - applied_desired).abs() > f32::EPSILON
                    && apply_volume(desired).await
                {
                    applied_desired = desired;
                    registry.observe_volume(&device.id, desired);
                }
                // Re-LOAD before the response-size cap ends the stream.
                if loaded_at.elapsed() > RELOAD_BEFORE_CAP {
                    tracing::info!(device = %device.id, "re-LOADing before stream size cap");
                    if let Err(e) = set_uri(eps, &stream_url, &opts.stream_title).await {
                        return SessionEnd::Error(format!("cap re-LOAD: {e:#}"));
                    }
                    if let Err(e) = play(eps).await {
                        return SessionEnd::Error(format!("cap re-LOAD play: {e:#}"));
                    }
                    loaded_at = tokio::time::Instant::now();
                }

                match transport_state(eps).await {
                    Ok(state) => match state.as_str() {
                        "PLAYING" => {
                            playing_yet = true;
                            if was_paused_externally {
                                was_paused_externally = false;
                                tracing::info!(device = %device.id, "renderer resumed");
                            }
                            // Mirror the renderer's real volume (knob turns
                            // on the receiver show up in our UIs); adopt as
                            // intent on non-authoritative devices so nothing
                            // ever yanks it back.
                            if let Ok(v) = get_volume(eps).await {
                                registry.observe_volume(&device.id, v);
                                if !device.authoritative_volume
                                    && (v - applied_desired).abs() > 0.02
                                    && registry.adopt_volume(&device.id, applied_desired, v)
                                {
                                    applied_desired = v;
                                }
                            }
                            // Measure true audible lag every ~10 s: the
                            // renderer's RelTime maps into our wav timeline
                            // via the stream epoch.
                            poll_tick += 1;
                            if poll_tick.is_multiple_of(5) {
                                if let (Ok(Some(pos)), Some(epoch)) =
                                    (position_secs(eps).await, device.stream_epoch())
                                {
                                    let audible = epoch
                                        + (pos * crate::ring::SAMPLE_RATE as f64) as i64;
                                    let lag_ms = (opts.ring.write_frame() as i64 - audible)
                                        * 1000
                                        / crate::ring::SAMPLE_RATE as i64;
                                    if (0..120_000).contains(&lag_ms) {
                                        registry.set_measured_latency(&device.id, lag_ms);
                                        tracing::debug!(device = %device.id, lag_ms, "measured audible latency");
                                    }
                                }
                            }
                        }
                        "TRANSITIONING" => {}
                        // Renderer-side pause (MusicCast app, remote) is
                        // benign and recoverable — track it, don't fight it.
                        "PAUSED_PLAYBACK" => {
                            if !was_paused_externally {
                                was_paused_externally = true;
                                tracing::info!(device = %device.id, "renderer paused externally; waiting");
                            }
                        }
                        // STOPPED before ever playing = LOAD failed subtly;
                        // STOPPED after playing = user/another controller.
                        other => {
                            return if playing_yet {
                                SessionEnd::Hijacked
                            } else {
                                SessionEnd::Error(format!("renderer went {other} before playing"))
                            };
                        }
                    },
                    Err(e) => return SessionEnd::Error(format!("{e:#}")),
                }
            }
            ev = rx.recv() => match ev {
                Ok(ApiEvent::DeviceChanged { device: d }) if d.id == device.id => {
                    if !d.enabled {
                        return SessionEnd::Quit;
                    }
                    let desired = device.desired_volume();
                    if (desired - applied_desired).abs() > f32::EPSILON {
                        // DLNA volume applies synchronously — no ramp needed.
                        if apply_volume(desired).await {
                            applied_desired = desired;
                            registry.observe_volume(&device.id, desired);
                        }
                    }
                }
                Ok(ApiEvent::NowPlayingChanged { now_playing }) => {
                    let want_mute = now_playing.state == PlaybackState::Paused;
                    if want_mute != muted {
                        muted = want_mute;
                        match set_mute(eps, want_mute).await {
                            Ok(()) => tracing::info!(
                                device = %device.id,
                                "{}",
                                if want_mute { "paused: muted" } else { "resumed: unmuted" }
                            ),
                            Err(e) => tracing::warn!(device = %device.id, "dlna mute failed: {e:#}"),
                        }
                    }
                }
                Ok(_) => {}
                Err(RecvError::Lagged(_)) => {
                    // Events lost: reconcile now instead of waiting.
                    let desired_mute = opts.now_playing.lock().state == PlaybackState::Paused;
                    if desired_mute != muted {
                        muted = desired_mute;
                        let _ = set_mute(eps, desired_mute).await;
                    }
                    next_poll = tokio::time::Instant::now();
                }
                Err(RecvError::Closed) => return SessionEnd::Quit,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const YAMAHA_DESC: &str = r#"<?xml version="1.0"?>
<root xmlns="urn:schemas-upnp-org:device-1-0">
  <specVersion><major>1</major><minor>0</minor></specVersion>
  <URLBase>http://192.168.1.5:80/</URLBase>
  <device>
    <deviceType>urn:schemas-upnp-org:device:MediaRenderer:1</deviceType>
    <friendlyName>RX-V6A BD3B32</friendlyName>
    <serviceList>
      <service>
        <serviceType>urn:schemas-upnp-org:service:AVTransport:1</serviceType>
        <serviceId>urn:upnp-org:serviceId:AVTransport</serviceId>
        <controlURL>/AVTransport/ctrl</controlURL>
        <SCPDURL>/AVTransport/desc.xml</SCPDURL>
      </service>
      <service>
        <serviceType>urn:schemas-upnp-org:service:RenderingControl:1</serviceType>
        <serviceId>urn:upnp-org:serviceId:RenderingControl</serviceId>
        <controlURL>RenderingControl/ctrl</controlURL>
        <SCPDURL>/RenderingControl/desc.xml</SCPDURL>
      </service>
    </serviceList>
  </device>
</root>"#;

    #[test]
    fn parses_yamaha_description_ignoring_urlbase() {
        // LOCATION port 49154 must win over the bogus URLBase port 80.
        let eps = parse_description(YAMAHA_DESC, "http://192.168.1.5:49154").unwrap();
        assert_eq!(eps.friendly_name, "RX-V6A BD3B32");
        assert_eq!(eps.av_control, "http://192.168.1.5:49154/AVTransport/ctrl");
        assert_eq!(
            eps.av_service_type,
            "urn:schemas-upnp-org:service:AVTransport:1"
        );
        // Missing leading slash tolerated:
        assert_eq!(
            eps.rc_control,
            "http://192.168.1.5:49154/RenderingControl/ctrl"
        );
        assert_eq!(eps.vol_max, 100);
    }

    #[test]
    fn embedded_devices_do_not_cross_wire_services() {
        // A combo device: root MediaRenderer embedding a MediaServer whose
        // AVTransport must NOT override the renderer's own.
        let combo = r#"<?xml version="1.0"?>
<root xmlns="urn:schemas-upnp-org:device-1-0">
  <device>
    <deviceType>urn:schemas-upnp-org:device:MediaRenderer:1</deviceType>
    <friendlyName>Main Zone</friendlyName>
    <serviceList>
      <service>
        <serviceType>urn:schemas-upnp-org:service:AVTransport:1</serviceType>
        <controlURL>/main/av</controlURL>
      </service>
      <service>
        <serviceType>urn:schemas-upnp-org:service:RenderingControl:1</serviceType>
        <controlURL>/main/rc</controlURL>
      </service>
    </serviceList>
    <deviceList>
      <device>
        <deviceType>urn:schemas-upnp-org:device:MediaServer:1</deviceType>
        <friendlyName>Embedded Server</friendlyName>
        <serviceList>
          <service>
            <serviceType>urn:schemas-upnp-org:service:AVTransport:1</serviceType>
            <controlURL>/server/av</controlURL>
          </service>
        </serviceList>
      </device>
    </deviceList>
  </device>
</root>"#;
        let eps = parse_description(combo, "http://h:1").unwrap();
        assert_eq!(eps.friendly_name, "Main Zone");
        assert_eq!(eps.av_control, "http://h:1/main/av");
        assert_eq!(eps.rc_control, "http://h:1/main/rc");
    }

    #[test]
    fn nested_renderer_inside_tv_is_found() {
        let tv = r#"<?xml version="1.0"?>
<root xmlns="urn:schemas-upnp-org:device-1-0">
  <device>
    <deviceType>urn:schemas-upnp-org:device:Basic:1</deviceType>
    <friendlyName>TV Root</friendlyName>
    <deviceList>
      <device>
        <deviceType>urn:schemas-upnp-org:device:MediaRenderer:1</deviceType>
        <friendlyName>TV Renderer</friendlyName>
        <serviceList>
          <service>
            <serviceType>urn:schemas-upnp-org:service:AVTransport:2</serviceType>
            <controlURL>/tv/av</controlURL>
          </service>
          <service>
            <serviceType>urn:schemas-upnp-org:service:RenderingControl:2</serviceType>
            <controlURL>/tv/rc</controlURL>
          </service>
        </serviceList>
      </device>
    </deviceList>
  </device>
</root>"#;
        let eps = parse_description(tv, "http://h:1").unwrap();
        assert_eq!(eps.friendly_name, "TV Renderer");
        assert_eq!(eps.av_control, "http://h:1/tv/av");
        // Version :2 accepted, URN echoed verbatim for SOAPACTION.
        assert_eq!(
            eps.av_service_type,
            "urn:schemas-upnp-org:service:AVTransport:2"
        );
    }

    #[test]
    fn parses_scpd_volume_range() {
        let scpd = r#"<?xml version="1.0"?>
<scpd xmlns="urn:schemas-upnp-org:service-1-0">
  <serviceStateTable>
    <stateVariable sendEvents="no">
      <name>Volume</name><dataType>ui2</dataType>
      <allowedValueRange><minimum>0</minimum><maximum>161</maximum><step>1</step></allowedValueRange>
    </stateVariable>
  </serviceStateTable>
</scpd>"#;
        assert_eq!(parse_volume_max(scpd), Some(161));
        assert_eq!(parse_volume_max("<scpd/>"), None);
    }

    #[test]
    fn ssdp_header_parse_is_case_insensitive() {
        let dgram = "HTTP/1.1 200 OK\r\nCache-Control: max-age=1800\r\nLocation: http://192.168.1.5:49154/MediaRenderer/desc.xml\r\nSt: urn:schemas-upnp-org:device:MediaRenderer:1\r\n\r\n";
        assert_eq!(
            header_value(dgram, "location").as_deref(),
            Some("http://192.168.1.5:49154/MediaRenderer/desc.xml")
        );
        assert_eq!(header_value(dgram, "st").as_deref(), Some(MEDIA_RENDERER));
        assert_eq!(header_value(dgram, "usn"), None);
    }

    #[test]
    fn didl_is_escaped_and_soap_fields_extract() {
        let didl = didl_metadata("Song & Dance", "http://h:1/stream/x.wav");
        assert!(didl.contains("Song &amp; Dance"));

        let response = r#"<?xml version="1.0"?>
<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/"><s:Body>
<u:GetTransportInfoResponse xmlns:u="urn:schemas-upnp-org:service:AVTransport:1">
<CurrentTransportState>PLAYING</CurrentTransportState>
<CurrentTransportStatus>OK</CurrentTransportStatus>
</u:GetTransportInfoResponse></s:Body></s:Envelope>"#;
        assert_eq!(
            soap_field(response, "CurrentTransportState").as_deref(),
            Some("PLAYING")
        );
    }

    #[test]
    fn reltime_parses_leniently() {
        // Yamaha's GetPositionInfo can contain unescaped '&' in TrackURI —
        // string extraction must survive malformed XML around RelTime.
        let broken = r#"<u:GetPositionInfoResponse><Track>1</Track>
<TrackURI>http://h/x?a=1&b=2</TrackURI>
<RelTime>0:02:35</RelTime><AbsTime>NOT_IMPLEMENTED</AbsTime></u:GetPositionInfoResponse>"#;
        assert_eq!(extract_reltime_secs(broken), Some(155.0));
        assert_eq!(
            extract_reltime_secs("<RelTime>1:00:01.500</RelTime>"),
            Some(3601.5)
        );
        assert_eq!(
            extract_reltime_secs("<RelTime>NOT_IMPLEMENTED</RelTime>"),
            None
        );
        assert_eq!(extract_reltime_secs("<x/>"), None);
    }

    #[test]
    fn base_url_extraction() {
        assert_eq!(
            base_url("http://192.168.1.5:49154/MediaRenderer/desc.xml").unwrap(),
            "http://192.168.1.5:49154"
        );
        assert!(base_url("https://x/desc.xml").is_err());
    }
}
