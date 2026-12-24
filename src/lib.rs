//! Sonos player via its local UPnP API, port 1400 (src/drivers/sonos.ts).
//! Same behaviour, same messages, including finding the player by room:
//! a remembered address first, else SSDP, retried with backoff when the
//! answers get lost (several players and drivers searching at once).
use anyhow::{anyhow, bail};
use async_trait::async_trait;
use hc_driver_sdk::Driver;
use hc_driver_sdk::ctx::Ctx;
use hc_driver_sdk::http;
use hc_driver_sdk::net;
use hc_driver_sdk::protocol::{Json, Status, js_number, js_string};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

const PORT: u16 = 1400;
const RC: &str = "RenderingControl";
const AVT: &str = "AVTransport";

fn envelope(service: &str, action: &str, args: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"utf-8\"?><s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\" \
         s:encodingStyle=\"http://schemas.xmlsoap.org/soap/encoding/\"><s:Body><u:{action} \
         xmlns:u=\"urn:schemas-upnp-org:service:{service}:1\">{args}</u:{action}></s:Body></s:Envelope>"
    )
}

/// `<name>text</name>` (text without tags), first match.
pub fn tag(xml: &str, name: &str) -> Option<String> {
    let open = format!("<{name}>");
    let close = format!("</{name}>");
    let mut from = 0;
    while let Some(rel) = xml[from..].find(&open) {
        let start = from + rel + open.len();
        from = start;
        let rest = &xml[start..];
        let end = rest.find('<')?;
        if rest[end..].starts_with(&close) {
            return Some(rest[..end].to_string());
        }
    }
    None
}

fn escape_xml(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

async fn get(host: &str, path: &str) -> anyhow::Result<String> {
    check(http::request_with(host, PORT, "GET", path, &[], None, Duration::from_secs(5)).await?)
}

fn check(r: http::Response) -> anyhow::Result<String> {
    if r.status == 200 {
        return Ok(r.body);
    }
    match tag(&r.body, "errorCode") {
        Some(code) if !code.is_empty() => bail!("HTTP {} (UPnP error {code})", r.status),
        _ => bail!("HTTP {}", r.status),
    }
}

pub async fn soap(host: &str, service: &str, action: &str, args: &str) -> anyhow::Result<String> {
    let action_header = format!("\"urn:schemas-upnp-org:service:{service}:1#{action}\"");
    let body = envelope(
        service,
        action,
        &format!("<InstanceID>0</InstanceID>{args}"),
    );
    let path = format!("/MediaRenderer/{service}/Control");
    let headers = [
        ("content-type", "text/xml; charset=\"utf-8\""),
        ("soapaction", action_header.as_str()),
    ];
    check(
        http::request_with(
            host,
            PORT,
            "POST",
            &path,
            &headers,
            Some(&body),
            Duration::from_secs(5),
        )
        .await?,
    )
}

/// Is the player at `ip` the one that plays for `room`? (Unreachable: no.)
pub async fn is_room_player(ip: &str, room: &str) -> bool {
    let Ok(desc) = get(ip, "/xml/device_description.xml").await else {
        return false;
    };
    // Skip invisible satellites/subs: they report the room but can't play.
    let named = tag(&desc, "roomName")
        .unwrap_or_default()
        .trim()
        .to_lowercase()
        == room.trim().to_lowercase();
    named && !desc.to_lowercase().contains("<modelname>sonos sub")
}

/// SSDP-discover Sonos players and return the one whose roomName matches.
pub async fn discover_by_room(room: &str) -> Option<String> {
    let found = net::ssdp_search(
        "urn:schemas-upnp-org:device:ZonePlayer:1",
        Duration::from_secs(3),
    )
    .await;
    for (ip, text) in found {
        if text.to_lowercase().contains("sonos") && is_room_player(&ip, room).await {
            return Some(ip);
        }
    }
    None
}

#[derive(Default)]
struct St {
    host: String,
    uuid: String,
    online: bool,
    last_key: String,
    last_source: String,
}

pub struct Sonos {
    me: OnceLock<Weak<Sonos>>,
    ctx: Ctx,
    amp: Option<u32>,
    svc: Option<u32>,
    st: Mutex<St>,
}

fn obj(v: Value) -> Json {
    match v {
        Value::Object(m) => m,
        _ => Json::new(),
    }
}

impl Sonos {
    pub fn new(ctx: Ctx) -> Self {
        let find = |t: &str| {
            ctx.device()
                .proxies
                .iter()
                .find(|p| p.kind == t)
                .map(|p| p.binding_id)
        };
        let (amp, svc) = (find("amplifier"), find("media_service"));
        let host = {
            let h = ctx.prop("Host");
            if h.is_empty() {
                ctx.device().address.clone().unwrap_or_default()
            } else {
                h
            }
        };
        Sonos {
            me: OnceLock::new(),
            ctx,
            amp,
            svc,
            st: Mutex::new(St {
                host,
                ..Default::default()
            }),
        }
    }

    fn host(&self) -> String {
        self.st.lock().unwrap().host.clone()
    }

    fn report(&self, patch: &Json) {
        if let Some(a) = self.amp {
            self.ctx.update_state(a, patch.clone());
        }
        if let Some(s) = self.svc {
            let pick = |k: &str| patch.get(k).cloned().unwrap_or(Value::Null);
            self.ctx.update_state(
                s,
                obj(json!({ "playState": pick("playState"), "source": pick("source") })),
            );
        }
    }

    async fn poll(&self) {
        let host = self.host();
        let r = tokio::try_join!(
            soap(&host, RC, "GetVolume", "<Channel>Master</Channel>"),
            soap(&host, RC, "GetMute", "<Channel>Master</Channel>"),
            soap(&host, AVT, "GetTransportInfo", ""),
            soap(&host, AVT, "GetMediaInfo", ""),
        );
        let (vol, mute, transport, media) = match r {
            Ok(v) => v,
            Err(e) => {
                let was = std::mem::replace(&mut self.st.lock().unwrap().online, false);
                if was {
                    self.ctx.set_status(Status::Offline, Some(format!("{e:#}")));
                }
                return;
            }
        };
        if !std::mem::replace(&mut self.st.lock().unwrap().online, true) {
            self.ctx.set_status(Status::Online, None);
        }
        let uri = tag(&media, "CurrentURI").unwrap_or_default();
        let play_state = tag(&transport, "CurrentTransportState")
            .unwrap_or_else(|| "UNKNOWN".into())
            .to_lowercase();
        let source = if uri.starts_with("x-sonos-htastream:") {
            "tv"
        } else if uri.starts_with("x-rincon-stream:") {
            "line-in"
        } else if uri.starts_with("x-rincon:") {
            "grouped"
        } else if uri.starts_with("x-rincon-queue:") {
            "queue"
        } else if !uri.is_empty() {
            "stream"
        } else {
            "none"
        };
        // The active input as a route on the room binding (7001), so the
        // reconciler can tell "already on the TV input" and skip re-selecting it.
        let routes = match source {
            "tv" => json!({ "7001": 3200 }),
            "queue" => json!({ "7001": 3100 }),
            _ => json!({}),
        };
        let volume = js_number(Some(&Value::from(
            tag(&vol, "CurrentVolume").unwrap_or_else(|| "0".into()),
        )));
        let ps = match play_state.as_str() {
            "playing" => "playing",
            "paused_playback" => "paused",
            _ => "stopped",
        };
        // A live input (TV / line-in) plays whenever audio arrives, whatever
        // the transport says, so being on it counts as "on".
        let power = play_state == "playing" || source == "tv" || source == "line-in";
        // Same key order as the TypeScript patch, so the change check matches.
        let key = format!(
            "{}|{}|{}|{}|{}|{}",
            routes,
            volume,
            tag(&mute, "CurrentMute").as_deref() == Some("1"),
            ps,
            source,
            power
        );
        let patch = obj(json!({
            "routes": routes,
            "volume": volume,
            "mute": tag(&mute, "CurrentMute").as_deref() == Some("1"),
            "playState": ps,
            "source": source,
            "power": power,
        }));
        let changed = {
            let mut st = self.st.lock().unwrap();
            st.last_source = source.to_string();
            let c = st.last_key != key;
            st.last_key = key;
            c
        };
        if changed {
            self.report(&patch);
        }
    }

    /// The room's player: the address it last had, if it's still that room's, else SSDP.
    async fn locate(&self) -> bool {
        let room = self.ctx.prop("Sonos Room");
        let cached = self.ctx.secret("host").filter(|h| !h.is_empty());
        if let Some(c) = &cached {
            if is_room_player(c, &room).await {
                self.st.lock().unwrap().host = c.clone();
                return true;
            }
        }
        self.ctx
            .info(format!("discovering Sonos player for room \"{room}\""));
        let found = discover_by_room(&room).await.unwrap_or_default();
        self.st.lock().unwrap().host = found.clone();
        if !found.is_empty() && Some(&found) != cached.as_ref() {
            self.ctx.set_secret("host", &found);
        }
        !found.is_empty()
    }

    async fn begin(self: Arc<Self>) {
        let host = self.host();
        match get(&host, "/xml/device_description.xml").await {
            Ok(desc) => {
                self.st.lock().unwrap().uuid = tag(&desc, "UDN")
                    .unwrap_or_default()
                    .trim_start_matches("uuid:")
                    .to_string();
                self.ctx.info(format!(
                    "using {} ({}) at {host}",
                    tag(&desc, "roomName").unwrap_or_else(|| "undefined".into()),
                    tag(&desc, "modelName").unwrap_or_else(|| "undefined".into())
                ));
            }
            Err(e) => self.ctx.set_status(Status::Offline, Some(format!("{e:#}"))),
        }
        self.poll().await;
        let every = {
            let v = self.ctx.prop("Poll Interval (ms)");
            let n = if self.ctx.has_prop("Poll Interval (ms)") {
                js_number(Some(&Value::from(v)))
                    .as_f64()
                    .unwrap_or(f64::NAN)
            } else {
                2000.0
            };
            (if n.is_nan() { 2000.0 } else { n }).max(500.0)
        };
        let me = self.clone();
        self.ctx
            .every(Duration::from_millis(every as u64), move || {
                let me = me.clone();
                async move { me.poll().await }
            });
    }

    fn search_again(self: Arc<Self>, tries: u32) {
        let wait = (5000u64 << tries.min(16)).min(60_000);
        let me = self.clone();
        self.ctx.spawn(async move {
            tokio::time::sleep(Duration::from_millis(wait)).await;
            if me.locate().await {
                me.clone().begin().await;
            } else {
                me.clone().search_again(tries + 1);
            }
        });
    }

    fn queue_uri(&self) -> String {
        format!(
            "<CurrentURI>x-rincon-queue:{}#0</CurrentURI><CurrentURIMetaData></CurrentURIMetaData>",
            self.st.lock().unwrap().uuid
        )
    }
}

/// JavaScript's Math.round.
fn round(x: f64) -> f64 {
    (x + 0.5).floor()
}

#[async_trait]
impl Driver for Sonos {
    async fn start(self: Arc<Self>) -> anyhow::Result<()> {
        let _ = self.me.set(Arc::downgrade(&self));
        let room = self.ctx.prop("Sonos Room");
        if self.host().is_empty() && !room.is_empty() && !self.locate().await {
            self.ctx.set_status(
                Status::Error,
                Some("Sonos player not found (set Host or Sonos Room); still looking".into()),
            );
            self.clone().search_again(0);
            return Ok(());
        }
        if self.host().is_empty() {
            self.ctx.set_status(
                Status::Error,
                Some("Sonos player not found (set Host or Sonos Room)".into()),
            );
            return Ok(());
        }
        self.clone().begin().await;
        Ok(())
    }

    async fn command(&self, b: u32, command: &str, p: &Json) -> anyhow::Result<()> {
        if self.amp != Some(b) {
            bail!("command must target the amplifier (room audio) proxy");
        }
        let host = self.host();
        match command {
            "SET_VOLUME_LEVEL" => {
                let level = round(js_number(p.get("LEVEL")).as_f64().unwrap_or(f64::NAN));
                let shown = if level.is_nan() {
                    "NaN".to_string()
                } else {
                    js_string(Some(&hc_driver_sdk::protocol::num(level)))
                };
                soap(
                    &host,
                    RC,
                    "SetVolume",
                    &format!("<Channel>Master</Channel><DesiredVolume>{shown}</DesiredVolume>"),
                )
                .await?;
            }
            "MUTE_ON" | "MUTE_OFF" => {
                let m = if command == "MUTE_ON" { 1 } else { 0 };
                soap(
                    &host,
                    RC,
                    "SetMute",
                    &format!("<Channel>Master</Channel><DesiredMute>{m}</DesiredMute>"),
                )
                .await?;
            }
            "SET_INPUT" => {
                let input = js_number(p.get("INPUT")).as_f64().unwrap_or(f64::NAN);
                if input == 3100.0 {
                    soap(&host, AVT, "SetAVTransportURI", &self.queue_uri()).await?;
                } else if input == 3200.0 {
                    let uuid = self.st.lock().unwrap().uuid.clone();
                    let uri = escape_xml(&format!("x-sonos-htastream:{uuid}:spdif"));
                    soap(&host, AVT, "SetAVTransportURI", &format!("<CurrentURI>{uri}</CurrentURI><CurrentURIMetaData></CurrentURIMetaData>")).await?;
                } else {
                    let shown = if input.is_nan() {
                        "NaN".to_string()
                    } else {
                        js_string(Some(&hc_driver_sdk::protocol::num(input)))
                    };
                    bail!("input {shown} is not supported by this driver yet");
                }
                soap(&host, AVT, "Play", "<Speed>1</Speed>").await?;
            }
            // Sonos has no power state; "on" = ready. Playback starts on SET_INPUT.
            "ON" => {}
            "OFF" => {
                self.poll().await;
                let live = |s: &str| s == "tv" || s == "line-in";
                if live(&self.st.lock().unwrap().last_source.clone()) {
                    // A live input can't be paused (the player refuses), and it keeps
                    // playing whatever arrives. Leave it for the (empty) queue instead.
                    soap(&host, AVT, "SetAVTransportURI", &self.queue_uri()).await?;
                    let _ = soap(&host, AVT, "Stop", "").await;
                    self.poll().await;
                    let now = self.st.lock().unwrap().last_source.clone();
                    if live(&now) {
                        bail!("still playing the {now} input after OFF");
                    }
                } else {
                    let _ = soap(&host, AVT, "Pause", "").await; // already stopped is fine
                }
            }
            other => return Err(anyhow!("unsupported command {other}")),
        }
        self.poll().await;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tags_and_envelopes() {
        assert_eq!(
            tag("<a><CurrentVolume>23</CurrentVolume></a>", "CurrentVolume").as_deref(),
            Some("23")
        );
        assert_eq!(
            tag("<UDN>uuid:RINCON_1</UDN>", "UDN").as_deref(),
            Some("uuid:RINCON_1")
        );
        assert_eq!(tag("<x><b>1</b></x>", "CurrentVolume"), None);
        assert!(envelope(RC, "GetVolume", "<InstanceID>0</InstanceID>").contains("<u:GetVolume xmlns:u=\"urn:schemas-upnp-org:service:RenderingControl:1\"><InstanceID>0</InstanceID></u:GetVolume>"));
        assert_eq!(escape_xml("a&b<c>\""), "a&amp;b&lt;c&gt;&quot;");
    }
}
