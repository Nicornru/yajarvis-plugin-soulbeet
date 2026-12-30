//! Фоновый воркер событий загрузок Soulbeet (WebSocket `/api/downloads/updates`).
//! Держит соединение, переподключается с backoff, по `ready` включает трек в Navidrome.
use crate::api::{ApiError, SoulbeetClient};
use crate::state::{save_json_atomic, Tokens};
use futures_util::{SinkExt, StreamExt};
use jarvis_plugin_sdk::process::HostLink;
use jarvis_plugin_sdk::Value;
use serde_json::json;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

const INITIAL_BACKOFF: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(30);
pub(crate) const PLAYER_ID: &str = "soulbeet-navidrome";
pub(crate) const PEER_HINT: &str = "Установи плеер soulbeet-navidrome";

type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

#[derive(Clone, Debug)]
pub struct Order {
    pub artist: String,
    pub title: String,
    #[allow(dead_code)] // читают инструменты задач 8–9
    pub speaker_user_id: Option<String>,
    pub similar_started: bool,
    /// Последняя стадия AcquireAndPlay (acquiring/importing/indexing) для виджета прогресса.
    pub stage: String,
}

#[derive(Default)]
pub struct OrderRegistry {
    orders: Mutex<HashMap<String, Order>>,
}

#[allow(dead_code)] // insert/len/is_empty нужны инструментам задачи 8 и тестам
impl OrderRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&self, request_id: String, order: Order) {
        self.orders.lock().unwrap().insert(request_id, order);
    }

    pub fn remove(&self, request_id: &str) -> Option<Order> {
        self.orders.lock().unwrap().remove(request_id)
    }

    pub fn get(&self, request_id: &str) -> Option<Order> {
        self.orders.lock().unwrap().get(request_id).cloned()
    }

    pub fn mark_similar_started(&self, request_id: &str) {
        if let Some(order) = self.orders.lock().unwrap().get_mut(request_id) {
            order.similar_started = true;
        }
    }

    pub fn mark_stage(&self, request_id: &str, stage: &str) {
        if let Some(order) = self.orders.lock().unwrap().get_mut(request_id) {
            order.stage = stage.to_string();
        }
    }

    pub fn snapshot(&self) -> Vec<(String, Order)> {
        let mut items: Vec<(String, Order)> = self
            .orders
            .lock()
            .unwrap()
            .iter()
            .map(|(id, order)| (id.clone(), order.clone()))
            .collect();
        items.sort_by(|a, b| a.0.cmp(&b.0));
        items
    }

    pub fn len(&self) -> usize {
        self.orders.lock().unwrap().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Оставляет только заказы, чьи request_id есть в живом Snapshot.
    fn retain_live(&self, live: &HashSet<String>) -> usize {
        let mut orders = self.orders.lock().unwrap();
        let before = orders.len();
        orders.retain(|id, _| live.contains(id));
        before - orders.len()
    }
}

pub type HostFut<'a> = Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>>;

/// Минимальная абстракция обратных вызовов ядра (в проде — `HostLink`, в тестах — фейк).
pub trait Host: Send + Sync + 'static {
    fn call<'a>(&'a self, method: &'a str, params: Value, timeout: Duration) -> HostFut<'a>;

    fn call_plugin<'a>(
        &'a self,
        id: &'a str,
        tool: &'a str,
        arguments: Value,
        timeout_ms: u64,
    ) -> HostFut<'a> {
        let wait = Duration::from_millis(timeout_ms.clamp(1000, 60_000) + 2000);
        let params = serde_json::json!({
            "id": id,
            "tool": tool,
            "arguments": arguments,
            "timeout_ms": timeout_ms,
        });
        self.call("plugins.call", params, wait)
    }
}

impl Host for HostLink {
    fn call<'a>(&'a self, method: &'a str, params: Value, timeout: Duration) -> HostFut<'a> {
        Box::pin(HostLink::call(self, method, params, timeout))
    }

    fn call_plugin<'a>(
        &'a self,
        id: &'a str,
        tool: &'a str,
        arguments: Value,
        timeout_ms: u64,
    ) -> HostFut<'a> {
        Box::pin(HostLink::call_plugin(self, id, tool, arguments, timeout_ms))
    }
}

pub struct WsWorker {
    client: Arc<SoulbeetClient>,
    registry: Arc<OrderRegistry>,
    host: Arc<dyn Host>,
    tokens: Arc<Mutex<Tokens>>,
    tokens_path: PathBuf,
}

enum ConnectError {
    Auth,
    Other(String),
}

impl WsWorker {
    pub fn spawn<H: Host + 'static>(
        client: Arc<SoulbeetClient>,
        registry: Arc<OrderRegistry>,
        host: H,
        tokens: Arc<Mutex<Tokens>>,
        tokens_path: PathBuf,
    ) {
        let worker = WsWorker { client, registry, host: Arc::new(host), tokens, tokens_path };
        tokio::spawn(async move { worker.run().await });
    }

    async fn run(&self) {
        let mut backoff = INITIAL_BACKOFF;
        let mut handled_ready = HashSet::new();
        loop {
            let Some(creds) = self.default_creds() else {
                log!("WS: нет токена Soulbeet — жду входа");
                sleep_backoff(&mut backoff).await;
                continue;
            };
            let token = creds.auth_token;
            let bases = self.client.base_urls();
            if bases.is_empty() {
                log!("WS: не задан адрес Soulbeet");
                sleep_backoff(&mut backoff).await;
                continue;
            }
            let mut auth_rejected = false;
            for base in bases {
                match connect_ws(&ws_url(&base), &token).await {
                    Ok(ws) => {
                        backoff = INITIAL_BACKOFF;
                        log!("WS: подключён к {}", base);
                        self.session(ws, &mut handled_ready, &token).await;
                        log!("WS: соединение закрыто");
                        break;
                    }
                    Err(ConnectError::Auth) => {
                        auth_rejected = true;
                        break;
                    }
                    Err(ConnectError::Other(e)) => {
                        log!("WS: не подключился к {}: {}", base, scrub(&e, &token));
                    }
                }
            }
            if auth_rejected {
                log!("WS: 401 при подключении — пробую продлить токен");
                if self.refresh_default().await {
                    log!("WS: токен продлён");
                } else {
                    log!("WS: продлить токен не удалось — повторю с backoff");
                }
            }
            sleep_backoff(&mut backoff).await;
        }
    }

    fn default_creds(&self) -> Option<crate::state::Creds> {
        self.tokens.lock().unwrap().default.clone()
    }

    async fn refresh_default(&self) -> bool {
        let Some(creds) = self.default_creds() else { return false };
        match self.client.refresh(&creds).await {
            Ok(new_creds) => {
                let mut tokens = self.tokens.lock().unwrap();
                tokens.default = Some(new_creds);
                match save_json_atomic(&self.tokens_path, &*tokens) {
                    Ok(()) => true,
                    Err(e) => {
                        log!("WS: токен продлён, но не сохранён: {e}");
                        true
                    }
                }
            }
            Err(e @ ApiError::Auth { .. }) => {
                log!("WS: Soulbeet отклонил продление токена: {e}");
                false
            }
            Err(e) => {
                log!("WS: ошибка продления токена: {e}");
                false
            }
        }
    }

    async fn session(&self, mut ws: WsStream, handled_ready: &mut HashSet<String>, token: &str) {
        while let Some(msg) = ws.next().await {
            match msg {
                Ok(Message::Text(text)) => self.handle_text(text.as_str(), handled_ready).await,
                Ok(Message::Ping(payload)) => {
                    let _ = ws.send(Message::Pong(payload)).await;
                }
                Ok(Message::Close(_)) => break,
                Ok(_) => {}
                Err(e) => {
                    log!("WS: ошибка чтения: {}", scrub(&e.to_string(), token));
                    break;
                }
            }
        }
    }

    async fn handle_text(&self, text: &str, handled_ready: &mut HashSet<String>) {
        let Ok(v) = serde_json::from_str::<Value>(text) else {
            log!("WS: некорректный JSON-кадр");
            return;
        };
        let Some((variant, payload)) = event_variant(&v) else { return };
        match variant {
            "Snapshot" => self.handle_snapshot(payload),
            "AcquireAndPlay" => self.handle_acquire(payload, handled_ready).await,
            "Progress" => {}
            other => log!("WS: неизвестный кадр {}", clip(other, 40)),
        }
    }

    fn handle_snapshot(&self, payload: &Value) {
        let jobs = if let Some(arr) = payload.as_array() {
            arr
        } else if let Some(arr) = payload.get("jobs").and_then(Value::as_array) {
            arr
        } else {
            log!("WS: Snapshot неожиданной формы: {}", shape_name(payload));
            return;
        };
        let mut live = HashSet::new();
        for job in jobs {
            collect_request_ids(job, &mut live);
        }
        if !jobs.is_empty() && live.is_empty() {
            log!("WS: Snapshot без request_id — заказы не сбрасываю");
            return;
        }
        let removed = self.registry.retain_live(&live);
        log!("WS: Snapshot: живых заказов {}, снято {}", live.len(), removed);
    }

    async fn handle_acquire(&self, payload: &Value, handled_ready: &mut HashSet<String>) {
        let Some(request_id) = str_field(payload, "request_id") else {
            log!("WS: AcquireAndPlay без request_id");
            return;
        };
        let frame_artist = payload.get("artist").and_then(Value::as_str).unwrap_or("").trim().to_string();
        let frame_title = payload.get("title").and_then(Value::as_str).unwrap_or("").trim().to_string();
        let stage = payload.get("stage").cloned().unwrap_or(Value::Null);
        let (stage_name, stage_data) = match &stage {
            Value::String(s) => (s.as_str(), None),
            Value::Object(m) => match m.get("stage").and_then(Value::as_str) {
                Some(s) => (s, Some(&stage)),
                None => match m.iter().next() {
                    Some((k, v)) => (k.as_str(), Some(v)),
                    None => return,
                },
            },
            _ => return,
        };
        match stage_name {
            "ready" => {
                let Some(data) = stage_data else { return };
                let Some(song_id) = str_field(data, "navidrome_song_id") else {
                    log!("WS: ready без navidrome_song_id для {}", request_id);
                    return;
                };
                if !handled_ready.insert(request_id.clone()) {
                    log!("WS: повторный ready для {} — пропускаю", request_id);
                    return;
                }
                let order = self.registry.remove(&request_id);
                let (artist, title) = resolve_track(&order, &frame_artist, &frame_title);
                let similar = order.as_ref().is_some_and(|o| o.similar_started);
                let idle = match self.state().await {
                    Ok(state) => !state.playing && state.track_title.is_none(),
                    Err(e) => {
                        log!("WS: state недоступен: {e}");
                        false
                    }
                };
                if idle || similar {
                    self.play_song(&song_id).await;
                    self.say("Скачалось, включаю").await;
                } else {
                    // Решение: navidrome_song_id не кэшируем — say называет трек, пользователь спросит его в Navidrome.
                    let label = match (artist.is_empty(), title.is_empty()) {
                        (false, false) => format!("{artist} — {title}"),
                        (false, true) => artist,
                        (true, false) => title,
                        (true, true) => "Трек".into(),
                    };
                    self.say(&format!("{label} скачался; скажите „включи“ когда захотите")).await;
                }
            }
            "needs_manual_choice" | "failed" => {
                let order = self.registry.remove(&request_id);
                let (_, title) = resolve_track(&order, &frame_artist, &frame_title);
                let text = if title.is_empty() {
                    "Не смог однозначно найти трек, уточните или закажите иначе".to_string()
                } else {
                    format!("Не смог однозначно найти {title}, уточните или закажите иначе")
                };
                self.say(&text).await;
            }
            "acquiring" | "importing" | "indexing" => self.registry.mark_stage(&request_id, stage_name),
            _ => {}
        }
    }

    async fn state(&self) -> Result<PlayerState, String> {
        let raw = plugin_call(&*self.host, "state", json!({}), 5_000).await?;
        parse_state(&raw)
    }

    async fn play_song(&self, song_id: &str) {
        let args = json!({"ids": [song_id]});
        if let Err(e) = plugin_call(&*self.host, "play_ids", args, 15_000).await {
            log!("WS: не удалось включить трек {}: {}", song_id, e);
        }
    }

    async fn say(&self, text: &str) {
        if let Err(e) = self.host.call("say", json!({"text": text}), Duration::from_secs(5)).await {
            log!("WS: say не сработал: {}", e);
        }
    }
}

pub(crate) async fn plugin_call(host: &dyn Host, tool: &str, args: Value, timeout_ms: u64) -> Result<Value, String> {
    let reply = host.call_plugin(PLAYER_ID, tool, args, timeout_ms).await?;
    let missing = reply.get("code").and_then(Value::as_str) == Some("not_found");
    match unwrap_plugin(reply) {
        Ok(v) => Ok(v),
        Err(_) if missing => Err(PEER_HINT.into()),
        Err(e) => Err(e),
    }
}

/// Установлен ли плеер пары. None — список недоступен (старое ядро/фейк), не блокируем.
pub(crate) async fn peer_installed(host: &dyn Host) -> Option<bool> {
    let list = host.call("plugins.list", Value::Null, Duration::from_secs(3)).await.ok()?;
    let arr = list.as_array()?;
    Some(
        arr.iter()
            .any(|p| p.get("id").and_then(Value::as_str) == Some(PLAYER_ID)),
    )
}

pub(crate) fn unwrap_plugin(v: Value) -> Result<Value, String> {
    match v.get("ok").and_then(Value::as_bool) {
        Some(false) => Err(v
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("инструмент плагина вернул ошибку")
            .to_string()),
        Some(true) => {
            let result = v.get("result").cloned().unwrap_or(Value::Null);
            if let Some(s) = result.as_str() {
                if let Ok(parsed) = serde_json::from_str::<Value>(s) {
                    return Ok(parsed);
                }
            }
            Ok(result)
        }
        None => Ok(v),
    }
}

struct PlayerState {
    playing: bool,
    track_title: Option<String>,
}

fn parse_state(v: &Value) -> Result<PlayerState, String> {
    if !v.is_object() {
        return Err("state вернул не объект".into());
    }
    let track_title = match v.get("track_title") {
        Some(Value::String(s)) if !s.trim().is_empty() => Some(s.clone()),
        _ => None,
    };
    Ok(PlayerState {
        playing: v.get("playing").and_then(Value::as_bool).unwrap_or(false),
        track_title,
    })
}

fn resolve_track(order: &Option<Order>, frame_artist: &str, frame_title: &str) -> (String, String) {
    let order_artist = order.as_ref().map(|o| o.artist.trim()).unwrap_or("");
    let order_title = order.as_ref().map(|o| o.title.trim()).unwrap_or("");
    let artist = if !order_artist.is_empty() { order_artist } else { frame_artist };
    let title = if !order_title.is_empty() { order_title } else { frame_title };
    (artist.to_string(), title.to_string())
}

fn event_variant(v: &Value) -> Option<(&str, &Value)> {
    let obj = v.as_object()?;
    if obj.len() == 1 {
        if let Some((key, value)) = obj.iter().next() {
            if matches!(key.as_str(), "Snapshot" | "Progress" | "AcquireAndPlay") {
                return Some((key.as_str(), value));
            }
        }
    }
    let tag = obj.get("type").or_else(|| obj.get("kind")).and_then(Value::as_str)?;
    if matches!(tag, "Snapshot" | "Progress" | "AcquireAndPlay") {
        return Some((tag, v));
    }
    None
}

fn collect_request_ids(v: &Value, out: &mut HashSet<String>) {
    match v {
        Value::Object(m) => {
            if let Some(id) = m.get("request_id").and_then(Value::as_str) {
                if !id.is_empty() {
                    out.insert(id.to_string());
                }
            }
            for value in m.values() {
                collect_request_ids(value, out);
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_request_ids(item, out);
            }
        }
        _ => {}
    }
}

fn str_field(v: &Value, key: &str) -> Option<String> {
    match v.get(key)? {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn ws_url(base: &str) -> String {
    let base = base.trim_end_matches('/');
    let ws = if let Some(rest) = base.strip_prefix("https://") {
        format!("wss://{rest}")
    } else if let Some(rest) = base.strip_prefix("http://") {
        format!("ws://{rest}")
    } else if base.starts_with("ws://") || base.starts_with("wss://") {
        base.to_string()
    } else {
        format!("ws://{base}")
    };
    format!("{ws}/api/downloads/updates?snapshot=true")
}

async fn connect_ws(url: &str, token: &str) -> Result<WsStream, ConnectError> {
    let mut req = url
        .into_client_request()
        .map_err(|e| ConnectError::Other(format!("адрес WS: {e}")))?;
    let bearer = HeaderValue::from_str(&format!("Bearer {token}"))
        .map_err(|_| ConnectError::Other("некорректный токен в заголовке".into()))?;
    req.headers_mut().insert("Authorization", bearer);
    match connect_async(req).await {
        Ok((ws, _)) => Ok(ws),
        Err(WsError::Http(resp)) if resp.status().as_u16() == 401 => Err(ConnectError::Auth),
        Err(e) => Err(ConnectError::Other(e.to_string())),
    }
}

pub(crate) fn scrub(text: &str, token: &str) -> String {
    let mut out = text.to_string();
    if !token.is_empty() {
        out = out.replace(token, "[redacted]");
    }
    clip(&out, 300)
}

fn clip(s: &str, n: usize) -> String {
    s.chars().take(n).collect()
}

fn shape_name(v: &Value) -> String {
    match v {
        Value::Null => "null".into(),
        Value::Bool(_) => "bool".into(),
        Value::Number(_) => "number".into(),
        Value::String(s) => format!("string({})", s.chars().count()),
        Value::Array(a) => format!("array({})", a.len()),
        Value::Object(m) => format!("object({})", m.len()),
    }
}

async fn sleep_backoff(backoff: &mut Duration) {
    tokio::time::sleep(*backoff).await;
    *backoff = (*backoff * 2).min(MAX_BACKOFF);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::Creds;
    use serde_json::{json, Value};
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicU64, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};
    use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::{accept_async, accept_hdr_async, WebSocketStream};
    use futures_util::{SinkExt, StreamExt};

    type ServerWs = WebSocketStream<TcpStream>;

    #[derive(Clone, Debug)]
    struct RecordedCall {
        method: String,
        params: Value,
    }

    impl RecordedCall {
        fn tool(&self) -> Option<&str> {
            if self.method == "plugins.call" {
                self.params.get("tool").and_then(Value::as_str)
            } else {
                None
            }
        }

        fn say(&self) -> Option<&str> {
            if self.method == "say" {
                self.params.get("text").and_then(Value::as_str)
            } else {
                None
            }
        }
    }

    #[derive(Clone)]
    struct FakeHost {
        tx: UnboundedSender<RecordedCall>,
        state: Arc<Mutex<Value>>,
    }

    impl FakeHost {
        fn new(state: Value) -> (Self, UnboundedReceiver<RecordedCall>) {
            let (tx, rx) = mpsc::unbounded_channel();
            (Self { tx, state: Arc::new(Mutex::new(state)) }, rx)
        }
    }

    impl Host for FakeHost {
        fn call<'a>(&'a self, method: &'a str, params: Value, _timeout: Duration) -> HostFut<'a> {
            let _ = self.tx.send(RecordedCall { method: method.to_string(), params });
            Box::pin(async { Ok(Value::Null) })
        }

        fn call_plugin<'a>(
            &'a self,
            id: &'a str,
            tool: &'a str,
            arguments: Value,
            timeout_ms: u64,
        ) -> HostFut<'a> {
            let params = json!({
                "id": id,
                "tool": tool,
                "arguments": arguments,
                "timeout_ms": timeout_ms,
            });
            let _ = self.tx.send(RecordedCall { method: "plugins.call".into(), params });
            let result = if tool == "state" {
                let state = self.state.lock().unwrap().clone();
                json!({"ok": true, "result": state})
            } else {
                json!({"ok": true, "result": Value::Null})
            };
            Box::pin(async move { Ok(result) })
        }
    }

    fn idle_state() -> Value {
        json!({"playing": false, "paused": false, "queue_len": 0})
    }

    fn busy_state() -> Value {
        json!({"playing": true, "paused": false, "track_title": "Другое", "queue_len": 2})
    }

    fn order(artist: &str, title: &str, similar_started: bool) -> Order {
        Order {
            artist: artist.into(),
            title: title.into(),
            speaker_user_id: None,
            similar_started,
            stage: "acquiring".into(),
        }
    }

    fn tokens_with(token: &str) -> Tokens {
        let mut tokens = Tokens::default();
        tokens.default = Some(Creds {
            auth_token: token.into(),
            renewal_secret: None,
            username: "owner".into(),
            user_id: "u-1".into(),
            exp_at: 0,
            password: None,
        });
        tokens
    }

    fn temp_tokens_path() -> PathBuf {
        static N: AtomicU64 = AtomicU64::new(0);
        std::env::temp_dir().join(format!(
            "soulbeet-ws-test-{}-{}.json",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ))
    }

    async fn test_listener() -> (TcpListener, String) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr: SocketAddr = listener.local_addr().unwrap();
        (listener, format!("http://{addr}"))
    }

    async fn send_frame(ws: &mut ServerWs, frame: Value) {
        ws.send(Message::text(frame.to_string())).await.unwrap();
    }

    fn ready_event(request_id: &str, artist: &str, title: &str, song_id: &str) -> Value {
        json!({"AcquireAndPlay": {
            "request_id": request_id,
            "artist": artist,
            "title": title,
            "stage": {"ready": {"navidrome_song_id": song_id, "codec": "flac"}}
        }})
    }

    #[tokio::test]
    async fn server_stage_object_shape_plays_ready_song() {
        let (listener, url) = test_listener().await;
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            let frame = json!({"AcquireAndPlay": {
                "request_id": "req-real",
                "artist": "Кино",
                "title": "Группа крови",
                "recording_mbid": null,
                "stage": {"stage": "ready", "navidrome_song_id": "song-real", "codec": "flac"}
            }});
            send_frame(&mut ws, frame).await;
            let _ = ws.next().await;
        });

        let (host, mut rx) = FakeHost::new(idle_state());
        let registry = Arc::new(OrderRegistry::new());
        registry.insert("req-real".into(), order("Кино", "Группа крови", false));
        let tokens = Arc::new(Mutex::new(tokens_with("tok-1")));
        spawn_worker(&url, registry.clone(), host, tokens);

        let calls = collect_until(&mut rx, |c| c.say() == Some("Скачалось, включаю")).await;
        let play = calls
            .iter()
            .find(|c| c.tool() == Some("play_ids"))
            .expect("play_ids");
        assert_eq!(play.params["arguments"]["ids"], json!(["song-real"]));
        assert!(registry.is_empty());
    }

    fn failed_event(request_id: &str, artist: &str, title: &str) -> Value {
        json!({"AcquireAndPlay": {
            "request_id": request_id,
            "artist": artist,
            "title": title,
            "stage": {"failed": {"failure": "not found"}}
        }})
    }

    fn snapshot_event(request_ids: &[&str]) -> Value {
        let jobs: Vec<Value> = request_ids
            .iter()
            .map(|id| json!({"request_id": id, "progress": 50}))
            .collect();
        json!({"Snapshot": jobs})
    }

    fn spawn_worker(
        url: &str,
        registry: Arc<OrderRegistry>,
        host: FakeHost,
        tokens: Arc<Mutex<Tokens>>,
    ) {
        let client = Arc::new(SoulbeetClient::new(url, ""));
        WsWorker::spawn(client, registry, host, tokens, temp_tokens_path());
    }

    async fn collect_until(
        rx: &mut UnboundedReceiver<RecordedCall>,
        pred: impl Fn(&RecordedCall) -> bool,
    ) -> Vec<RecordedCall> {
        tokio::time::timeout(Duration::from_secs(8), async {
            let mut calls = Vec::new();
            loop {
                let call = rx.recv().await.expect("канал вызовов закрыт");
                let done = pred(&call);
                calls.push(call);
                if done {
                    return calls;
                }
            }
        })
        .await
        .expect("ожидаемый вызов не пришёл")
    }

    #[tokio::test]
    async fn ready_when_idle_plays_song_and_says_so() {
        let (listener, url) = test_listener().await;
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            send_frame(&mut ws, ready_event("req-1", "Кино", "Группа крови", "song-1")).await;
            let _ = ws.next().await;
        });

        let (host, mut rx) = FakeHost::new(idle_state());
        let registry = Arc::new(OrderRegistry::new());
        registry.insert("req-1".into(), order("Кино", "Группа крови", false));
        let tokens = Arc::new(Mutex::new(tokens_with("tok-1")));
        spawn_worker(&url, registry.clone(), host, tokens);

        let calls = collect_until(&mut rx, |c| c.say() == Some("Скачалось, включаю")).await;
        let play = calls
            .iter()
            .find(|c| c.tool() == Some("play_ids"))
            .expect("play_ids");
        assert_eq!(play.params["id"], "soulbeet-navidrome");
        assert_eq!(play.params["arguments"]["ids"], json!(["song-1"]));
        assert!(calls.iter().any(|c| c.tool() == Some("state")));
        assert!(registry.is_empty());
    }

    #[tokio::test]
    async fn failed_says_error_and_removes_order() {
        let (listener, url) = test_listener().await;
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            send_frame(&mut ws, failed_event("req-f", "Кино", "Группа крови")).await;
            let _ = ws.next().await;
        });

        let (host, mut rx) = FakeHost::new(idle_state());
        let registry = Arc::new(OrderRegistry::new());
        registry.insert("req-f".into(), order("Кино", "Группа крови", false));
        let tokens = Arc::new(Mutex::new(tokens_with("tok-1")));
        spawn_worker(&url, registry.clone(), host, tokens);

        collect_until(&mut rx, |c| {
            c.say() == Some("Не смог однозначно найти Группа крови, уточните или закажите иначе")
        })
        .await;
        assert!(registry.is_empty());
    }

    #[tokio::test]
    async fn reconnect_processes_snapshot_and_ready() {
        let (listener, url) = test_listener().await;
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let ws = accept_async(stream).await.unwrap();
            drop(ws);

            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            send_frame(&mut ws, snapshot_event(&["req-r"])).await;
            send_frame(&mut ws, ready_event("req-r", "Кино", "Группа крови", "song-r")).await;
            let _ = ws.next().await;
        });

        let (host, mut rx) = FakeHost::new(idle_state());
        let registry = Arc::new(OrderRegistry::new());
        registry.insert("req-r".into(), order("Кино", "Группа крови", false));
        registry.insert("req-stale".into(), order("Старый", "Заказ", false));
        let tokens = Arc::new(Mutex::new(tokens_with("tok-1")));
        spawn_worker(&url, registry.clone(), host, tokens);

        let calls = collect_until(&mut rx, |c| c.say() == Some("Скачалось, включаю")).await;
        let play = calls
            .iter()
            .find(|c| c.tool() == Some("play_ids"))
            .expect("play_ids");
        assert_eq!(play.params["arguments"]["ids"], json!(["song-r"]));
        assert!(registry.is_empty(), "снимок должен оставить только живые заказы");
    }

    #[tokio::test]
    async fn duplicate_ready_plays_only_once() {
        let (listener, url) = test_listener().await;
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            send_frame(&mut ws, ready_event("req-dup", "Кино", "Группа крови", "song-d")).await;
            send_frame(&mut ws, ready_event("req-dup", "Кино", "Группа крови", "song-d")).await;
            send_frame(&mut ws, failed_event("req-sentinel", "А", "Маркер")).await;
            let _ = ws.next().await;
        });

        let (host, mut rx) = FakeHost::new(idle_state());
        let registry = Arc::new(OrderRegistry::new());
        registry.insert("req-dup".into(), order("Кино", "Группа крови", false));
        let tokens = Arc::new(Mutex::new(tokens_with("tok-1")));
        spawn_worker(&url, registry.clone(), host, tokens);

        let calls = collect_until(&mut rx, |c| {
            c.say() == Some("Не смог однозначно найти Маркер, уточните или закажите иначе")
        })
        .await;
        let plays = calls.iter().filter(|c| c.tool() == Some("play_ids")).count();
        let ready_says = calls.iter().filter(|c| c.say() == Some("Скачалось, включаю")).count();
        assert_eq!(plays, 1);
        assert_eq!(ready_says, 1);
    }

    #[tokio::test]
    async fn ready_when_busy_only_notifies() {
        let (listener, url) = test_listener().await;
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            send_frame(&mut ws, ready_event("req-b", "Кино", "Группа крови", "song-b")).await;
            let _ = ws.next().await;
        });

        let (host, mut rx) = FakeHost::new(busy_state());
        let registry = Arc::new(OrderRegistry::new());
        registry.insert("req-b".into(), order("Кино", "Группа крови", false));
        let tokens = Arc::new(Mutex::new(tokens_with("tok-1")));
        spawn_worker(&url, registry.clone(), host, tokens);

        let calls = collect_until(&mut rx, |c| {
            c.say() == Some("Кино — Группа крови скачался; скажите „включи“ когда захотите")
        })
        .await;
        assert!(!calls.iter().any(|c| c.tool() == Some("play_ids")));
        assert!(registry.is_empty());
    }

    #[tokio::test]
    async fn ready_replaces_similar_without_asking() {
        let (listener, url) = test_listener().await;
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            send_frame(&mut ws, ready_event("req-s", "Кино", "Группа крови", "song-s")).await;
            let _ = ws.next().await;
        });

        let (host, mut rx) = FakeHost::new(busy_state());
        let registry = Arc::new(OrderRegistry::new());
        registry.insert("req-s".into(), order("Кино", "Группа крови", true));
        let tokens = Arc::new(Mutex::new(tokens_with("tok-1")));
        spawn_worker(&url, registry.clone(), host, tokens);

        let calls = collect_until(&mut rx, |c| c.say() == Some("Скачалось, включаю")).await;
        let play = calls
            .iter()
            .find(|c| c.tool() == Some("play_ids"))
            .expect("play_ids");
        assert_eq!(play.params["arguments"]["ids"], json!(["song-s"]));
        assert!(registry.is_empty());
    }

    async fn accept_capturing_auth(stream: TcpStream, slot: Arc<Mutex<String>>) -> ServerWs {
        accept_hdr_async(
            stream,
            move |req: &Request, resp: Response| -> Result<Response, ErrorResponse> {
                let auth = req
                    .headers()
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_string();
                *slot.lock().unwrap() = auth;
                Ok(resp)
            },
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn reconnect_reads_fresh_token_from_shared_state() {
        let (listener, url) = test_listener().await;
        let (auth_tx, mut auth_rx) = mpsc::unbounded_channel::<String>();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let slot = Arc::new(Mutex::new(String::new()));
            let ws1 = accept_capturing_auth(stream, slot.clone()).await;
            drop(ws1);
            let _ = auth_tx.send(slot.lock().unwrap().clone());

            let (stream, _) = listener.accept().await.unwrap();
            let slot = Arc::new(Mutex::new(String::new()));
            let ws2 = accept_capturing_auth(stream, slot.clone()).await;
            let _ = auth_tx.send(slot.lock().unwrap().clone());
            let mut ws2 = ws2;
            let _ = ws2.next().await;
        });

        let (host, _rx) = FakeHost::new(idle_state());
        let registry = Arc::new(OrderRegistry::new());
        let tokens = Arc::new(Mutex::new(tokens_with("tok-old")));
        spawn_worker(&url, registry, host, tokens.clone());

        let first = tokio::time::timeout(Duration::from_secs(5), auth_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first, "Bearer tok-old");

        tokens.lock().unwrap().default.as_mut().unwrap().auth_token = "tok-new".into();
        let second = tokio::time::timeout(Duration::from_secs(5), auth_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(second, "Bearer tok-new");
    }

    #[tokio::test]
    async fn ws_401_refreshes_token_via_http_and_reconnects_with_new_token() {
        let (listener, url) = test_listener().await;
        let (auth_tx, mut auth_rx) = mpsc::unbounded_channel::<String>();
        tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            for _ in 0..5 {
                let Ok((mut stream, _)) = listener.accept().await else { break };
                // peek не съедает handshake: его нужно отдать accept_hdr_async как есть.
                let mut head = String::new();
                for _ in 0..20 {
                    let n = stream.peek(&mut buf).await.unwrap_or(0);
                    head = String::from_utf8_lossy(&buf[..n]).to_string();
                    if head.contains("\r\n\r\n") || n == 0 {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                let lower = head.to_ascii_lowercase();
                let first = head.lines().next().unwrap_or("");
                if first.starts_with("POST /api/auth/refresh") {
                    let _ = stream.read(&mut buf).await;
                    let body = "{}";
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nSet-Cookie: auth_token=tok-new; HttpOnly; Path=/\r\nX-Soulbeet-Renewal: sec-new\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                    let _ = stream.shutdown().await;
                } else if first.starts_with("GET /api/downloads/updates")
                    && lower.contains("authorization: bearer tok-old")
                {
                    let resp = "HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                    let _ = stream.write_all(resp.as_bytes()).await;
                    let _ = stream.shutdown().await;
                } else if first.starts_with("GET /api/downloads/updates") {
                    let slot = Arc::new(Mutex::new(String::new()));
                    let mut ws = accept_capturing_auth(stream, slot.clone()).await;
                    let _ = auth_tx.send(slot.lock().unwrap().clone());
                    let _ = ws.next().await;
                } else {
                    let _ = stream.shutdown().await;
                }
            }
        });

        let (host, _rx) = FakeHost::new(idle_state());
        let registry = Arc::new(OrderRegistry::new());
        let tokens = Arc::new(Mutex::new(tokens_with("tok-old")));
        let tokens_path = temp_tokens_path();
        let client = Arc::new(SoulbeetClient::new(&url, ""));
        WsWorker::spawn(client, registry, host, tokens.clone(), tokens_path.clone());

        let auth = tokio::time::timeout(Duration::from_secs(8), auth_rx.recv())
            .await
            .expect("переподключение после 401 не произошло")
            .unwrap();
        assert_eq!(auth, "Bearer tok-new", "после 401 воркер должен продлить токен и переподключиться");

        {
            let stored = tokens.lock().unwrap();
            let creds = stored.default.as_ref().unwrap();
            assert_eq!(creds.auth_token, "tok-new");
            assert_eq!(creds.renewal_secret.as_deref(), Some("sec-new"));
        }
        let saved: Tokens = crate::state::load_json(&tokens_path).expect("tokens.json сохранён");
        assert_eq!(saved.default.unwrap().auth_token, "tok-new");
    }

    #[test]
    fn ws_url_maps_https_to_wss_and_http_to_ws() {
        assert_eq!(
            ws_url("https://music.example.com/"),
            "wss://music.example.com/api/downloads/updates?snapshot=true"
        );
        assert_eq!(
            ws_url("http://127.0.0.1:3000"),
            "ws://127.0.0.1:3000/api/downloads/updates?snapshot=true"
        );
    }
}
