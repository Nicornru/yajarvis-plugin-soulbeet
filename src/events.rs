//! События диалога (`dialog.speaker`) → аккаунт текущего говорящего и фоновое продление токенов.
//! Обработчик события только обновляет состояние (без сети): ядро ждёт ответ ≤2с.
use crate::api::{ApiError, SoulbeetClient, SubsonicCreds};
use crate::state::{save_json_atomic, Creds, Tokens};
use crate::ws::{Host, PLAYER_ID};
use crate::{Runtime, Value};
use serde_json::json;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const PUSH_TIMEOUT_MS: u64 = 8_000;

/// Токен продлевается, если до `exp` осталось не больше 7 дней.
const REFRESH_WINDOW_SECS: i64 = 7 * 24 * 60 * 60;
const REFRESH_PERIOD: Duration = Duration::from_secs(24 * 60 * 60);

/// Выбранный токен: `speaker_id: Some` — персональная привязка говорящего, `None` — default.
pub struct Current {
    pub creds: Creds,
    pub speaker_id: Option<String>,
}

impl Current {
    /// Ошибка API текстом. 401 приходит из api как `ApiError::Auth { username }`,
    /// 403 персонального токена — тоже явная «перепривяжите пользователя». Отката на default нет.
    pub fn api_error(&self, e: ApiError) -> String {
        if self.speaker_id.is_some() {
            if let ApiError::Server { code: 403, .. } = &e {
                return format!(
                    "Soulbeet: пользователя {} нужно перепривязать (403)",
                    self.creds.username
                );
            }
        }
        e.to_string()
    }
}

/// Обработка RPC-метода `event`. `dialog.speaker` с уверенным совпадением запоминает
/// voiceprint-id; null / confident:false / dialog.ended сбрасывают на аккаунт владельца.
pub fn handle(rt: &Runtime, params: Value) -> Result<Value, String> {
    let kind = params.get("type").and_then(Value::as_str).unwrap_or("");
    match kind {
        "dialog.speaker" => {
            let new_id = match params.get("speaker") {
                Some(Value::Object(sp)) if sp.get("confident").and_then(Value::as_bool) == Some(true) => {
                    match sp.get("id") {
                        Some(Value::String(s)) if !s.is_empty() => Some(s.clone()),
                        Some(Value::Number(n)) => Some(n.to_string()),
                        _ => None,
                    }
                }
                _ => None,
            };
            let mut cur = rt.speaker.lock().unwrap();
            if *cur != new_id {
                log!("dialog.speaker: говорящий {}", new_id.as_deref().unwrap_or("не опознан"));
                *cur = new_id;
            }
            drop(cur);
            spawn_push_creds(rt);
        }
        "dialog.ended" => {
            *rt.speaker.lock().unwrap() = None;
            spawn_push_creds(rt);
        }
        _ => {}
    }
    Ok(Value::Null)
}

fn subsonic_json(c: &SubsonicCreds) -> Value {
    let api_version = if c.api_version.trim().is_empty() { "1.16.1" } else { c.api_version.as_str() };
    let client_name = if c.client_name.trim().is_empty() { "YaJarvis" } else { c.client_name.as_str() };
    json!({
        "base_url": c.base_url,
        "username": c.username,
        "salt": c.subsonic_salt,
        "token": c.subsonic_token,
        "api_version": api_version,
        "client_name": client_name,
    })
}

/// Пейлоад кредов proto:1: default под аккаунтом станции (или владельцем),
/// speakers — bootstrap каждой привязки (ошибка → null), current — говорящий.
async fn build_creds_payload(
    api: &SoulbeetClient,
    tokens: &Mutex<Tokens>,
    station_account: Option<&str>,
    current: Option<String>,
) -> Result<Value, String> {
    let station = station_account.map(str::trim).filter(|s| !s.is_empty());
    let (default_creds, speakers) = {
        let t = tokens.lock().unwrap();
        let def = station
            .and_then(|id| t.bound.get(id).cloned())
            .or_else(|| t.default.clone());
        let mut sp: Vec<(String, Creds)> = t.bound.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        sp.sort_by(|a, b| a.0.cmp(&b.0));
        (def, sp)
    };
    let default_creds = default_creds.ok_or_else(|| "Soulbeet не привязан: нет токена".to_string())?;
    let default_sub = api.bootstrap(&default_creds).await.map_err(|e| e.to_string())?;
    let mut speakers_map = serde_json::Map::new();
    for (id, creds) in speakers {
        match api.bootstrap(&creds).await {
            Ok(sub) => {
                speakers_map.insert(id, subsonic_json(&sub));
            }
            Err(e) => {
                let short: String = id.chars().take(40).collect();
                log!("push: bootstrap привязки {short} не удался: {e}");
                speakers_map.insert(id, Value::Null);
            }
        }
    }
    Ok(json!({
        "proto": 1,
        "default": subsonic_json(&default_sub),
        "speakers": Value::Object(speakers_map),
        "current": current,
    }))
}

/// Актуальный пейлоад для pull-запроса плеера `soulbeet_creds`.
pub async fn creds_payload(rt: &Runtime) -> Result<Value, String> {
    let current = rt.speaker.lock().unwrap().clone();
    let station = rt.cfg.read().unwrap().station_account.clone();
    build_creds_payload(&rt.api, &rt.tokens, station.as_deref(), current).await
}

async fn push_creds_parts(
    api: &SoulbeetClient,
    host: &dyn Host,
    tokens: &Mutex<Tokens>,
    station_account: Option<&str>,
    current: Option<String>,
) -> Result<(), String> {
    let payload = build_creds_payload(api, tokens, station_account, current).await?;
    let reply = host
        .call_plugin(PLAYER_ID, "creds_update", payload, PUSH_TIMEOUT_MS)
        .await?;
    match reply.get("ok").and_then(Value::as_bool) {
        Some(true) => Ok(()),
        Some(false) => Err(reply
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("плеер отклонил креды")
            .to_string()),
        None => Err("плеер вернул неожиданный ответ".into()),
    }
}

/// Пуш кредов в фоне: init, смена настроек, продление токенов, dialog.speaker.
pub fn spawn_push_creds(rt: &Runtime) {
    let api = rt.api.clone();
    let host = rt.host.clone();
    let tokens = rt.tokens.clone();
    let station = rt.cfg.read().unwrap().station_account.clone();
    let current = rt.speaker.lock().unwrap().clone();
    tokio::spawn(async move {
        if let Err(e) = push_creds_parts(&api, &*host, &tokens, station.as_deref(), current).await {
            log!("пуш кредов в {PLAYER_ID} не удался: {e}");
        }
    });
}

/// Токен текущего говорящего: последний уверенный speaker.id из `Tokens.bound`,
/// иначе default. Незнакомый id / нет привязки / нет говорящего → default.
pub fn current_token(rt: &Runtime) -> Result<Current, String> {
    let speaker = rt.speaker.lock().unwrap().clone();
    let tokens = rt.tokens.lock().unwrap();
    if let Some(creds) = speaker.as_ref().and_then(|id| tokens.bound.get(id)) {
        return Ok(Current { creds: creds.clone(), speaker_id: speaker });
    }
    match &tokens.default {
        Some(creds) => Ok(Current { creds: creds.clone(), speaker_id: None }),
        None => Err("Soulbeet не привязан: нет токена".into()),
    }
}

fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Пора ли продлевать: истекает в пределах 7 дней (или срок неизвестен, exp_at=0).
fn needs_refresh(creds: &Creds, now: i64) -> bool {
    creds.exp_at <= 0 || creds.exp_at - now <= REFRESH_WINDOW_SECS
}

/// Продлевает default и все привязанные токены, истекающие в пределах 7 дней,
/// и сохраняет `tokens.json` атомарно. Возвращает (продлено, ошибок).
pub async fn refresh_due(api: &SoulbeetClient, tokens: &Mutex<Tokens>, path: &Path, now: i64) -> (usize, usize) {
    let snapshot: Vec<(Option<String>, Creds)> = {
        let t = tokens.lock().unwrap();
        let mut items: Vec<(Option<String>, Creds)> = Vec::new();
        if let Some(c) = &t.default {
            items.push((None, c.clone()));
        }
        let mut bound: Vec<_> = t.bound.iter().collect();
        bound.sort_by(|a, b| a.0.cmp(b.0));
        for (id, c) in bound {
            items.push((Some(id.clone()), c.clone()));
        }
        items
    };
    let mut refreshed = 0usize;
    let mut failed = 0usize;
    for (key, creds) in snapshot {
        if !needs_refresh(&creds, now) {
            continue;
        }
        match api.refresh(&creds).await {
            Ok(new_creds) => {
                let mut t = tokens.lock().unwrap();
                let slot = match &key {
                    None => t.default.as_mut(),
                    Some(id) => t.bound.get_mut(id),
                };
                // Если токен уже заменили параллельно (WS/панель) — не перетираем свежий.
                if let Some(current) = slot.filter(|c| c.auth_token == creds.auth_token) {
                    *current = new_creds;
                    refreshed += 1;
                }
            }
            Err(e) => {
                failed += 1;
                match &key {
                    None => log!("refresh: не удалось продлить основной токен: {e}"),
                    Some(id) => {
                        let id: String = id.chars().take(40).collect();
                        log!("refresh: не удалось продлить токен привязки {id}: {e}");
                    }
                }
            }
        }
    }
    if refreshed > 0 {
        let t = tokens.lock().unwrap();
        if let Err(e) = save_json_atomic(path, &*t) {
            log!("refresh: токены продлены, но не сохранены: {e}");
        }
    }
    (refreshed, failed)
}

/// Фоновый воркер: проверка и продление токенов при старте и раз в сутки.
pub fn spawn_refresher(rt: Arc<Runtime>) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(REFRESH_PERIOD);
        loop {
            tick.tick().await;
            let path = rt.dir.join("tokens.json");
            let (ok, failed) = refresh_due(&rt.api, &rt.tokens, &path, now_unix()).await;
            if ok > 0 || failed > 0 {
                log!("refresh токенов: продлено {ok}, ошибок {failed}");
            }
            if ok > 0 {
                spawn_push_creds(&rt);
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::SoulbeetClient;
    use crate::state::load_json;
    use crate::tools;
    use crate::ws::{Host, HostFut};
    use crate::Map;
    use base64::Engine;
    use serde_json::{json, Value};
    use std::collections::HashMap;
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicU64, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::mpsc;

    struct NoopHost;

    impl Host for NoopHost {
        fn call<'a>(&'a self, _method: &'a str, _params: Value, _timeout: Duration) -> HostFut<'a> {
            Box::pin(async { Ok(Value::Null) })
        }
    }

    #[derive(Clone)]
    struct RecordingHost {
        tx: mpsc::UnboundedSender<(String, Value)>,
    }

    impl Host for RecordingHost {
        fn call<'a>(&'a self, method: &'a str, params: Value, _timeout: Duration) -> HostFut<'a> {
            let _ = self.tx.send((method.to_string(), params));
            Box::pin(async { Ok(json!({"ok": true, "result": {"ok": true}})) })
        }
    }

    #[derive(Clone, Debug)]
    struct Recorded {
        path: String,
        headers: HashMap<String, String>,
        body: String,
    }

    struct MockServer {
        url: String,
        log: Arc<Mutex<Vec<Recorded>>>,
    }

    type Responder = dyn Fn(&Recorded) -> (u16, Vec<(String, String)>, String) + Send + Sync + 'static;

    impl MockServer {
        async fn start<F>(responder: F) -> Self
        where
            F: Fn(&Recorded) -> (u16, Vec<(String, String)>, String) + Send + Sync + 'static,
        {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr: SocketAddr = listener.local_addr().unwrap();
            let log = Arc::new(Mutex::new(Vec::new()));
            let responder: Arc<Responder> = Arc::new(responder);
            let log2 = log.clone();
            tokio::spawn(async move {
                loop {
                    let Ok((mut sock, _)) = listener.accept().await else { break };
                    let Some(req) = read_request(&mut sock).await else { continue };
                    log2.lock().unwrap().push(req.clone());
                    let (status, headers, body) = responder(&req);
                    let mut head = format!(
                        "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n",
                        body.len()
                    );
                    for (k, v) in headers {
                        head.push_str(&format!("{k}: {v}\r\n"));
                    }
                    head.push_str("\r\n");
                    let _ = sock.write_all(head.as_bytes()).await;
                    let _ = sock.write_all(body.as_bytes()).await;
                    let _ = sock.shutdown().await;
                }
            });
            Self { url: format!("http://{addr}"), log }
        }

        fn requests(&self) -> Vec<Recorded> {
            self.log.lock().unwrap().clone()
        }
    }

    async fn read_request(sock: &mut tokio::net::TcpStream) -> Option<Recorded> {
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];
        let header_end;
        loop {
            let n = sock.read(&mut tmp).await.ok()?;
            if n == 0 {
                return None;
            }
            buf.extend_from_slice(&tmp[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                header_end = pos + 4;
                break;
            }
        }
        let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
        let mut lines = head.split("\r\n");
        let first = lines.next().unwrap_or("");
        let mut parts = first.split_whitespace();
        let _method = parts.next().unwrap_or("");
        let path = parts.next().unwrap_or("").to_string();
        let mut headers = HashMap::new();
        for line in lines {
            if let Some((k, v)) = line.split_once(':') {
                headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
            }
        }
        let len: usize = headers.get("content-length").and_then(|v| v.parse().ok()).unwrap_or(0);
        while buf.len() < header_end + len {
            let n = sock.read(&mut tmp).await.ok()?;
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&tmp[..n]);
        }
        let body = String::from_utf8_lossy(&buf[header_end..buf.len().min(header_end + len)]).to_string();
        Some(Recorded { path, headers, body })
    }

    fn temp_dir() -> std::path::PathBuf {
        static N: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "soulbeet-events-test-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn creds_full(token: &str, username: &str, exp_at: i64, secret: &str) -> Creds {
        Creds {
            auth_token: token.into(),
            renewal_secret: Some(secret.into()),
            username: username.into(),
            user_id: format!("u-{username}"),
            exp_at,
            password: None,
        }
    }

    fn map(v: Value) -> Map<String, Value> {
        v.as_object().cloned().unwrap_or_default()
    }

    /// Runtime с default-токеном владельца и привязкой vp-alice → персональный токен.
    fn make_rt(url: &str, settings: Value) -> Runtime {
        let rt = Runtime::new(temp_dir(), &map(settings), Arc::new(NoopHost));
        {
            let mut tokens = rt.tokens.lock().unwrap();
            tokens.default = Some(creds_full("tok-default", "owner", 0, "sec-owner"));
            tokens.bound.insert(
                "vp-alice".into(),
                creds_full("tok-alice", "alice", 0, "sec-alice"),
            );
        }
        if !url.is_empty() {
            rt.api.set_urls(url, "");
        }
        rt
    }

    fn tool_call(name: &str, args: Value) -> Value {
        json!({"name": name, "arguments": args})
    }

    fn confident_speaker(id: &str) -> Value {
        json!({
            "type": "dialog.speaker",
            "speaker": {"id": id, "name": "Алиса", "profile_id": "p1", "score": 0.93, "confident": true}
        })
    }

    fn preview_ok() -> (u16, Vec<(String, String)>, String) {
        (
            200,
            vec![],
            r#"{"matching_count":1,"generated_title":"Mix","tracks":[{"song_id":"s1","owned":true}]}"#.into(),
        )
    }

    #[tokio::test]
    async fn speaker_event_uses_bound_token_for_tools() {
        let srv = MockServer::start(|req| match req.path.as_str() {
            "/api/vibe/preview" => preview_ok(),
            _ => (404, vec![], "not found".into()),
        })
        .await;
        let rt = make_rt(&srv.url, json!({}));
        handle(&rt, confident_speaker("vp-alice")).unwrap();

        let reply = tools::handle(&rt, tool_call("mood_session", json!({}))).await.unwrap();
        assert_eq!(reply["ok"], true);
        let reqs = srv.requests();
        let previews: Vec<_> = reqs.iter().filter(|r| r.path == "/api/vibe/preview").collect();
        assert_eq!(previews.len(), 1);
        assert_eq!(previews[0].path, "/api/vibe/preview");
        assert_eq!(
            previews[0].headers.get("authorization").map(String::as_str),
            Some("Bearer tok-alice")
        );
    }

    #[tokio::test]
    async fn null_unconfident_unknown_speaker_and_dialog_ended_use_default_token() {
        let srv = MockServer::start(|req| match req.path.as_str() {
            "/api/vibe/preview" => preview_ok(),
            _ => (404, vec![], "not found".into()),
        })
        .await;
        let rt = make_rt(&srv.url, json!({}));

        // До любого события — default.
        tools::handle(&rt, tool_call("mood_session", json!({}))).await.unwrap();

        let reset_events = [
            json!({"type": "dialog.speaker", "speaker": null}),
            json!({"type": "dialog.speaker", "speaker": {"id": "vp-alice", "name": "Алиса", "profile_id": "p1", "score": 0.4, "confident": false}}),
            json!({"type": "dialog.speaker", "speaker": {"id": "vp-unknown", "name": "Гость", "profile_id": "p2", "score": 0.9, "confident": true}}),
            json!({"type": "dialog.ended"}),
        ];
        for payload in reset_events {
            // Сначала уверенно ставим привязанного говорящего, затем событие-сброс.
            handle(&rt, confident_speaker("vp-alice")).unwrap();
            assert_eq!(current_token(&rt).unwrap().speaker_id.as_deref(), Some("vp-alice"));
            handle(&rt, payload).unwrap();
            assert!(current_token(&rt).unwrap().speaker_id.is_none());
            tools::handle(&rt, tool_call("mood_session", json!({}))).await.unwrap();
        }

        let reqs = srv.requests();
        let previews: Vec<_> = reqs.iter().filter(|r| r.path == "/api/vibe/preview").collect();
        assert_eq!(previews.len(), 5);
        for r in &previews {
            assert_eq!(
                r.headers.get("authorization").map(String::as_str),
                Some("Bearer tok-default"),
                "должен использоваться токен владельца"
            );
        }
    }

    #[tokio::test]
    async fn personal_token_401_errors_with_username_and_no_default_fallback() {
        let srv = MockServer::start(|_| (401, vec![], "Session ended: sign in again".into())).await;
        let rt = make_rt(&srv.url, json!({}));
        handle(&rt, confident_speaker("vp-alice")).unwrap();

        let err = tools::handle(&rt, tool_call("mood_session", json!({}))).await.unwrap_err();
        assert!(err.contains("alice"), "нет username в ошибке: {err}");
        assert!(err.contains("перепривяз"), "нет указания перепривязать: {err}");
        assert!(!err.contains("tok-alice"), "токен утёк: {err}");

        let reqs = srv.requests();
        let previews: Vec<_> = reqs.iter().filter(|r| r.path == "/api/vibe/preview").collect();
        assert_eq!(previews.len(), 1, "отката на default-токен быть не должно");
        assert_eq!(
            previews[0].headers.get("authorization").map(String::as_str),
            Some("Bearer tok-alice")
        );
    }

    #[tokio::test]
    async fn pushes_creds_on_speaker_event() {
        let srv = MockServer::start(|req| match req.path.as_str() {
            "/api/client/bootstrap" => {
                let host = req.headers.get("host").cloned().unwrap_or_default();
                let auth = req.headers.get("authorization").map(String::as_str).unwrap_or("");
                let who = match auth {
                    "Bearer tok-owner" => "owner",
                    "Bearer tok-alice" => "alice",
                    "Bearer tok-bob" => "bob",
                    _ => "unknown",
                };
                (
                    200,
                    vec![],
                    format!(
                        r#"{{"navidrome":{{"base_url":"http://{host}/nd-{who}","username":"nd-{who}","subsonic_salt":"salt-{who}","subsonic_token":"tok-{who}","api_version":"1.16.1","client_name":"Soulbeet"}}}}"#
                    ),
                )
            }
            _ => (404, vec![], "not found".into()),
        })
        .await;
        let (tx, mut rx) = mpsc::unbounded_channel();
        let rt = Arc::new(Runtime::new(
            temp_dir(),
            &map(json!({"station_account": "vp-bob"})),
            Arc::new(RecordingHost { tx }),
        ));
        {
            let mut tokens = rt.tokens.lock().unwrap();
            tokens.default = Some(creds_full("tok-owner", "owner", 0, "sec-owner"));
            tokens.bound.insert(
                "vp-alice".into(),
                creds_full("tok-alice", "alice", 0, "sec-alice"),
            );
            tokens.bound.insert("vp-bob".into(), creds_full("tok-bob", "bob", 0, "sec-bob"));
        }
        rt.api.set_urls(&srv.url, "");

        handle(&rt, confident_speaker("vp-alice")).unwrap();

        let params = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let (method, params) = rx.recv().await.expect("хост закрыт");
                if method == "plugins.call" {
                    return params;
                }
            }
        })
        .await
        .expect("пуш кредов не пришёл");

        assert_eq!(params["id"], "soulbeet-navidrome");
        assert_eq!(params["tool"], "creds_update");
        let payload = &params["arguments"];
        assert_eq!(payload["proto"], 1);
        assert!(payload.get("payload").is_none(), "пейлоад передаётся напрямую: {payload}");
        assert_eq!(payload["default"]["username"], "nd-bob", "default — аккаунт станции (vp-bob)");
        assert_eq!(payload["default"]["salt"], "salt-bob");
        assert_eq!(payload["default"]["token"], "tok-bob");
        assert_eq!(payload["default"]["base_url"], format!("{}/nd-bob", srv.url));
        assert_eq!(payload["default"]["api_version"], "1.16.1");
        assert_eq!(payload["default"]["client_name"], "Soulbeet");
        assert_eq!(payload["speakers"]["vp-alice"]["username"], "nd-alice");
        assert_eq!(payload["speakers"]["vp-alice"]["salt"], "salt-alice");
        assert_eq!(payload["speakers"]["vp-alice"]["token"], "tok-alice");
        assert_eq!(payload["speakers"]["vp-bob"]["username"], "nd-bob");
        assert_eq!(payload["current"], "vp-alice");

        let reqs = srv.requests();
        let auths: Vec<Option<&str>> = reqs
            .iter()
            .map(|r| r.headers.get("authorization").map(String::as_str))
            .collect();
        assert!(auths.contains(&Some("Bearer tok-bob")), "bootstrap станции: {auths:?}");
        assert!(auths.contains(&Some("Bearer tok-alice")), "bootstrap привязки: {auths:?}");
    }

    #[tokio::test]
    async fn bound_401_relogins_silently() {
        // Токен привязки протух: 401 → вход по хранимому паролю → повтор запроса новым токеном.
        let alice_new = fake_jwt(9_999_999_999);
        let server_jwt = fake_jwt(1_000);
        let expected_auth = format!("Bearer {alice_new}");
        let srv = MockServer::start({
            let alice_new = alice_new.clone();
            let server_jwt = server_jwt.clone();
            let expected_auth = expected_auth.clone();
            move |req| match req.path.as_str() {
                "/api/vibe/preview" => {
                    let auth = req.headers.get("authorization").map(String::as_str);
                    if auth == Some(expected_auth.as_str()) {
                        preview_ok()
                    } else {
                        (401, vec![], "Session ended: sign in again".into())
                    }
                }
                "/api/auth/login" => (
                    200,
                    vec![set_cookie("auth_token", &server_jwt)],
                    r#"{"username":"alice","user_id":"u-alice","role":"user"}"#.into(),
                ),
                "/api/auth/refresh" => (
                    200,
                    vec![
                        set_cookie("auth_token", &alice_new),
                        ("X-Soulbeet-Renewal".into(), "sec-alice-new".into()),
                    ],
                    "{}".into(),
                ),
                _ => (404, vec![], "not found".into()),
            }
        })
        .await;
        let rt = make_rt(&srv.url, json!({}));
        {
            let mut tokens = rt.tokens.lock().unwrap();
            tokens.bound.get_mut("vp-alice").unwrap().auth_token = "tok-alice-old".into();
            tokens.bound.get_mut("vp-alice").unwrap().password = Some("pw-alice".into());
        }
        *rt.speaker.lock().unwrap() = Some("vp-alice".into());

        let reply = tools::handle(&rt, tool_call("mood_session", json!({}))).await.unwrap();
        assert_eq!(reply["ok"], true);
        assert_eq!(reply["count"], 1);

        let reqs = srv.requests();
        let paths: Vec<&str> = reqs.iter().map(|r| r.path.as_str()).collect();
        assert_eq!(
            paths,
            vec!["/api/vibe/preview", "/api/auth/login", "/api/auth/refresh", "/api/vibe/preview"],
            "должен быть вход и повтор запроса: {paths:?}"
        );
        assert_eq!(
            reqs[0].headers.get("authorization").map(String::as_str),
            Some("Bearer tok-alice-old")
        );
        let login_body: Value = serde_json::from_str(&reqs[1].body).unwrap();
        assert_eq!(login_body["username"], "alice");
        assert_eq!(login_body["password"], "pw-alice");
        assert!(!reqs[1].headers.contains_key("authorization"), "login без Bearer");
        assert_eq!(
            reqs[3].headers.get("authorization").map(String::as_str),
            Some(expected_auth.as_str()),
            "повтор запроса с новым токеном"
        );
        assert!(
            reqs.iter().all(|r| r.headers.get("authorization").map(String::as_str) != Some("Bearer tok-default")),
            "никакого отката на токен владельца"
        );

        let stored = rt.tokens.lock().unwrap();
        let alice = stored.bound.get("vp-alice").expect("привязка");
        assert_eq!(alice.auth_token, alice_new);
        assert_eq!(alice.renewal_secret.as_deref(), Some("sec-alice-new"));
        assert_eq!(alice.password.as_deref(), Some("pw-alice"), "пароль сохраняется для следующих релогинов");
        drop(stored);
        let saved: Tokens = load_json(&rt.dir.join("tokens.json")).expect("tokens.json сохранён");
        assert_eq!(saved.bound["vp-alice"].auth_token, alice_new);
        assert_eq!(saved.bound["vp-alice"].password.as_deref(), Some("pw-alice"));
    }

    #[tokio::test]
    async fn bound_password_changed_explicit_error() {
        // Пароль на сервере сменили: login тоже 401 → явная ошибка «привяжите заново», без отката.
        let srv = MockServer::start(|req| match req.path.as_str() {
            "/api/auth/login" => (401, vec![], "Session ended: sign in again".into()),
            _ => (401, vec![], "Session ended: sign in again".into()),
        })
        .await;
        let rt = make_rt(&srv.url, json!({}));
        {
            let mut tokens = rt.tokens.lock().unwrap();
            tokens.bound.get_mut("vp-alice").unwrap().auth_token = "tok-alice-old".into();
            tokens.bound.get_mut("vp-alice").unwrap().password = Some("pw-old".into());
        }
        *rt.speaker.lock().unwrap() = Some("vp-alice".into());

        let err = tools::handle(&rt, tool_call("mood_session", json!({}))).await.unwrap_err();
        assert!(err.contains("привяжите заново"), "нет указания привязать заново: {err}");
        assert!(err.contains("alice"), "нет username: {err}");
        assert!(!err.contains("pw-old"), "пароль утёк: {err}");
        assert!(!err.contains("tok-alice-old"), "токен утёк: {err}");

        let reqs = srv.requests();
        let paths: Vec<&str> = reqs.iter().map(|r| r.path.as_str()).collect();
        assert_eq!(paths, vec!["/api/vibe/preview", "/api/auth/login"], "без повтора и отката: {paths:?}");
        assert!(
            reqs.iter().all(|r| r.headers.get("authorization").map(String::as_str) != Some("Bearer tok-default")),
            "отката на токен владельца быть не должно"
        );
        assert_eq!(rt.tokens.lock().unwrap().bound["vp-alice"].auth_token, "tok-alice-old");
        assert!(load_json::<Tokens>(&rt.dir.join("tokens.json")).is_none());
    }

    #[tokio::test]
    async fn personal_token_403_errors_with_username_and_no_default_fallback() {
        let srv = MockServer::start(|_| (403, vec![], "forbidden".into())).await;
        let rt = make_rt(&srv.url, json!({}));
        handle(&rt, confident_speaker("vp-alice")).unwrap();

        let err = tools::handle(&rt, tool_call("mood_session", json!({}))).await.unwrap_err();
        assert!(err.contains("alice"), "нет username в ошибке: {err}");
        assert!(err.contains("403"), "нет кода в ошибке: {err}");
        let reqs = srv.requests();
        let previews: Vec<_> = reqs.iter().filter(|r| r.path == "/api/vibe/preview").collect();
        assert_eq!(previews.len(), 1, "отката на default-токен быть не должно");
        assert_eq!(
            previews[0].headers.get("authorization").map(String::as_str),
            Some("Bearer tok-alice")
        );
    }

    #[tokio::test]
    async fn order_under_bound_speaker_uses_personal_token_and_records_speaker_id() {
        let srv = MockServer::start(|req| match req.path.as_str() {
            "/api/acquire-and-play" => (
                200,
                vec![],
                r#"{"request_id":"req-a","status":{"kind":"started","batch_id":"b","job_id":"j","backend_ids":[]}}"#.into(),
            ),
            _ => (404, vec![], "not found".into()),
        })
        .await;
        let rt = make_rt(&srv.url, json!({}));
        {
            let mut cfg = rt.cfg.write().unwrap();
            cfg.on_missing = "always".into();
            cfg.while_downloading = "silent".into();
        }
        handle(&rt, confident_speaker("vp-alice")).unwrap();

        let reply = tools::handle(
            &rt,
            tool_call("soulbeet_order", json!({"artist": "Кино", "title": "Группа крови", "user_confirmed": true})),
        )
        .await
        .unwrap();
        assert_eq!(reply["ok"], true);
        let order = rt.orders.get("req-a").expect("заказ в реестре");
        assert_eq!(order.speaker_user_id.as_deref(), Some("vp-alice"));

        let reqs = srv.requests();
        let acquires: Vec<_> = reqs.iter().filter(|r| r.path == "/api/acquire-and-play").collect();
        assert_eq!(acquires.len(), 1);
        assert_eq!(
            acquires[0].headers.get("authorization").map(String::as_str),
            Some("Bearer tok-alice")
        );
    }

    fn b64(bytes: &[u8]) -> String {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
    }

    fn fake_jwt(exp: i64) -> String {
        let header = b64(br#"{"alg":"HS256","typ":"JWT"}"#);
        let payload = b64(format!(r#"{{"exp":{exp},"sub":"u1"}}"#).as_bytes());
        format!("{header}.{payload}.c2ln")
    }

    fn set_cookie(name: &str, value: &str) -> (String, String) {
        (format!("Set-Cookie"), format!("{name}={value}; HttpOnly; Path=/; SameSite=Lax"))
    }

    #[tokio::test]
    async fn refresh_due_renews_expiring_tokens_persists_and_skips_fresh() {
        let now = 1_800_000_000i64;
        let owner_new = fake_jwt(9_999_999_999);
        let bob_new = fake_jwt(9_888_888_888);
        let srv = MockServer::start({
            let owner_new = owner_new.clone();
            let bob_new = bob_new.clone();
            move |req| {
                let auth = req.headers.get("authorization").map(String::as_str);
                match (req.path.as_str(), auth) {
                    ("/api/auth/refresh", Some("Bearer tok-owner-old")) => (
                        200,
                        vec![set_cookie("auth_token", &owner_new), ("X-Soulbeet-Renewal".into(), "sec-owner-new".into())],
                        "{}".into(),
                    ),
                    ("/api/auth/refresh", Some("Bearer tok-bob-old")) => (
                        200,
                        vec![set_cookie("auth_token", &bob_new), ("X-Soulbeet-Renewal".into(), "sec-bob-new".into())],
                        "{}".into(),
                    ),
                    _ => (404, vec![], "not found".into()),
                }
            }
        })
        .await;
        let path = temp_dir().join("tokens.json");
        let mut t = Tokens::default();
        t.default = Some(creds_full("tok-owner-old", "owner", now + 6 * 86400, "sec-owner-old"));
        t.bound.insert("vp-alice".into(), creds_full("tok-alice-old", "alice", now + 20 * 86400, "sec-alice"));
        t.bound.insert("vp-bob".into(), creds_full("tok-bob-old", "bob", now + 7 * 86400, "sec-bob-old"));
        save_json_atomic(&path, &t).unwrap();

        let tokens = Mutex::new(t);
        let client = SoulbeetClient::new(&srv.url, "");
        let (ok, failed) = refresh_due(&client, &tokens, &path, now).await;
        assert_eq!((ok, failed), (2, 0));

        let reqs = srv.requests();
        assert_eq!(reqs.len(), 2, "alice с запасом 20 дней не продлевается");
        for r in &reqs {
            assert_eq!(r.headers.get("x-soulbeet-session").map(String::as_str), Some("renewable"));
            assert!(r.headers.contains_key("x-soulbeet-renewal"));
        }

        let loaded: Tokens = load_json(&path).expect("tokens.json сохранён");
        let owner = loaded.default.expect("default");
        assert_eq!(owner.auth_token, owner_new);
        assert_eq!(owner.exp_at, 9_999_999_999);
        assert_eq!(owner.renewal_secret.as_deref(), Some("sec-owner-new"));
        assert_eq!(owner.username, "owner");
        let bob = &loaded.bound["vp-bob"];
        assert_eq!(bob.auth_token, bob_new);
        assert_eq!(bob.exp_at, 9_888_888_888);
        assert_eq!(bob.renewal_secret.as_deref(), Some("sec-bob-new"));
        let alice = &loaded.bound["vp-alice"];
        assert_eq!(alice.auth_token, "tok-alice-old");
        assert_eq!(alice.exp_at, now + 20 * 86400);

        let memory = tokens.lock().unwrap();
        assert_eq!(memory.default.as_ref().unwrap().auth_token, owner_new);
        assert_eq!(memory.bound["vp-bob"].auth_token, bob_new);
    }

    #[tokio::test]
    async fn refresh_due_leaves_not_due_tokens_untouched() {
        let now = 1_800_000_000i64;
        let srv = MockServer::start(|_| (500, vec![], "должен не вызываться".into())).await;
        let path = temp_dir().join("tokens.json");
        let mut t = Tokens::default();
        t.default = Some(creds_full("tok-owner-old", "owner", now + 8 * 86400, "sec-owner"));
        t.bound.insert("vp-alice".into(), creds_full("tok-alice-old", "alice", now + 30 * 86400, "sec-alice"));
        let tokens = Mutex::new(t);
        let client = SoulbeetClient::new(&srv.url, "");
        let (ok, failed) = refresh_due(&client, &tokens, &path, now).await;
        assert_eq!((ok, failed), (0, 0));
        assert!(srv.requests().is_empty());
        assert!(!path.exists(), "без продлений tokens.json не переписывается");
        assert_eq!(tokens.lock().unwrap().default.as_ref().unwrap().auth_token, "tok-owner-old");
    }

    #[tokio::test]
    async fn refresh_failure_keeps_old_token_and_redacts_secret() {
        let now = 1_800_000_000i64;
        let token = "tok-owner-secret";
        let srv = MockServer::start({
            let token = token.to_string();
            move |_| {
                (
                    400,
                    vec![],
                    format!(r#"{{"ServerError":{{"code":400,"message":"bad token {token}","details":null}}}}"#),
                )
            }
        })
        .await;
        let path = temp_dir().join("tokens.json");
        let mut t = Tokens::default();
        t.default = Some(creds_full(token, "owner", now + 86400, "sec-owner"));
        let tokens = Mutex::new(t);
        let client = SoulbeetClient::new(&srv.url, "");
        let (ok, failed) = refresh_due(&client, &tokens, &path, now).await;
        assert_eq!((ok, failed), (0, 1));
        assert_eq!(tokens.lock().unwrap().default.as_ref().unwrap().auth_token, token);
        assert!(!path.exists());

        let creds = tokens.lock().unwrap().default.clone().unwrap();
        let err = match client.refresh(&creds).await {
            Ok(_) => panic!("400 при продлении должен вернуть ошибку"),
            Err(e) => e.to_string(),
        };
        assert!(err.contains("[redacted]"), "err: {err}");
        assert!(!err.contains(token), "токен утёк: {err}");
    }
}
