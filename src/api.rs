//! HTTP-клиент Soulbeet: только Bearer (cookie не отправляются — cookie имеет приоритет
//! над Bearer на сервере и ломает схему), продление токена, failover LAN→public.
use crate::state::{save_json_atomic, Creds, Tokens};
use base64::Engine;
use reqwest::header::{HeaderMap, SET_COOKIE};
use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

const CONNECT_TIMEOUT_SECS: u64 = 3;
const TIMEOUT_SECS: u64 = 25;

#[derive(Debug, Clone, PartialEq)]
pub enum ApiError {
    Auth { username: String },
    /// Авто-релогин привязки не удался (пароль сменили на сервере и т.п.).
    Relogin { username: String, reason: String },
    Server { code: u16, message: String },
    Net(String),
    Url(String),
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ApiError::Auth { username } if !username.is_empty() => {
                write!(f, "Soulbeet: пользователя {username} нужно перепривязать — привяжите заново (401)")
            }
            ApiError::Auth { .. } => write!(f, "нужна повторная привязка Soulbeet — привяжите заново (401)"),
            ApiError::Relogin { username, reason } if !username.is_empty() => write!(
                f,
                "Soulbeet: привяжите заново пользователя {username} ({reason})"
            ),
            ApiError::Relogin { reason, .. } => write!(f, "Soulbeet: привяжите заново ({reason})"),
            ApiError::Server { code, message } => write!(f, "Soulbeet HTTP {code}: {message}"),
            ApiError::Net(m) => write!(f, "нет связи с Soulbeet: {m}"),
            ApiError::Url(m) => write!(f, "адрес Soulbeet: {m}"),
        }
    }
}

impl std::error::Error for ApiError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AcquireStatus {
    AlreadyOwned { navidrome_song_id: String },
    Started { request_id: String },
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct VibePreview {
    pub song_ids: Vec<String>,
    pub matching_count: u64,
    pub generated_title: Option<String>,
}

#[derive(Clone, Default, Deserialize)]
#[serde(default)]
pub struct SubsonicCreds {
    pub base_url: String,
    pub username: String,
    pub subsonic_salt: String,
    pub subsonic_token: String,
    pub api_version: String,
    pub client_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Track {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub artist: String,
}

struct TokenStore {
    tokens: Arc<Mutex<Tokens>>,
    path: PathBuf,
}

pub struct SoulbeetClient {
    urls: RwLock<(String, String)>,
    http: reqwest::Client,
    device_id: String,
    /// Хранилище токенов для сохранения результата авто-релогина привязок.
    store: RwLock<Option<TokenStore>>,
}

fn clean_url(raw: &str) -> String {
    let u = raw.trim().trim_end_matches('/');
    if u.is_empty() {
        String::new()
    } else if u.contains("://") {
        u.to_string()
    } else {
        format!("http://{u}")
    }
}

fn clip(s: &str, n: usize) -> String {
    if s.chars().count() <= n { s.to_string() } else { s.chars().take(n).collect::<String>() + "…" }
}

/// Цепочка причин ошибки reqwest: верхний Display у него всегда общий («error sending request»).
fn err_chain(e: &(dyn std::error::Error + 'static)) -> String {
    let mut out = e.to_string();
    let mut src = e.source();
    while let Some(s) = src {
        out.push_str(": ");
        out.push_str(&s.to_string());
        src = s.source();
    }
    out
}

fn scrub(text: &str, secrets: &[String]) -> String {
    let mut out = text.to_string();
    for s in secrets {
        if !s.is_empty() {
            out = out.replace(s.as_str(), "[redacted]");
        }
    }
    clip(&out, 300)
}

fn enc(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => (b as char).to_string(),
            _ => format!("%{b:02X}"),
        })
        .collect()
}

fn value_string(v: Option<&Value>) -> Option<String> {
    match v? {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn error_text(text: &str) -> String {
    let t = text.trim();
    if t.is_empty() { "без описания".into() } else { clip(t, 200) }
}

fn server_error(status: u16, text: &str) -> ApiError {
    if let Ok(v) = serde_json::from_str::<Value>(text) {
        if let Some(se) = v.get("ServerError").and_then(Value::as_object) {
            let code = se
                .get("code")
                .and_then(Value::as_u64)
                .and_then(|c| u16::try_from(c).ok())
                .unwrap_or(status);
            let message = se.get("message").and_then(Value::as_str).unwrap_or("").trim().to_string();
            return ApiError::Server {
                code,
                message: if message.is_empty() { error_text(text) } else { clip(&message, 300) },
            };
        }
    }
    ApiError::Server { code: status, message: error_text(text) }
}

fn cookie_value(headers: &HeaderMap, name: &str) -> Option<String> {
    let prefix = format!("{name}=");
    for v in headers.get_all(SET_COOKIE) {
        let Ok(s) = v.to_str() else { continue };
        let pair = s.split(';').next().unwrap_or("").trim();
        if let Some(val) = pair.strip_prefix(&prefix) {
            let val = val.trim().trim_matches('"');
            if !val.is_empty() {
                return Some(val.to_string());
            }
        }
    }
    None
}

fn header_str(headers: &HeaderMap, name: &str) -> Option<String> {
    let v = headers.get(name)?.to_str().ok()?.trim();
    if v.is_empty() { None } else { Some(v.to_string()) }
}

/// `exp` из payload JWT без проверки подписи; 0 — если не разобрать (неизвестно).
pub fn jwt_exp(token: &str) -> i64 {
    let Some(seg) = token.split('.').nth(1) else { return 0 };
    let Ok(bytes) = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(seg.trim_end_matches('=')) else {
        return 0;
    };
    let Ok(v) = serde_json::from_slice::<Value>(&bytes) else { return 0 };
    v.get("exp").and_then(Value::as_i64).unwrap_or(0)
}

fn enrollment_hash(device_id: &str) -> String {
    Sha256::digest(device_id.as_bytes()).iter().map(|b| format!("{b:02x}")).collect()
}

fn default_device_id() -> String {
    for key in ["COMPUTERNAME", "HOSTNAME"] {
        if let Ok(v) = std::env::var(key) {
            let v = v.trim();
            if !v.is_empty() {
                return format!("yajarvis-soulbeet:{v}");
            }
        }
    }
    "yajarvis-soulbeet".into()
}

struct ReqSpec {
    method: Method,
    path: String,
    body: Option<Value>,
    bearer: Option<String>,
    /// Чей токен в bearer — для явной ошибки 401 (перепривязка пользователя).
    username: Option<String>,
    headers: Vec<(String, String)>,
    secrets: Vec<String>,
}

struct Reply {
    status: u16,
    headers: HeaderMap,
    text: String,
}

#[allow(dead_code)]
impl SoulbeetClient {
    /// Cookie store намеренно не включён (reqwest без фичи cookies): cookie не отправляются.
    pub fn new(url_lan: &str, url_public: &str) -> Self {
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(CONNECT_TIMEOUT_SECS))
            .timeout(Duration::from_secs(TIMEOUT_SECS))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            urls: RwLock::new((clean_url(url_lan), clean_url(url_public))),
            http,
            device_id: default_device_id(),
            store: RwLock::new(None),
        }
    }

    pub fn set_token_store(&self, tokens: Arc<Mutex<Tokens>>, path: PathBuf) {
        if let Ok(mut s) = self.store.write() {
            *s = Some(TokenStore { tokens, path });
        }
    }

    pub fn set_urls(&self, url_lan: &str, url_public: &str) {
        if let Ok(mut u) = self.urls.write() {
            *u = (clean_url(url_lan), clean_url(url_public));
        }
    }

    /// Базовые адреса без дублей: LAN первым, затем публичный.
    pub fn base_urls(&self) -> Vec<String> {
        let (lan, public) = self.urls.read().map(|u| u.clone()).unwrap_or_default();
        let mut bases: Vec<String> = Vec::new();
        if !lan.is_empty() {
            bases.push(lan);
        }
        if !public.is_empty() && !bases.contains(&public) {
            bases.push(public);
        }
        bases
    }

    async fn send(&self, spec: ReqSpec) -> Result<Reply, ApiError> {
        let bases = self.base_urls();
        if bases.is_empty() {
            return Err(ApiError::Url("не задан ни url_lan, ни url_public".into()));
        }

        let mut last_net = None;
        for base in &bases {
            let url = format!("{base}{}", spec.path);
            let mut rb = self.http.request(spec.method.clone(), &url);
            if let Some(bearer) = &spec.bearer {
                rb = rb.header("Authorization", format!("Bearer {bearer}"));
            }
            for (k, v) in &spec.headers {
                rb = rb.header(k, v);
            }
            if let Some(body) = &spec.body {
                rb = rb.json(body);
            }
            let resp = match rb.send().await {
                Ok(r) => r,
                Err(e) => {
                    // Сетевая ошибка — пробуем следующий адрес.
                    last_net = Some(ApiError::Net(scrub(&err_chain(&e), &spec.secrets)));
                    continue;
                }
            };
            let status = resp.status().as_u16();
            let headers = resp.headers().clone();
            let text = match resp.text().await {
                Ok(t) => t,
                Err(e) => {
                    // Повтор POST на запасном адресе не идемпотентен: обрыв чтения тела тоже уводит на другой URL.
                    last_net = Some(ApiError::Net(scrub(&err_chain(&e), &spec.secrets)));
                    continue;
                }
            };
            if status == 401 {
                return Err(ApiError::Auth { username: spec.username.clone().unwrap_or_default() });
            }
            if !(200..300).contains(&status) {
                return Err(match server_error(status, &text) {
                    ApiError::Server { code, message } => ApiError::Server { code, message: scrub(&message, &spec.secrets) },
                    other => other,
                });
            }
            return Ok(Reply { status, headers, text });
        }
        Err(last_net.unwrap_or_else(|| ApiError::Net("нет доступных адресов".into())))
    }

    fn secrets_for(creds: &Creds) -> Vec<String> {
        let mut s = vec![creds.auth_token.clone()];
        if let Some(r) = &creds.renewal_secret {
            s.push(r.clone());
        }
        if let Some(p) = &creds.password {
            s.push(p.clone());
        }
        s.retain(|x| !x.is_empty());
        s
    }

    fn authed_spec(creds: &Creds, method: Method, path: &str, body: Option<Value>) -> ReqSpec {
        ReqSpec {
            method,
            path: path.to_string(),
            body,
            bearer: Some(creds.auth_token.clone()),
            username: Some(creds.username.clone()),
            headers: vec![],
            secrets: Self::secrets_for(creds),
        }
    }

    /// Вход по хранимому паролю привязки; ошибка входа → явное «привяжите заново».
    pub async fn relogin(&self, creds: &Creds) -> Result<Creds, ApiError> {
        let Some(password) = creds.password.clone().filter(|p| !p.is_empty()) else {
            return Err(ApiError::Auth { username: creds.username.clone() });
        };
        match self.login(&creds.username, &password).await {
            Ok(mut fresh) => {
                fresh.password = Some(password);
                Ok(fresh)
            }
            Err(e) => Err(ApiError::Relogin {
                username: creds.username.clone(),
                reason: e.to_string(),
            }),
        }
    }

    fn store_relogin(&self, old: &Creds, fresh: &Creds) {
        let Some((tokens, path)) = self
            .store
            .read()
            .ok()
            .and_then(|s| s.as_ref().map(|s| (s.tokens.clone(), s.path.clone())))
        else {
            return;
        };
        let mut t = tokens.lock().unwrap();
        let mut changed = false;
        if let Some(d) = t.default.as_mut().filter(|d| d.auth_token == old.auth_token) {
            *d = fresh.clone();
            changed = true;
        }
        for bound in t.bound.values_mut() {
            if bound.auth_token == old.auth_token {
                *bound = fresh.clone();
                changed = true;
            }
        }
        if changed {
            if let Err(e) = save_json_atomic(&path, &*t) {
                eprintln!("soulbeet: токен привязки после релогина не сохранён: {e}");
            }
        }
    }

    pub async fn call(
        &self,
        creds: &Creds,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> Result<Value, ApiError> {
        let reply = match self
            .send(Self::authed_spec(creds, method.clone(), path, body.clone()))
            .await
        {
            Ok(r) => r,
            Err(ApiError::Auth { .. }) if creds.password.as_deref().is_some_and(|p| !p.is_empty()) => {
                let fresh = self.relogin(creds).await?;
                self.store_relogin(creds, &fresh);
                self.send(Self::authed_spec(&fresh, method, path, body)).await?
            }
            Err(e) => return Err(e),
        };
        if reply.text.trim().is_empty() {
            return Ok(Value::Null);
        }
        Ok(serde_json::from_str(&reply.text).unwrap_or_else(|_| Value::String(clip(&reply.text, 300))))
    }

    async fn refresh_with(&self, creds: &Creds, enroll: bool) -> Result<Reply, ApiError> {
        let mut headers = vec![("X-Soulbeet-Session".to_string(), "renewable".to_string())];
        if enroll {
            headers.push(("X-Soulbeet-Enrollment".to_string(), enrollment_hash(&self.device_id)));
        }
        if let Some(secret) = creds.renewal_secret.as_deref().filter(|s| !s.is_empty()) {
            headers.push(("X-Soulbeet-Renewal".to_string(), secret.to_string()));
        }
        let spec = ReqSpec {
            method: Method::POST,
            path: "/api/auth/refresh".to_string(),
            body: Some(json!({})),
            bearer: Some(creds.auth_token.clone()),
            username: Some(creds.username.clone()),
            headers,
            secrets: Self::secrets_for(creds),
        };
        self.send(spec).await
    }

    fn apply_refresh(creds: &mut Creds, reply: &Reply) {
        if let Some(token) = cookie_value(&reply.headers, "auth_token") {
            creds.exp_at = jwt_exp(&token);
            creds.auth_token = token;
        }
        if let Some(secret) = header_str(&reply.headers, "x-soulbeet-renewal") {
            creds.renewal_secret = Some(secret);
        }
    }

    async fn enroll(&self, mut creds: Creds) -> Result<Creds, ApiError> {
        let reply = self.refresh_with(&creds, true).await?;
        Self::apply_refresh(&mut creds, &reply);
        Ok(creds)
    }

    pub async fn login(&self, username: &str, password: &str) -> Result<Creds, ApiError> {
        let spec = ReqSpec {
            method: Method::POST,
            path: "/api/auth/login".to_string(),
            body: Some(json!({"username": username, "password": password})),
            bearer: None,
            username: None,
            headers: vec![],
            secrets: vec![password.to_string()],
        };
        let reply = match self.send(spec).await {
            Ok(r) => r,
            Err(ApiError::Auth { .. }) => {
                // Вход без Bearer: 401 — неверный пароль, а не протухшая привязка.
                return Err(ApiError::Server { code: 401, message: "неверный логин или пароль".into() });
            }
            Err(e) => return Err(e),
        };
        let token = cookie_value(&reply.headers, "auth_token").ok_or_else(|| ApiError::Server {
            code: reply.status,
            message: "ответ входа без Set-Cookie auth_token".into(),
        })?;
        let body: Value = serde_json::from_str(&reply.text).unwrap_or(Value::Null);
        let creds = Creds {
            exp_at: jwt_exp(&token),
            auth_token: token,
            renewal_secret: None,
            username: value_string(body.get("username")).unwrap_or_else(|| username.to_string()),
            user_id: value_string(body.get("user_id")).unwrap_or_default(),
            password: None,
        };
        let initial = creds.clone();
        match self.enroll(creds).await {
            Ok(c) => Ok(c),
            // Сервер может отклонить enroll (401), но токен входа уже рабочий — живём без продления.
            Err(ApiError::Auth { .. }) => {
                eprintln!("soulbeet: enroll после входа отклонён (401), токен входа без продления");
                Ok(initial)
            }
            Err(e) => Err(e),
        }
    }

    pub async fn refresh(&self, creds: &Creds) -> Result<Creds, ApiError> {
        let reply = match self.refresh_with(creds, false).await {
            Ok(r) => r,
            Err(ApiError::Auth { .. }) if creds.password.as_deref().is_some_and(|p| !p.is_empty()) => {
                return self.relogin(creds).await;
            }
            Err(e) => return Err(e),
        };
        let mut out = creds.clone();
        Self::apply_refresh(&mut out, &reply);
        Ok(out)
    }

    pub async fn acquire_and_play(&self, creds: &Creds, artist: &str, title: &str) -> Result<AcquireStatus, ApiError> {
        let body = json!({"req": {
            "artist": artist,
            "title": title,
            "album": null,
            "play_now": true,
            "prefer_fast": true
        }});
        let v = self.call(creds, Method::POST, "/api/acquire-and-play", Some(body)).await?;
        let status = v.get("status").cloned().unwrap_or(Value::Null);
        match status.get("kind").and_then(Value::as_str).unwrap_or("") {
            "already_owned" => match value_string(status.get("navidrome_song_id")) {
                Some(navidrome_song_id) => Ok(AcquireStatus::AlreadyOwned { navidrome_song_id }),
                None => Err(ApiError::Server { code: 502, message: "already_owned без navidrome_song_id".into() }),
            },
            "started" => Ok(AcquireStatus::Started {
                request_id: value_string(v.get("request_id"))
                    .or_else(|| value_string(status.get("request_id")))
                    .unwrap_or_default(),
            }),
            other => Err(ApiError::Server {
                code: 200,
                message: format!("неожиданный статус заказа: {other:?}"),
            }),
        }
    }

    pub async fn vibe_capabilities(&self, creds: &Creds) -> Result<Value, ApiError> {
        self.call(creds, Method::GET, "/api/vibe/capabilities", None).await
    }

    pub async fn vibe_preview(&self, creds: &Creds, filter: &Value, limit: u32) -> Result<VibePreview, ApiError> {
        let body = json!({"req": {"filter": filter, "limit": limit, "shuffle_seed": null}});
        let v = self.call(creds, Method::POST, "/api/vibe/preview", Some(body)).await?;
        let song_ids = v
            .get("tracks")
            .and_then(Value::as_array)
            .map(|a| a.iter().filter_map(|t| value_string(t.get("song_id"))).collect())
            .unwrap_or_default();
        Ok(VibePreview {
            song_ids,
            matching_count: v.get("matching_count").and_then(Value::as_u64).unwrap_or(0),
            generated_title: header_like_str(v.get("generated_title")),
        })
    }

    pub async fn radio_start(&self, creds: &Creds, seed: Value) -> Result<Vec<String>, ApiError> {
        let mut req = match seed {
            Value::Object(m) => m,
            Value::String(s) if !s.is_empty() => json!({"seed_song_id": s}).as_object().cloned().unwrap_or_default(),
            _ => return Err(ApiError::Url("radio_start: пустой seed".into())),
        };
        req.entry("limit".to_string()).or_insert(json!(20));
        let v = self
            .call(creds, Method::POST, "/api/radio/start", Some(json!({"req": Value::Object(req)})))
            .await?;
        Ok(v.get("owned_tracks")
            .and_then(Value::as_array)
            .map(|a| a.iter().filter_map(|t| value_string(t.get("song_id"))).collect())
            .unwrap_or_default())
    }

    pub async fn playlist_import_preview(&self, creds: &Creds, url: &str) -> Result<Value, ApiError> {
        self.call(creds, Method::POST, "/api/playlists/import/preview", Some(json!({"url": url}))).await
    }

    pub async fn playlist_import_commit(&self, creds: &Creds, name: &str, tracks: Value) -> Result<Value, ApiError> {
        let body = json!({"req": {"target": {"kind": "create", "name": name}, "tracks": tracks}});
        self.call(creds, Method::POST, "/api/playlists/import/commit", Some(body)).await
    }

    pub async fn import_jobs(&self, creds: &Creds) -> Result<Value, ApiError> {
        self.call(creds, Method::GET, "/api/playlists/import/jobs", None).await
    }

    pub async fn bootstrap(&self, creds: &Creds) -> Result<SubsonicCreds, ApiError> {
        let v = self.call(creds, Method::GET, "/api/client/bootstrap", None).await?;
        let nd = v.get("navidrome").cloned().unwrap_or(Value::Null);
        let mut sub: SubsonicCreds = serde_json::from_value(nd).map_err(|e| ApiError::Server {
            code: 200,
            message: format!("bootstrap без navidrome: {e}"),
        })?;
        sub.base_url = self.resolve_subsonic_base(&sub.base_url);
        Ok(sub)
    }

    /// bootstrap может отдать относительный base_url вроде `/api/navidrome-proxy`.
    fn resolve_subsonic_base(&self, base: &str) -> String {
        let b = base.trim().trim_end_matches('/');
        if b.is_empty() || b.contains("://") {
            return b.to_string();
        }
        let Some(root) = self.base_urls().into_iter().next() else {
            return b.to_string();
        };
        let root = root.trim_end_matches('/');
        if b.starts_with('/') {
            format!("{root}{b}")
        } else {
            format!("{root}/{b}")
        }
    }

    /// Subsonic search3 через base_url из bootstrap: Soulbeet уже отдаёт готовый t и salt.
    pub async fn search3(&self, subsonic: &SubsonicCreds, query: &str) -> Result<Vec<Track>, ApiError> {
        let base = subsonic.base_url.trim().trim_end_matches('/');
        if base.is_empty() {
            return Err(ApiError::Url("не задан base_url Navidrome".into()));
        }
        let secrets = vec![subsonic.subsonic_token.clone()];
        let api_version = if subsonic.api_version.is_empty() { "1.16.1" } else { &subsonic.api_version };
        let client_name = if subsonic.client_name.is_empty() { "YaJarvis" } else { &subsonic.client_name };
        let params = [
            ("u", subsonic.username.as_str()),
            ("t", subsonic.subsonic_token.as_str()),
            ("s", subsonic.subsonic_salt.as_str()),
            ("v", api_version),
            ("c", client_name),
            ("f", "json"),
            ("query", query),
            ("songCount", "20"),
            ("artistCount", "0"),
            ("albumCount", "0"),
        ];
        let qs = params.iter().map(|(k, v)| format!("{k}={}", enc(v))).collect::<Vec<_>>().join("&");
        let url = format!("{base}/rest/search3?{qs}");
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| ApiError::Net(scrub(&err_chain(&e), &secrets)))?;
        let status = resp.status().as_u16();
        let text = resp.text().await.map_err(|e| ApiError::Net(scrub(&err_chain(&e), &secrets)))?;
        if status == 401 {
            // Subsonic-авторизация Navidrome, а не привязка Soulbeet.
            return Err(ApiError::Server { code: 401, message: "Navidrome отклонил доступ (401)".into() });
        }
        if !(200..300).contains(&status) {
            return Err(match server_error(status, &text) {
                ApiError::Server { code, message } => ApiError::Server { code, message: scrub(&message, &secrets) },
                other => other,
            });
        }
        let v: Value = serde_json::from_str(&text).map_err(|e| ApiError::Server {
            code: status,
            message: format!("search3: ответ не JSON: {e}"),
        })?;
        let root = v.get("subsonic-response").cloned().unwrap_or(v);
        if root.get("status").and_then(Value::as_str) == Some("failed") {
            let msg = root
                .pointer("/error/message")
                .and_then(Value::as_str)
                .unwrap_or("ошибка Subsonic")
                .to_string();
            let code = root.pointer("/error/code").and_then(Value::as_u64).and_then(|c| u16::try_from(c).ok()).unwrap_or(0);
            return Err(ApiError::Server { code, message: scrub(&msg, &secrets) });
        }
        let songs = root
            .pointer("/searchResult3/song")
            .or_else(|| root.pointer("/search3Result/song"))
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        Ok(songs
            .iter()
            .map(|s| Track {
                id: value_string(s.get("id")).unwrap_or_default(),
                title: value_string(s.get("title")).unwrap_or_default(),
                artist: value_string(s.get("artist")).unwrap_or_default(),
            })
            .collect())
    }
}

fn header_like_str(v: Option<&Value>) -> Option<String> {
    let s = v?.as_str()?;
    if s.trim().is_empty() { None } else { Some(s.to_string()) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine;
    use serde_json::json;
    use sha2::Sha256;
    use std::collections::HashMap;
    use std::net::SocketAddr;
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    const EXP: i64 = 9_999_999_999;

    #[derive(Clone, Debug)]
    struct Recorded {
        method: String,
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
        let method = parts.next().unwrap_or("").to_string();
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
        Some(Recorded { method, path, headers, body })
    }

    fn b64(bytes: &[u8]) -> String {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
    }

    fn fake_jwt(exp: i64) -> String {
        let header = b64(br#"{"alg":"HS256","typ":"JWT"}"#);
        let payload = b64(format!(r#"{{"exp":{exp},"sub":"u1"}}"#).as_bytes());
        format!("{header}.{payload}.c2ln")
    }

    fn creds(token: &str) -> Creds {
        Creds {
            auth_token: token.into(),
            renewal_secret: Some("sec-old".into()),
            username: "alice".into(),
            user_id: "u-1".into(),
            exp_at: 0,
            password: None,
        }
    }

    fn set_cookie(name: &str, value: &str) -> (String, String) {
        (format!("Set-Cookie"), format!("{name}={value}; HttpOnly; Path=/; SameSite=Lax"))
    }

    #[tokio::test]
    async fn login_then_enroll_sets_bearer_renewal_and_exp() {
        let jwt1 = fake_jwt(1_000);
        let jwt2 = fake_jwt(EXP);
        let srv = MockServer::start({
            let jwt1 = jwt1.clone();
            let jwt2 = jwt2.clone();
            move |req| match req.path.as_str() {
                "/api/auth/login" => (
                    200,
                    vec![set_cookie("auth_token", &jwt1)],
                    r#"{"username":"alice","user_id":"u-1","role":"user","password_change_required":false}"#.into(),
                ),
                "/api/auth/refresh" => (
                    200,
                    vec![set_cookie("auth_token", &jwt2), ("X-Soulbeet-Renewal".into(), "sec-123".into())],
                    "{}".into(),
                ),
                _ => (404, vec![], "not found".into()),
            }
        })
        .await;
        let client = SoulbeetClient::new(&srv.url, "");
        let c = client.login("alice", "pw").await.expect("login");

        assert_eq!(c.auth_token, jwt2);
        assert_eq!(c.renewal_secret.as_deref(), Some("sec-123"));
        assert_eq!(c.username, "alice");
        assert_eq!(c.user_id, "u-1");
        assert_eq!(c.exp_at, EXP);

        let reqs = srv.requests();
        assert_eq!(reqs.len(), 2);
        let login = &reqs[0];
        assert_eq!(login.method, "POST");
        assert_eq!(login.path, "/api/auth/login");
        let body: Value = serde_json::from_str(&login.body).unwrap();
        assert_eq!(body, json!({"username": "alice", "password": "pw"}));
        assert!(!login.headers.contains_key("authorization"));
        assert!(!login.headers.contains_key("cookie"));

        let enroll = &reqs[1];
        assert_eq!(enroll.method, "POST");
        assert_eq!(enroll.path, "/api/auth/refresh");
        assert_eq!(enroll.headers.get("authorization"), Some(&format!("Bearer {jwt1}")));
        assert_eq!(enroll.headers.get("x-soulbeet-session").map(String::as_str), Some("renewable"));
        let enrollment = enroll.headers.get("x-soulbeet-enrollment").expect("X-Soulbeet-Enrollment");
        assert_eq!(enrollment.len(), 64);
        assert!(enrollment.chars().all(|ch| ch.is_ascii_digit() || ('a'..='f').contains(&ch)));
        assert_eq!(enrollment, &format!("{:x}", Sha256::digest(client.device_id.as_bytes())));
        assert!(!enroll.headers.contains_key("cookie"));
        assert_eq!(serde_json::from_str::<Value>(&enroll.body).unwrap(), json!({}));
    }

    #[tokio::test]
    async fn refresh_sends_renewal_headers_and_takes_new_cookie() {
        let old = fake_jwt(100);
        let fresh = fake_jwt(EXP);
        let srv = MockServer::start({
            let fresh = fresh.clone();
            move |_| (200, vec![set_cookie("auth_token", &fresh)], "{}".into())
        })
        .await;
        let client = SoulbeetClient::new(&srv.url, "");
        let out = client.refresh(&creds(&old)).await.expect("refresh");

        assert_eq!(out.auth_token, fresh);
        assert_eq!(out.renewal_secret.as_deref(), Some("sec-old"));
        assert_eq!(out.exp_at, EXP);
        assert_eq!(out.username, "alice");
        assert_eq!(out.user_id, "u-1");

        let reqs = srv.requests();
        assert_eq!(reqs.len(), 1);
        let r = &reqs[0];
        assert_eq!(r.method, "POST");
        assert_eq!(r.path, "/api/auth/refresh");
        assert_eq!(r.headers.get("authorization"), Some(&format!("Bearer {old}")));
        assert_eq!(r.headers.get("x-soulbeet-session").map(String::as_str), Some("renewable"));
        assert_eq!(r.headers.get("x-soulbeet-renewal").map(String::as_str), Some("sec-old"));
        assert!(!r.headers.contains_key("cookie"));
    }

    #[tokio::test]
    async fn refresh_takes_rotated_renewal_secret() {
        let fresh = fake_jwt(EXP);
        let srv = MockServer::start({
            let fresh = fresh.clone();
            move |_| {
                (
                    200,
                    vec![set_cookie("auth_token", &fresh), ("X-Soulbeet-Renewal".into(), "sec-new".into())],
                    "{}".into(),
                )
            }
        })
        .await;
        let client = SoulbeetClient::new(&srv.url, "");
        let out = client.refresh(&creds(&fake_jwt(EXP))).await.expect("refresh");
        assert_eq!(out.renewal_secret.as_deref(), Some("sec-new"));
    }

    #[tokio::test]
    async fn server_error_envelope_becomes_server_error() {
        let srv = MockServer::start(|_| {
            (
                409,
                vec![("Content-Type".into(), "application/json".into())],
                r#"{"ServerError":{"code":409,"message":"Трек уже в очереди","details":null}}"#.into(),
            )
        })
        .await;
        let client = SoulbeetClient::new("", &srv.url);
        let err = client.acquire_and_play(&creds(&fake_jwt(EXP)), "A", "B").await.unwrap_err();
        assert_eq!(err, ApiError::Server { code: 409, message: "Трек уже в очереди".into() });
    }

    #[tokio::test]
    async fn unauthorized_plain_text_is_auth_error() {
        let srv = MockServer::start(|_| (401, vec![], "Session ended: sign in again".into())).await;
        let client = SoulbeetClient::new("", &srv.url);
        let err = client.import_jobs(&creds(&fake_jwt(EXP))).await.unwrap_err();
        assert_eq!(err, ApiError::Auth { username: "alice".into() });
    }

    #[tokio::test]
    async fn lan_network_error_fails_over_to_public() {
        let dead = {
            let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let a = l.local_addr().unwrap();
            drop(l);
            format!("http://{a}")
        };
        let public = MockServer::start(|_| (200, vec![], r#"{"tier":"gold","presets":[]}"#.into())).await;
        let client = SoulbeetClient::new(&dead, &public.url);
        let token = fake_jwt(EXP);
        let v = client.vibe_capabilities(&creds(&token)).await.expect("capabilities via public");
        assert_eq!(v["tier"], "gold");

        let reqs = public.requests();
        assert_eq!(reqs.len(), 1);
        assert_eq!(reqs[0].method, "GET");
        assert_eq!(reqs[0].path, "/api/vibe/capabilities");
        assert_eq!(reqs[0].headers.get("authorization"), Some(&format!("Bearer {token}")));
        assert!(!reqs[0].headers.contains_key("cookie"));
    }

    #[tokio::test]
    async fn http_error_on_lan_does_not_fail_over() {
        let lan = MockServer::start(|_| {
            (503, vec![], r#"{"ServerError":{"code":503,"message":"занято","details":null}}"#.into())
        })
        .await;
        let public = MockServer::start(|_| (200, vec![], "{}".into())).await;
        let client = SoulbeetClient::new(&lan.url, &public.url);
        let err = client.vibe_capabilities(&creds(&fake_jwt(EXP))).await.unwrap_err();
        assert_eq!(err, ApiError::Server { code: 503, message: "занято".into() });
        assert_eq!(lan.requests().len(), 1);
        assert_eq!(public.requests().len(), 0);
    }

    #[tokio::test]
    async fn acquire_and_play_parses_already_owned_and_started() {
        let srv = MockServer::start(|req| {
            if req.body.contains("Owned") {
                (
                    200,
                    vec![],
                    r#"{"request_id":"r0","status":{"kind":"already_owned","navidrome_song_id":"nd-7"}}"#.into(),
                )
            } else {
                (
                    200,
                    vec![],
                    r#"{"request_id":"req-42","status":{"kind":"started","batch_id":"b1","job_id":"j1","backend_ids":[]}}"#.into(),
                )
            }
        })
        .await;
        let client = SoulbeetClient::new(&srv.url, "");
        let token = fake_jwt(EXP);
        let c = creds(&token);
        let owned = client.acquire_and_play(&c, "Owned", "Song").await.unwrap();
        assert_eq!(owned, AcquireStatus::AlreadyOwned { navidrome_song_id: "nd-7".into() });
        let started = client.acquire_and_play(&c, "New", "Song").await.unwrap();
        assert_eq!(started, AcquireStatus::Started { request_id: "req-42".into() });

        let reqs = srv.requests();
        assert_eq!(reqs.len(), 2);
        let body: Value = serde_json::from_str(&reqs[0].body).unwrap();
        assert_eq!(body["req"]["artist"], "Owned");
        assert_eq!(body["req"]["title"], "Song");
        assert_eq!(body["req"]["album"], Value::Null);
        assert_eq!(body["req"]["play_now"], true);
        assert_eq!(body["req"]["prefer_fast"], true);
        assert_eq!(reqs[0].headers.get("authorization"), Some(&format!("Bearer {token}")));
    }

    #[tokio::test]
    async fn vibe_preview_returns_ids_count_and_title() {
        let srv = MockServer::start(|_| {
            (
                200,
                vec![],
                r#"{"matching_count":37,"generated_title":"Ночной фокус","tracks":[{"song_id":"s1","owned":true},{"song_id":"s2","owned":true}]}"#.into(),
            )
        })
        .await;
        let client = SoulbeetClient::new(&srv.url, "");
        let p = client
            .vibe_preview(&creds(&fake_jwt(EXP)), &json!({"energy_min": 0.2, "feels": ["late_night"]}), 6)
            .await
            .unwrap();
        assert_eq!(p.song_ids, vec!["s1".to_string(), "s2".to_string()]);
        assert_eq!(p.matching_count, 37);
        assert_eq!(p.generated_title.as_deref(), Some("Ночной фокус"));

        let reqs = srv.requests();
        let body: Value = serde_json::from_str(&reqs[0].body).unwrap();
        assert_eq!(body["req"]["filter"]["energy_min"], 0.2);
        assert_eq!(body["req"]["limit"], 6);
        assert_eq!(body["req"]["shuffle_seed"], Value::Null);
        assert_eq!(reqs[0].path, "/api/vibe/preview");
    }

    #[tokio::test]
    async fn bootstrap_and_search3_use_subsonic_token_auth() {
        let srv = MockServer::start(|req| match req.path.as_str() {
            "/api/client/bootstrap" => (
                200,
                vec![],
                r#"{"navidrome":{"base_url":"/api/navidrome-proxy","username":"nd","subsonic_salt":"s4lt","subsonic_token":"tok","api_version":"1.16.1","client_name":"Soulbeet"}}"#.into(),
            ),
            p if p.starts_with("/api/navidrome-proxy/rest/search3?") => (
                200,
                vec![],
                r#"{"subsonic-response":{"status":"ok","searchResult3":{"song":[{"id":"t1","title":"One","artist":"Artist A"}]}}}"#.into(),
            ),
            _ => (404, vec![], "not found".into()),
        })
        .await;
        let client = SoulbeetClient::new(&srv.url, "");
        let sub = client.bootstrap(&creds(&fake_jwt(EXP))).await.unwrap();
        assert_eq!(sub.base_url, format!("{}/api/navidrome-proxy", srv.url));
        assert_eq!(sub.username, "nd");
        assert_eq!(sub.subsonic_token, "tok");

        let tracks = client.search3(&sub, "Artist A & Co").await.unwrap();
        assert_eq!(tracks, vec![Track { id: "t1".into(), title: "One".into(), artist: "Artist A".into() }]);

        let reqs = srv.requests();
        assert_eq!(reqs.len(), 2);
        let search = &reqs[1];
        assert_eq!(search.method, "GET");
        let query = search.path.split_once('?').expect("query string").1;
        let params: HashMap<String, String> = query
            .split('&')
            .map(|kv| {
                let (k, v) = kv.split_once('=').unwrap();
                (k.to_string(), v.to_string())
            })
            .collect();
        assert_eq!(params.get("u").map(String::as_str), Some("nd"));
        assert_eq!(params.get("s").map(String::as_str), Some("s4lt"));
        assert_eq!(params.get("v").map(String::as_str), Some("1.16.1"));
        assert_eq!(params.get("c").map(String::as_str), Some("Soulbeet"));
        assert_eq!(params.get("f").map(String::as_str), Some("json"));
        assert_eq!(params.get("query").map(String::as_str), Some("Artist%20A%20%26%20Co"));
        assert_eq!(params.get("t").map(String::as_str), Some("tok"));
        assert!(!search.headers.contains_key("authorization"));
    }

    #[tokio::test]
    async fn errors_never_contain_tokens() {
        let token = fake_jwt(EXP);
        let srv = MockServer::start({
            let token = token.clone();
            move |_| {
                (
                    400,
                    vec![],
                    format!(r#"{{"ServerError":{{"code":400,"message":"bad token {token}","details":null}}}}"#),
                )
            }
        })
        .await;
        let client = SoulbeetClient::new(&srv.url, "");
        let err = client.import_jobs(&creds(&token)).await.unwrap_err();
        let text = err.to_string();
        assert!(text.contains("[redacted]"), "сообщение без метки: {text}");
        assert!(!text.contains(&token), "токен утёк: {text}");
    }

    #[tokio::test]
    async fn search3_percent_encodes_utf8_query_bytes() {
        let srv = MockServer::start(|_| {
            (
                200,
                vec![],
                r#"{"subsonic-response":{"status":"ok","search3Result":{"song":[]}}}"#.into(),
            )
        })
        .await;
        let client = SoulbeetClient::new(&srv.url, "");
        let sub = SubsonicCreds {
            base_url: srv.url.clone(),
            username: "nd".into(),
            subsonic_salt: "s4lt".into(),
            subsonic_token: "tok".into(),
            api_version: "1.16.1".into(),
            client_name: "Soulbeet".into(),
        };
        let tracks = client.search3(&sub, "Кино").await.unwrap();
        assert!(tracks.is_empty());
        let path = &srv.requests()[0].path;
        assert!(path.contains("query=%D0%9A%D0%B8%D0%BD%D0%BE"), "path: {path}");
        assert!(!path.contains("%41F") && !path.contains("%42F"), "битый percent-encoding: {path}");
    }

    #[tokio::test]
    async fn already_owned_without_song_id_is_server_error() {
        let srv = MockServer::start(|_| {
            (200, vec![], r#"{"request_id":"r0","status":{"kind":"already_owned"}}"#.into())
        })
        .await;
        let client = SoulbeetClient::new(&srv.url, "");
        let err = client.acquire_and_play(&creds(&fake_jwt(EXP)), "A", "B").await.unwrap_err();
        assert_eq!(err, ApiError::Server { code: 502, message: "already_owned без navidrome_song_id".into() });
    }

    #[tokio::test]
    async fn login_401_is_server_error_not_auth() {
        let srv = MockServer::start(|_| (401, vec![], "Session ended: sign in again".into())).await;
        let client = SoulbeetClient::new(&srv.url, "");
        let err = match client.login("alice", "wrong").await {
            Ok(_) => panic!("401 при входе не должен вернуть Creds"),
            Err(e) => e,
        };
        assert_eq!(err, ApiError::Server { code: 401, message: "неверный логин или пароль".into() });
    }

    #[tokio::test]
    async fn login_uses_login_token_when_enrollment_401() {
        let jwt1 = fake_jwt(EXP);
        let srv = MockServer::start({
            let jwt1 = jwt1.clone();
            move |req| match req.path.as_str() {
                "/api/auth/login" => (
                    200,
                    vec![set_cookie("auth_token", &jwt1)],
                    r#"{"username":"alice","user_id":"u-1","role":"user"}"#.into(),
                ),
                "/api/auth/refresh" => (401, vec![], "enrollment rejected".into()),
                _ => (404, vec![], "not found".into()),
            }
        })
        .await;
        let client = SoulbeetClient::new(&srv.url, "");
        let c = client.login("alice", "pw").await.expect("login без enroll");
        assert_eq!(c.auth_token, jwt1);
        assert_eq!(c.renewal_secret, None);
        assert_eq!(c.username, "alice");
        assert_eq!(c.user_id, "u-1");
        assert_eq!(srv.requests().len(), 2);
    }

    #[tokio::test]
    async fn search3_401_is_server_error_not_auth() {
        let srv = MockServer::start(|_| (401, vec![], "unauthorized".into())).await;
        let client = SoulbeetClient::new(&srv.url, "");
        let sub = SubsonicCreds {
            base_url: srv.url.clone(),
            username: "nd".into(),
            subsonic_salt: "s4lt".into(),
            subsonic_token: "tok".into(),
            api_version: "1.16.1".into(),
            client_name: "Soulbeet".into(),
        };
        let err = client.search3(&sub, "Кино").await.unwrap_err();
        assert!(matches!(err, ApiError::Server { code: 401, .. }), "err: {err:?}");
    }
}
