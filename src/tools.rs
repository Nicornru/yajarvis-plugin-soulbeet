//! LLM-инструменты плагина: заказ трека, mood-сессия, статус, импорт, умный плейлист.
use crate::api::{AcquireStatus, SubsonicCreds};
use crate::state::Creds;
use crate::ws::{plugin_call, Order};
use crate::{events, Runtime, Value};
use serde_json::json;
use std::time::Duration;

const PLUGIN_CALL_TIMEOUT_MS: u64 = 8_000;
const SEARCH_TIMEOUT: Duration = Duration::from_secs(4);

pub fn schemas() -> Vec<Value> {
    vec![
        json!({
            "type": "function",
            "name": "soulbeet_order",
            "description": "Заказать отсутствующий трек в Soulbeet (Soulseek) и включить его, когда он скачается. Если play_music не нашёл трек в Navidrome, вызови soulbeet_order с исполнителем и названием из запроса и user_confirmed=false — инструмент сам скажет, можно ли качать сразу или сначала нужно спросить разрешение. С user_confirmed=true вызывай только после явного согласия пользователя скачать трек с Soulseek.",
            "parameters": {
                "type": "object",
                "properties": {
                    "artist": {"type": "string", "description": "Исполнитель из запроса пользователя (не пиши unknown; если не назван — уточни)"},
                    "title": {"type": "string", "description": "Точное название трека из запроса пользователя (не пиши unknown; если не назван — уточни)"},
                    "user_confirmed": {"type": "boolean", "description": "Пользователь явно согласился скачать трек с Soulseek (false — согласия ещё нет)"}
                },
                "required": ["artist", "title", "user_confirmed"]
            }
        }),
        json!({
            "type": "function",
            "name": "mood_session",
            "description": "Включить подборку треков под настроение из музыкальной библиотеки (до 50 треков). Фильтры необязательны.",
            "parameters": {
                "type": "object",
                "properties": {
                    "energy_min": {"type": "number", "description": "Минимальная энергия, 0..1"},
                    "energy_max": {"type": "number", "description": "Максимальная энергия, 0..1"},
                    "bpm_min": {"type": "integer", "description": "Минимальный темп, BPM"},
                    "bpm_max": {"type": "integer", "description": "Максимальный темп, BPM"},
                    "feels": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "Настроения: acoustic, instrumental, vocals, danceable, chill, warm, upbeat, melancholic, moody, late_night, party, intimate, high_energy"
                    },
                    "styles": {"type": "array", "items": {"type": "string"}, "description": "Стили/жанры"},
                    "rotation": {
                        "type": "string",
                        "enum": ["all_library", "favorites_only", "unheard", "rediscover"],
                        "description": "Откуда брать треки"
                    }
                },
                "required": []
            }
        }),
        json!({
            "type": "function",
            "name": "downloads_status",
            "description": "Показать статус текущих заказов и загрузок Soulbeet и импорта плейлистов.",
            "parameters": {"type": "object", "properties": {}, "required": []}
        }),
        json!({
            "type": "function",
            "name": "import_playlist",
            "description": "Импортировать плейлист по ссылке (Spotify и т.п.) в Soulbeet/Navidrome.",
            "parameters": {
                "type": "object",
                "properties": {
                    "url": {"type": "string", "description": "Ссылка на плейлист"},
                    "name": {"type": "string", "description": "Название нового плейлиста (по умолчанию из источника)"}
                },
                "required": ["url"]
            }
        }),
        json!({
            "type": "function",
            "name": "soulbeet_smart_playlist",
            "description": "Собрать очередь из предложенных треков: проверить каждый поиском в Navidrome, включить найденные и вернуть промахи для замены.",
            "parameters": {
                "type": "object",
                "properties": {
                    "tracks": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "artist": {"type": "string"},
                                "title": {"type": "string"}
                            },
                            "required": ["artist", "title"]
                        },
                        "description": "Предложенные треки"
                    },
                    "shuffle": {"type": "boolean", "description": "Перемешать порядок", "default": true}
                },
                "required": ["tracks"]
            }
        }),
        json!({
            "type": "function",
            "name": "soulbeet_creds",
            "description": "Внутренний инструмент для плеера soulbeet-navidrome: вернуть актуальный пейлоад кредов Subsonic proto:1.",
            "parameters": {"type": "object", "properties": {}, "required": []}
        }),
        json!({
            "type": "function",
            "name": "soulbeet_wave",
            "description": "Внутренний инструмент для плеера soulbeet-navidrome: персональная волна — вернуть ids треков из vibe/preview под токеном текущего говорящего.",
            "parameters": {"type": "object", "properties": {}, "required": []}
        }),
    ]
}

async fn require_peer(rt: &Runtime) -> Result<(), String> {
    match crate::ws::peer_installed(&*rt.host).await {
        Some(false) => Err(crate::ws::PEER_HINT.into()),
        _ => Ok(()),
    }
}

pub async fn handle(rt: &Runtime, params: Value) -> Result<Value, String> {
    let name = params.get("name").and_then(Value::as_str).unwrap_or("");
    let args = params.get("arguments").cloned().unwrap_or(Value::Null);
    match name {
        "soulbeet_order" => order(rt, &args).await,
        "mood_session" => mood(rt, &args).await,
        "downloads_status" => status(rt).await,
        "import_playlist" => import_playlist(rt, &args).await,
        "soulbeet_smart_playlist" => smart_playlist(rt, &args).await,
        "soulbeet_creds" => {
            require_player_caller(&params)?;
            events::creds_payload(rt).await
        }
        "soulbeet_wave" => {
            require_player_caller(&params)?;
            wave(rt).await
        }
        _ => Err("неизвестный инструмент".into()),
    }
}

/// Внутренние инструменты пары доступны только плееру soulbeet-navidrome (не LLM/другим плагинам).
fn require_player_caller(params: &Value) -> Result<(), String> {
    match params.get("caller").and_then(Value::as_str) {
        Some(crate::ws::PLAYER_ID) => Ok(()),
        _ => Err(format!("инструмент доступен только плагину {}", crate::ws::PLAYER_ID)),
    }
}

/// Персональная волна для плеера: vibe/preview под токеном текущего говорящего → ids.
async fn wave(rt: &Runtime) -> Result<Value, String> {
    let cur = require_bearer(rt)?;
    let preview = rt
        .api
        .vibe_preview(&cur.creds, &serde_json::json!({}), 50)
        .await
        .map_err(|e| cur.api_error(e))?;
    Ok(serde_json::json!({"ids": preview.song_ids}))
}

/// Токен текущего говорящего (персональная привязка или default владельца).
fn require_bearer(rt: &Runtime) -> Result<events::Current, String> {
    events::current_token(rt)
}

async fn play_ids(rt: &Runtime, ids: &[String], shuffle: Option<bool>) -> Result<Value, String> {
    let mut args = json!({"ids": ids});
    if let Some(shuffle) = shuffle {
        args["shuffle"] = json!(shuffle);
    }
    plugin_call(&*rt.host, "play_ids", args, PLUGIN_CALL_TIMEOUT_MS).await
}

async fn order(rt: &Runtime, args: &Value) -> Result<Value, String> {
    let artist = args.get("artist").and_then(Value::as_str).unwrap_or("").trim().to_string();
    let title = args.get("title").and_then(Value::as_str).unwrap_or("").trim().to_string();
    let confirmed = args.get("user_confirmed").and_then(Value::as_bool).unwrap_or(false);
    if artist.is_empty() || title.is_empty() {
        return Ok(json!({"ok": false, "hint": "Нужны исполнитель и название трека"}));
    }
    if is_placeholder(&artist) || is_placeholder(&title) {
        return Ok(json!({"ok": false, "hint": "Уточни у пользователя исполнителя и точное название трека; не передавай unknown или «неизвестно»"}));
    }
    let (on_missing, while_downloading) = {
        let cfg = rt.cfg.read().unwrap();
        (cfg.on_missing.clone(), cfg.while_downloading.clone())
    };
    if on_missing == "ask" && !confirmed {
        return Ok(json!({"ok": false, "hint": "Спроси пользователя, скачать ли этот трек с Soulseek; после «да» вызови soulbeet_order с user_confirmed=true"}));
    }
    if on_missing == "nothing" {
        return Ok(json!({"ok": false, "hint": "Скачивание с Soulseek отключено в настройках"}));
    }
    if require_peer(rt).await.is_err() {
        return Ok(json!({"ok": false, "hint": crate::ws::PEER_HINT}));
    }
    let cur = require_bearer(rt)?;
    match rt.api.acquire_and_play(&cur.creds, &artist, &title).await.map_err(|e| cur.api_error(e))? {
        AcquireStatus::AlreadyOwned { navidrome_song_id } => {
            play_ids(rt, std::slice::from_ref(&navidrome_song_id), None).await?;
            Ok(json!({"ok": true, "status": "already_owned", "played": true}))
        }
        AcquireStatus::Started { request_id } => {
            rt.orders.insert(
                request_id.clone(),
                Order {
                    artist: artist.clone(),
                    title,
                    speaker_user_id: cur.speaker_id.clone(),
                    similar_started: false,
                    stage: "acquiring".into(),
                },
            );
            let mut similar_started = false;
            if while_downloading == "similar" && start_similar(rt, &cur.creds, &artist).await {
                rt.orders.mark_similar_started(&request_id);
                similar_started = true;
            }
            let instruction = if while_downloading == "similar" {
                if similar_started { "скажи, что скачиваешь и уже включил похожее" } else { "скажи, что скачиваешь" }
            } else if while_downloading == "ask" {
                "спроси, включить ли похожее"
            } else {
                "скажи, что скачиваешь"
            };
            Ok(json!({
                "ok": true,
                "status": "started",
                "request_id": request_id,
                "similar_started": similar_started,
                "instruction": instruction
            }))
        }
    }
}

fn is_placeholder(s: &str) -> bool {
    matches!(
        s.trim().to_lowercase().as_str(),
        "unknown" | "неизвестно" | "неизвестен" | "неизвестна" | "неизвестный" | "none" | "null" | "n/a" | "na" | "?" | "трек" | "песня" | "название"
    )
}

/// Подбор похожего при заказе: bootstrap -> search3(artist) -> до 15 треков -> play_ids.
async fn start_similar(rt: &Runtime, creds: &Creds, artist: &str) -> bool {
    let sub = match rt.api.bootstrap(creds).await {
        Ok(sub) => sub,
        Err(e) => {
            log!("tools: bootstrap для похожего не удался: {e}");
            return false;
        }
    };
    let tracks = match tokio::time::timeout(SEARCH_TIMEOUT, rt.api.search3(&sub, artist)).await {
        Ok(Ok(tracks)) => tracks,
        Ok(Err(e)) => {
            log!("tools: search3 для похожего не удался: {e}");
            return false;
        }
        Err(_) => {
            log!("tools: search3 для похожего не уложился в таймаут");
            return false;
        }
    };
    let ids: Vec<String> = tracks
        .into_iter()
        .map(|t| t.id)
        .filter(|id| !id.is_empty())
        .take(15)
        .collect();
    if ids.is_empty() {
        return false;
    }
    match play_ids(rt, &ids, None).await {
        Ok(_) => true,
        Err(e) => {
            log!("tools: не удалось включить похожее: {e}");
            false
        }
    }
}

async fn mood(rt: &Runtime, args: &Value) -> Result<Value, String> {
    if require_peer(rt).await.is_err() {
        return Ok(json!({"ok": false, "hint": crate::ws::PEER_HINT}));
    }
    let mut filter = serde_json::Map::new();
    for key in ["energy_min", "energy_max", "bpm_min", "bpm_max", "feels", "styles", "rotation"] {
        if let Some(v) = args.get(key).filter(|v| !v.is_null()) {
            filter.insert(key.to_string(), v.clone());
        }
    }
    let cur = require_bearer(rt)?;
    let preview = rt
        .api
        .vibe_preview(&cur.creds, &Value::Object(filter), 50)
        .await
        .map_err(|e| cur.api_error(e))?;
    rt.panel.set_library_count(preview.matching_count, preview.generated_title.clone());
    let count = preview.song_ids.len();
    let title = preview.generated_title.clone();
    if count > 0 {
        plugin_call(
            &*rt.host,
            "play_ids",
            json!({"ids": preview.song_ids, "shuffle": true}),
            PLUGIN_CALL_TIMEOUT_MS,
        )
        .await?;
    }
    Ok(json!({"ok": true, "count": count, "title": title}))
}

async fn status(rt: &Runtime) -> Result<Value, String> {
    let orders: Vec<Value> = rt
        .orders
        .snapshot()
        .into_iter()
        .map(|(request_id, order)| {
            json!({
                "request_id": request_id,
                "artist": order.artist,
                "title": order.title,
                "speaker_user_id": order.speaker_user_id,
                "similar_started": order.similar_started
            })
        })
        .collect();
    let mut import_jobs = Value::Null;
    let mut import_jobs_error: Option<String> = None;
    match require_bearer(rt) {
        Ok(cur) => match rt.api.import_jobs(&cur.creds).await {
            Ok(v) => import_jobs = v,
            Err(e) => import_jobs_error = Some(cur.api_error(e)),
        },
        Err(e) => import_jobs_error = Some(e),
    }
    let mut out = json!({"ok": true, "orders": orders, "import_jobs": import_jobs});
    if let Some(error) = import_jobs_error {
        out["import_jobs_error"] = json!(error);
    }
    Ok(out)
}

async fn import_playlist(rt: &Runtime, args: &Value) -> Result<Value, String> {
    let url = args.get("url").and_then(Value::as_str).unwrap_or("").trim().to_string();
    if url.is_empty() {
        return Ok(json!({"ok": false, "hint": "Нужна ссылка на плейлист"}));
    }
    let cur = require_bearer(rt)?;
    let preview = rt.api.playlist_import_preview(&cur.creds, &url).await.map_err(|e| cur.api_error(e))?;
    let given_name = args
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let preview_title = preview
        .get("title")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let name = given_name
        .or(preview_title)
        .unwrap_or_else(|| "Импорт плейлиста".into());
    let tracks = preview.get("tracks").cloned().unwrap_or_else(|| json!([]));
    let commit = rt.api.playlist_import_commit(&cur.creds, &name, tracks).await.map_err(|e| cur.api_error(e))?;
    let raw_outcomes = commit
        .get("outcomes")
        .map(Value::to_string)
        .unwrap_or_else(|| "null".into());
    log!(
        "tools: import commit outcomes: {}",
        crate::ws::scrub(&raw_outcomes, &cur.creds.auth_token)
    );
    let (in_library, queued, refused) = import_counts(&commit);
    Ok(json!({
        "ok": true,
        "name": name,
        "playlist_id": commit.get("playlist_id").cloned().unwrap_or(Value::Null),
        "in_library": in_library,
        "queued": queued,
        "refused": refused
    }))
}

pub(crate) fn import_counts(commit: &Value) -> (u64, u64, u64) {
    let mut in_library = 0u64;
    let mut queued = 0u64;
    let mut refused = 0u64;
    if let Some(outcomes) = commit.get("outcomes").and_then(Value::as_array) {
        for outcome in outcomes {
            let tag = ["status", "outcome", "kind", "result", "decision", "state"]
                .iter()
                .find_map(|key| outcome.get(*key).and_then(Value::as_str))
                .map(str::to_ascii_lowercase)
                .unwrap_or_else(|| outcome.to_string().to_ascii_lowercase());
            if tag.contains("refus") || tag.contains("reject") || tag.contains("denied") || tag.contains("error") || tag.contains("fail") {
                refused += 1;
            } else if tag.contains("queue") || tag.contains("download") || tag.contains("pending") || tag.contains("missing") {
                queued += 1;
            } else if tag.contains("library") || tag.contains("owned") || tag.contains("already") || tag.contains("added") || tag.contains("match") {
                in_library += 1;
            }
        }
    }
    if queued == 0 {
        queued = match commit.get("queued_for_download") {
            Some(Value::Number(n)) => n.as_u64().unwrap_or(0),
            Some(Value::Array(a)) => a.len() as u64,
            Some(Value::Bool(true)) => 1,
            _ => 0,
        };
    }
    (in_library, queued, refused)
}

async fn smart_playlist(rt: &Runtime, args: &Value) -> Result<Value, String> {
    let (enabled, max_len) = {
        let cfg = rt.cfg.read().unwrap();
        (cfg.smart_playlist_enabled, cfg.smart_playlist_length as usize)
    };
    if !enabled {
        return Ok(json!({
            "ok": false,
            "hint": "Умный плейлист отключён в настройках Soulbeet (smart_playlist_enabled)"
        }));
    }
    if require_peer(rt).await.is_err() {
        return Ok(json!({"ok": false, "hint": crate::ws::PEER_HINT}));
    }
    let shuffle = args.get("shuffle").and_then(Value::as_bool).unwrap_or(true);
    let mut tracks = args
        .get("tracks")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let ignored: Vec<Value> = if tracks.len() > max_len {
        tracks
            .split_off(max_len)
            .iter()
            .map(|t| {
                json!({
                    "artist": t.get("artist").and_then(Value::as_str).unwrap_or("").trim(),
                    "title": t.get("title").and_then(Value::as_str).unwrap_or("").trim()
                })
            })
            .collect()
    } else {
        Vec::new()
    };
    if tracks.is_empty() {
        return Ok(json!({"ok": false, "missing": [], "ignored": ignored}));
    }
    let cur = require_bearer(rt)?;
    let sub: SubsonicCreds = rt.api.bootstrap(&cur.creds).await.map_err(|e| cur.api_error(e))?;
    let mut confirmed: Vec<String> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let mut missing: Vec<Value> = Vec::new();
    for track in &tracks {
        let artist = track.get("artist").and_then(Value::as_str).unwrap_or("").trim().to_string();
        let title = track.get("title").and_then(Value::as_str).unwrap_or("").trim().to_string();
        if artist.is_empty() && title.is_empty() {
            missing.push(json!({"artist": artist, "title": title}));
            continue;
        }
        let query = format!("{artist} {title}").trim().to_string();
        let found = match tokio::time::timeout(SEARCH_TIMEOUT, rt.api.search3(&sub, &query)).await {
            Ok(Ok(results)) => results.into_iter().find(|t| !t.id.is_empty()).map(|t| t.id),
            Ok(Err(e)) => {
                log!("tools: smart_playlist search3 не удался: {e}");
                None
            }
            Err(_) => None,
        };
        match found {
            Some(id) => {
                if seen.insert(id.clone()) {
                    confirmed.push(id);
                }
            }
            None => missing.push(json!({"artist": artist, "title": title})),
        }
    }
    if confirmed.is_empty() {
        return Ok(json!({"ok": false, "missing": missing, "ignored": ignored}));
    }
    play_ids(rt, &confirmed, Some(shuffle)).await?;
    Ok(json!({"ok": true, "played": confirmed.len(), "missing": missing, "ignored": ignored}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ws::{Host, HostFut};
    use crate::Map;
    use serde_json::Value;
    use std::collections::HashMap;
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};

    #[derive(Clone, Debug)]
    struct RecordedCall {
        params: Value,
    }

    #[derive(Clone)]
    struct FakeHost {
        tx: UnboundedSender<RecordedCall>,
        plugins: Value,
    }

    impl FakeHost {
        fn new() -> (Self, UnboundedReceiver<RecordedCall>) {
            let (tx, rx) = mpsc::unbounded_channel();
            (Self { tx, plugins: Value::Null }, rx)
        }

        fn with_plugins(plugins: Value) -> (Self, UnboundedReceiver<RecordedCall>) {
            let (tx, rx) = mpsc::unbounded_channel();
            (Self { tx, plugins }, rx)
        }
    }

    impl Host for FakeHost {
        fn call<'a>(&'a self, method: &'a str, params: Value, _timeout: Duration) -> HostFut<'a> {
            if method == "plugins.list" {
                let plugins = self.plugins.clone();
                return Box::pin(async move { Ok(plugins) });
            }
            let _ = self.tx.send(RecordedCall { params });
            Box::pin(async { Ok(json!({"ok": true, "result": Value::Null})) })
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
            "soulbeet-tools-test-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn creds(token: &str) -> Creds {
        Creds {
            auth_token: token.into(),
            renewal_secret: None,
            username: "owner".into(),
            user_id: "u-1".into(),
            exp_at: 0,
            password: None,
        }
    }

    fn map(v: Value) -> Map<String, Value> {
        v.as_object().cloned().unwrap_or_default()
    }

    fn make_rt(url: &str, settings: Value, host: FakeHost) -> Runtime {
        let rt = Runtime::new(temp_dir(), &map(settings), Arc::new(host));
        {
            let mut tokens = rt.tokens.lock().unwrap();
            tokens.default = Some(creds("tok-1"));
        }
        if !url.is_empty() {
            rt.api.set_urls(url, "");
        }
        rt
    }

    fn tool_call(name: &str, args: Value) -> Value {
        json!({"name": name, "arguments": args})
    }

    fn plugin_calls(rx: &mut UnboundedReceiver<RecordedCall>) -> Vec<RecordedCall> {
        let mut calls = Vec::new();
        while let Ok(call) = rx.try_recv() {
            calls.push(call);
        }
        calls
    }

    fn creds_for(token: &str, username: &str) -> Creds {
        Creds {
            auth_token: token.into(),
            renewal_secret: None,
            username: username.into(),
            user_id: format!("u-{username}"),
            exp_at: 0,
            password: None,
        }
    }

    fn payload_bootstrap_body(req: &Recorded) -> String {
        let host = req.headers.get("host").cloned().unwrap_or_default();
        let auth = req.headers.get("authorization").map(String::as_str).unwrap_or("");
        let who = match auth {
            "Bearer tok-owner" => "owner",
            "Bearer tok-alice" => "alice",
            "Bearer tok-1" => "owner",
            _ => "unknown",
        };
        format!(
            r#"{{"navidrome":{{"base_url":"http://{host}/nd-{who}","username":"nd-{who}","subsonic_salt":"salt-{who}","subsonic_token":"tok-{who}","api_version":"1.16.1","client_name":"Soulbeet"}}}}"#
        )
    }

    #[tokio::test]
    async fn soulbeet_creds_tool_returns_payload() {
        let srv = MockServer::start(|req| match req.path.as_str() {
            "/api/client/bootstrap" => (200, vec![], payload_bootstrap_body(req)),
            _ => (404, vec![], "not found".into()),
        })
        .await;
        let (host, mut rx) = FakeHost::new();
        let rt = make_rt(&srv.url, json!({}), host);
        {
            let mut tokens = rt.tokens.lock().unwrap();
            tokens.default = Some(creds_for("tok-owner", "owner"));
            tokens.bound.insert("vp-alice".into(), creds_for("tok-alice", "alice"));
            *rt.speaker.lock().unwrap() = Some("vp-alice".into());
        }
        let payload = handle(
            &rt,
            json!({"name": "soulbeet_creds", "arguments": {}, "caller": "soulbeet-navidrome"}),
        )
        .await
        .unwrap();
        assert_eq!(payload["proto"], 1);
        assert_eq!(payload["default"]["username"], "nd-owner");
        assert_eq!(payload["default"]["base_url"], format!("{}/nd-owner", srv.url));
        assert_eq!(payload["default"]["salt"], "salt-owner");
        assert_eq!(payload["default"]["token"], "tok-owner");
        assert_eq!(payload["default"]["api_version"], "1.16.1");
        assert_eq!(payload["default"]["client_name"], "Soulbeet");
        assert_eq!(payload["speakers"]["vp-alice"]["username"], "nd-alice");
        assert_eq!(payload["speakers"]["vp-alice"]["salt"], "salt-alice");
        assert_eq!(payload["speakers"]["vp-alice"]["token"], "tok-alice");
        assert_eq!(payload["current"], "vp-alice");
        assert!(
            plugin_calls(&mut rx).is_empty(),
            "soulbeet_creds не должен звать другие плагины"
        );
        let reqs = srv.requests();
        let auths: Vec<Option<&str>> = reqs
            .iter()
            .map(|r| r.headers.get("authorization").map(String::as_str))
            .collect();
        assert!(auths.contains(&Some("Bearer tok-owner")), "default под владельцем: {auths:?}");
        assert!(auths.contains(&Some("Bearer tok-alice")), "спикер под привязкой: {auths:?}");
    }

    #[tokio::test]
    async fn station_account_default_is_owner_when_unset() {
        let srv = MockServer::start(|req| match req.path.as_str() {
            "/api/client/bootstrap" => (200, vec![], payload_bootstrap_body(req)),
            _ => (404, vec![], "not found".into()),
        })
        .await;
        let (host, _rx) = FakeHost::new();
        let rt = make_rt(&srv.url, json!({}), host);
        {
            let mut tokens = rt.tokens.lock().unwrap();
            tokens.default = Some(creds_for("tok-owner", "owner"));
            tokens.bound.insert("vp-alice".into(), creds_for("tok-alice", "alice"));
        }
        let payload = handle(
            &rt,
            json!({"name": "soulbeet_creds", "arguments": {}, "caller": "soulbeet-navidrome"}),
        )
        .await
        .unwrap();
        assert_eq!(payload["default"]["username"], "nd-owner", "без настройки дефолт — владелец");
        let reqs = srv.requests();
        let first = reqs
            .iter()
            .find(|r| r.headers.get("authorization").map(String::as_str) == Some("Bearer tok-owner"))
            .expect("bootstrap под токеном владельца");
        assert_eq!(first.path, "/api/client/bootstrap");
        assert!(
            reqs.iter().any(|r| r.headers.get("authorization").map(String::as_str) == Some("Bearer tok-alice")),
            "привязка тоже получает свои креды"
        );
    }

    #[tokio::test]
    async fn soulbeet_wave_tool() {
        let srv = MockServer::start(|req| match req.path.as_str() {
            "/api/vibe/preview" => {
                if req.headers.get("authorization").map(String::as_str) == Some("Bearer tok-alice") {
                    (
                        200,
                        vec![],
                        r#"{"matching_count":2,"generated_title":"Волна","tracks":[{"song_id":"s1","owned":true},{"song_id":"s2","owned":true}]}"#.into(),
                    )
                } else {
                    (401, vec![], "wrong token".into())
                }
            }
            _ => (404, vec![], "not found".into()),
        })
        .await;
        let (host, mut rx) = FakeHost::new();
        let rt = make_rt(&srv.url, json!({}), host);
        {
            let mut tokens = rt.tokens.lock().unwrap();
            tokens.bound.insert("vp-alice".into(), creds_for("tok-alice", "alice"));
            *rt.speaker.lock().unwrap() = Some("vp-alice".into());
        }
        let reply = handle(
            &rt,
            json!({"name": "soulbeet_wave", "arguments": {}, "caller": "soulbeet-navidrome"}),
        )
        .await
        .unwrap();
        assert_eq!(reply["ids"], json!(["s1", "s2"]), "все треки уже в библиотеке");

        let reqs = srv.requests();
        assert_eq!(reqs.len(), 1);
        assert_eq!(reqs[0].path, "/api/vibe/preview");
        assert_eq!(reqs[0].headers.get("authorization").map(String::as_str), Some("Bearer tok-alice"));
        let body: Value = serde_json::from_str(&reqs[0].body).unwrap();
        assert_eq!(body["req"]["limit"], 50);
        assert!(plugin_calls(&mut rx).is_empty(), "волна только возвращает ids");
    }

    #[tokio::test]
    async fn internal_tools_require_player_caller() {
        let srv = MockServer::start(|_| {
            (
                200,
                vec![],
                r#"{"navidrome":{"base_url":"http://nd","username":"nd","subsonic_salt":"s","subsonic_token":"tok-secret","api_version":"1.16.1","client_name":"Soulbeet"},"matching_count":1,"tracks":[{"song_id":"s1","owned":true}]}"#.into(),
            )
        })
        .await;
        let (host, mut rx) = FakeHost::new();
        let rt = make_rt(&srv.url, json!({}), host);
        {
            let mut tokens = rt.tokens.lock().unwrap();
            tokens.default = Some(creds_for("tok-owner", "owner"));
            tokens.bound.insert("vp-alice".into(), creds_for("tok-alice", "alice"));
            *rt.speaker.lock().unwrap() = Some("vp-alice".into());
        }
        let callers = [
            json!({"name": "soulbeet_creds", "arguments": {}}),
            json!({"name": "soulbeet_creds", "arguments": {}, "caller": "other-plugin"}),
            json!({"name": "soulbeet_wave", "arguments": {}}),
            json!({"name": "soulbeet_wave", "arguments": {}, "caller": "other-plugin"}),
            json!({"name": "soulbeet_creds", "arguments": {}, "caller": ""}),
        ];
        for params in callers {
            let name = params["name"].clone();
            let err = handle(&rt, params).await.unwrap_err();
            assert!(
                err.contains("только плагину soulbeet-navidrome"),
                "{name}: {err}"
            );
            assert!(!err.contains("tok-") && !err.contains("salt"), "секрет в ошибке: {err}");
        }
        assert!(srv.requests().is_empty(), "без легального caller в сеть не ходим");
        assert!(plugin_calls(&mut rx).is_empty());
    }

    #[tokio::test]
    async fn peer_missing_hint() {
        let srv = MockServer::start(|_| (500, vec![], "не должен вызываться".into())).await;
        let (host, _rx) = FakeHost::with_plugins(json!([
            {"id": "soulbeet-other", "name": "Другой", "version": "1.0.0", "tools": [{"name": "x"}]}
        ]));
        let rt = make_rt(
            &srv.url,
            json!({"on_missing": "always", "while_downloading": "silent", "smart_playlist_enabled": true}),
            host,
        );
        for (name, args) in [
            ("soulbeet_order", json!({"artist": "Кино", "title": "Группа крови", "user_confirmed": true})),
            ("mood_session", json!({})),
            ("soulbeet_smart_playlist", json!({"tracks": [{"artist": "Кино", "title": "Группа крови"}]})),
        ] {
            let reply = handle(&rt, tool_call(name, args)).await.unwrap();
            assert_eq!(reply["ok"], false, "{name}: {reply}");
            let hint = reply["hint"].as_str().unwrap_or("").to_lowercase();
            assert!(hint.contains("установи плеер soulbeet-navidrome"), "{name}: {reply}");
        }
        assert!(srv.requests().is_empty(), "без плеера не ходим в сеть");
    }

    #[tokio::test]
    async fn order_rejects_placeholder_title_and_artist() {
        let srv = MockServer::start(|_| (500, vec![], "должен не вызываться".into())).await;
        let (host, _rx) = FakeHost::new();
        let rt = make_rt(&srv.url, json!({"on_missing": "always", "while_downloading": "similar"}), host);
        for args in [
            json!({"artist": "Михаил Круг", "title": "unknown", "user_confirmed": true}),
            json!({"artist": "неизвестно", "title": "По кочкам", "user_confirmed": true}),
        ] {
            let reply = handle(&rt, tool_call("soulbeet_order", args)).await.unwrap();
            assert_eq!(reply["ok"], false);
            assert_eq!(
                reply["hint"],
                "Уточни у пользователя исполнителя и точное название трека; не передавай unknown или «неизвестно»"
            );
        }
        assert!(srv.requests().is_empty());
        assert!(rt.orders.is_empty());
    }

    #[tokio::test]
    async fn order_ask_unconfirmed_refuses_with_hint_and_no_api_call() {
        let srv = MockServer::start(|_| (500, vec![], "должен не вызываться".into())).await;
        let (host, mut rx) = FakeHost::new();
        let rt = make_rt(&srv.url, json!({"on_missing": "ask", "while_downloading": "similar"}), host);
        let reply = handle(
            &rt,
            tool_call("soulbeet_order", json!({"artist": "Кино", "title": "Группа крови", "user_confirmed": false})),
        )
        .await
        .unwrap();
        assert_eq!(reply["ok"], false);
        assert_eq!(
            reply["hint"],
            "Спроси пользователя, скачать ли этот трек с Soulseek; после «да» вызови soulbeet_order с user_confirmed=true"
        );
        assert!(srv.requests().is_empty(), "в режиме ask без подтверждения нельзя звать Soulbeet");
        assert!(plugin_calls(&mut rx).is_empty());
        assert!(rt.orders.is_empty());
    }

    #[tokio::test]
    async fn order_confirmed_registers_order_and_starts_similar() {
        let srv = MockServer::start(|req| match req.path.as_str() {
            "/api/acquire-and-play" => (
                200,
                vec![],
                r#"{"request_id":"req-1","status":{"kind":"started","batch_id":"b","job_id":"j","backend_ids":[]}}"#.into(),
            ),
            "/api/client/bootstrap" => {
                let host = req.headers.get("host").cloned().unwrap_or_default();
                (
                    200,
                    vec![],
                    format!(
                        r#"{{"navidrome":{{"base_url":"http://{host}","username":"nd","subsonic_salt":"s4lt","subsonic_token":"tok","api_version":"1.16.1","client_name":"Soulbeet"}}}}"#
                    ),
                )
            }
            p if p.starts_with("/rest/search3?") => {
                let songs: Vec<Value> = (1..=20)
                    .map(|i| json!({"id": format!("sim-{i}"), "title": format!("T{i}"), "artist": "Кино"}))
                    .collect();
                (200, vec![], json!({"subsonic-response":{"status":"ok","searchResult3":{"song":songs}}}).to_string())
            }
            _ => (404, vec![], "not found".into()),
        })
        .await;
        let (host, mut rx) = FakeHost::new();
        let rt = make_rt(&srv.url, json!({"on_missing": "ask", "while_downloading": "similar"}), host);
        let reply = handle(
            &rt,
            tool_call("soulbeet_order", json!({"artist": "Кино", "title": "Группа крови", "user_confirmed": true})),
        )
        .await
        .unwrap();
        assert_eq!(reply["ok"], true);
        assert_eq!(reply["request_id"], "req-1");
        assert_eq!(reply["similar_started"], true);
        assert_eq!(reply["instruction"], "скажи, что скачиваешь и уже включил похожее");

        let order = rt.orders.get("req-1").expect("заказ в реестре");
        assert_eq!(order.artist, "Кино");
        assert_eq!(order.title, "Группа крови");
        assert!(order.similar_started);

        let calls = plugin_calls(&mut rx);
        let play = calls
            .iter()
            .find(|c| c.params["tool"] == "play_ids")
            .expect("play_ids для похожего");
        let ids = play.params["arguments"]["ids"].as_array().unwrap();
        assert_eq!(ids.len(), 15);
        assert_eq!(ids[0], "sim-1");
        assert_eq!(ids[14], "sim-15");

        let reqs = srv.requests();
        let acquire = reqs
            .iter()
            .find(|r| r.path == "/api/acquire-and-play")
            .expect("запрос acquire_and_play");
        assert_eq!(acquire.headers.get("authorization").map(String::as_str), Some("Bearer tok-1"));
        assert!(!acquire.headers.contains_key("cookie"), "cookie не должен отправляться");
    }

    #[tokio::test]
    async fn order_similar_failure_still_registers_without_similar_started() {
        let srv = MockServer::start(|req| match req.path.as_str() {
            "/api/acquire-and-play" => (
                200,
                vec![],
                r#"{"request_id":"req-f","status":{"kind":"started","batch_id":"b","job_id":"j","backend_ids":[]}}"#.into(),
            ),
            "/api/client/bootstrap" => (500, vec![], "bootstrap failed".into()),
            _ => (404, vec![], "not found".into()),
        })
        .await;
        let (host, mut rx) = FakeHost::new();
        let rt = make_rt(&srv.url, json!({"on_missing": "ask", "while_downloading": "similar"}), host);
        let reply = handle(
            &rt,
            tool_call("soulbeet_order", json!({"artist": "Кино", "title": "Группа крови", "user_confirmed": true})),
        )
        .await
        .unwrap();
        assert_eq!(reply["ok"], true);
        assert_eq!(reply["request_id"], "req-f");
        assert_eq!(reply["similar_started"], false);
        assert_eq!(reply["instruction"], "скажи, что скачиваешь");
        let order = rt.orders.get("req-f").expect("заказ зарегистрирован несмотря на сбой похожего");
        assert!(!order.similar_started);
        assert!(plugin_calls(&mut rx).is_empty(), "похожее не включено");
    }

    #[tokio::test]
    async fn order_silent_registers_without_similar_and_already_owned_plays() {
        let srv = MockServer::start(|req| match req.path.as_str() {
            "/api/acquire-and-play" if req.body.contains("Owned") => (
                200,
                vec![],
                r#"{"request_id":"r0","status":{"kind":"already_owned","navidrome_song_id":"nd-7"}}"#.into(),
            ),
            "/api/acquire-and-play" => (
                200,
                vec![],
                r#"{"request_id":"req-s","status":{"kind":"started","batch_id":"b","job_id":"j","backend_ids":[]}}"#.into(),
            ),
            _ => (404, vec![], "not found".into()),
        })
        .await;
        let (host, mut rx) = FakeHost::new();
        let rt = make_rt(&srv.url, json!({"on_missing": "always", "while_downloading": "silent"}), host);

        let reply = handle(
            &rt,
            tool_call("soulbeet_order", json!({"artist": "Кино", "title": "Группа крови", "user_confirmed": false})),
        )
        .await
        .unwrap();
        assert_eq!(reply["ok"], true);
        assert_eq!(reply["similar_started"], false);
        assert_eq!(reply["instruction"], "скажи, что скачиваешь");
        let order = rt.orders.get("req-s").expect("заказ в реестре");
        assert!(!order.similar_started);
        assert!(plugin_calls(&mut rx).is_empty(), "в silent похожее не включается");

        let owned = handle(
            &rt,
            tool_call("soulbeet_order", json!({"artist": "Owned", "title": "Song", "user_confirmed": true})),
        )
        .await
        .unwrap();
        assert_eq!(owned["status"], "already_owned");
        let calls = plugin_calls(&mut rx);
        let play = calls
            .iter()
            .find(|c| c.params["tool"] == "play_ids")
            .expect("already_owned играет сразу");
        assert_eq!(play.params["arguments"]["ids"], json!(["nd-7"]));
        assert_eq!(rt.orders.len(), 1);
    }

    #[tokio::test]
    async fn mood_session_plays_preview_ids_with_shuffle() {
        let srv = MockServer::start(|req| {
            if req.path == "/api/vibe/preview" {
                (
                    200,
                    vec![],
                    r#"{"matching_count":37,"generated_title":"Ночной фокус","tracks":[{"song_id":"s1","owned":true},{"song_id":"s2","owned":true}]}"#.into(),
                )
            } else {
                (404, vec![], "not found".into())
            }
        })
        .await;
        let (host, mut rx) = FakeHost::new();
        let rt = make_rt(&srv.url, json!({}), host);
        let reply = handle(
            &rt,
            tool_call(
                "mood_session",
                json!({"energy_max": 0.4, "feels": ["late_night"], "rotation": "all_library"}),
            ),
        )
        .await
        .unwrap();
        assert_eq!(reply["ok"], true);
        assert_eq!(reply["count"], 2);
        assert_eq!(reply["title"], "Ночной фокус");

        let calls = plugin_calls(&mut rx);
        let play = calls
            .iter()
            .find(|c| c.params["tool"] == "play_ids")
            .expect("play_ids из mood_session");
        assert_eq!(play.params["arguments"]["ids"], json!(["s1", "s2"]));
        assert_eq!(play.params["arguments"]["shuffle"], true);

        let reqs = srv.requests();
        let body: Value = serde_json::from_str(&reqs[0].body).unwrap();
        assert_eq!(body["req"]["limit"], 50);
        assert_eq!(body["req"]["filter"]["energy_max"], 0.4);
        assert_eq!(body["req"]["filter"]["feels"], json!(["late_night"]));
        assert_eq!(body["req"]["filter"]["rotation"], "all_library");
    }

    #[tokio::test]
    async fn smart_playlist_plays_found_and_lists_misses() {
        let srv = MockServer::start(|req| match req.path.as_str() {
            "/api/client/bootstrap" => {
                let host = req.headers.get("host").cloned().unwrap_or_default();
                (
                    200,
                    vec![],
                    format!(
                        r#"{{"navidrome":{{"base_url":"http://{host}","username":"nd","subsonic_salt":"s4lt","subsonic_token":"tok","api_version":"1.16.1","client_name":"Soulbeet"}}}}"#
                    ),
                )
            }
            p if p.starts_with("/rest/search3?") && p.contains("Missing") => (
                200,
                vec![],
                r#"{"subsonic-response":{"status":"ok","search3Result":{"song":[]}}}"#.into(),
            ),
            p if p.starts_with("/rest/search3?") && p.contains("One") => (
                200,
                vec![],
                r#"{"subsonic-response":{"status":"ok","search3Result":{"song":[{"id":"t1","title":"One","artist":"Artist A"}]}}}"#.into(),
            ),
            p if p.starts_with("/rest/search3?") && p.contains("Two") => (
                200,
                vec![],
                r#"{"subsonic-response":{"status":"ok","search3Result":{"song":[{"id":"t2","title":"Two","artist":"Artist B"}]}}}"#.into(),
            ),
            _ => (404, vec![], "not found".into()),
        })
        .await;
        let (host, mut rx) = FakeHost::new();
        let rt = make_rt(
            &srv.url,
            json!({"smart_playlist_enabled": true, "smart_playlist_length": 15}),
            host,
        );
        let reply = handle(
            &rt,
            tool_call(
                "soulbeet_smart_playlist",
                json!({"tracks": [
                    {"artist": "Artist A", "title": "One"},
                    {"artist": "Artist B", "title": "Two"},
                    {"artist": "Nobody", "title": "Missing"}
                ]}),
            ),
        )
        .await
        .unwrap();
        assert_eq!(reply["ok"], true);
        assert_eq!(reply["played"], 2);
        assert_eq!(reply["missing"], json!([{"artist": "Nobody", "title": "Missing"}]));

        let calls = plugin_calls(&mut rx);
        let play = calls
            .iter()
            .find(|c| c.params["tool"] == "play_ids")
            .expect("play_ids для найденных");
        assert_eq!(play.params["arguments"]["ids"], json!(["t1", "t2"]));
        assert_eq!(play.params["arguments"]["shuffle"], true);
    }

    #[tokio::test]
    async fn smart_playlist_zero_found_leaves_queue_untouched() {
        let srv = MockServer::start(|req| match req.path.as_str() {
            "/api/client/bootstrap" => {
                let host = req.headers.get("host").cloned().unwrap_or_default();
                (
                    200,
                    vec![],
                    format!(
                        r#"{{"navidrome":{{"base_url":"http://{host}","username":"nd","subsonic_salt":"s4lt","subsonic_token":"tok","api_version":"1.16.1","client_name":"Soulbeet"}}}}"#
                    ),
                )
            }
            p if p.starts_with("/rest/search3?") => (
                200,
                vec![],
                r#"{"subsonic-response":{"status":"ok","search3Result":{"song":[]}}}"#.into(),
            ),
            _ => (404, vec![], "not found".into()),
        })
        .await;
        let (host, mut rx) = FakeHost::new();
        let rt = make_rt(&srv.url, json!({"smart_playlist_enabled": true}), host);
        let reply = handle(
            &rt,
            tool_call(
                "soulbeet_smart_playlist",
                json!({"tracks": [{"artist": "Кино", "title": "Нет"}, {"artist": "Ария", "title": "Тоже нет"}]}),
            ),
        )
        .await
        .unwrap();
        assert_eq!(reply["ok"], false);
        assert_eq!(reply["missing"].as_array().unwrap().len(), 2);
        let calls = plugin_calls(&mut rx);
        assert!(!calls.iter().any(|c| c.params["tool"] == "play_ids"));
        assert!(!calls.iter().any(|c| c.params["tool"] == "enqueue_ids"));
    }

    #[tokio::test]
    async fn smart_playlist_truncation_ignored_and_empty_track_is_miss_without_search() {
        let srv = MockServer::start(|req| match req.path.as_str() {
            "/api/client/bootstrap" => {
                let host = req.headers.get("host").cloned().unwrap_or_default();
                (
                    200,
                    vec![],
                    format!(
                        r#"{{"navidrome":{{"base_url":"http://{host}","username":"nd","subsonic_salt":"s4lt","subsonic_token":"tok","api_version":"1.16.1","client_name":"Soulbeet"}}}}"#
                    ),
                )
            }
            p if p.starts_with("/rest/search3?") => (
                200,
                vec![],
                r#"{"subsonic-response":{"status":"ok","search3Result":{"song":[{"id":"t1","title":"One","artist":"Artist A"}]}}}"#.into(),
            ),
            _ => (500, vec![], "unexpected".into()),
        })
        .await;
        let (host, mut rx) = FakeHost::new();
        let rt = make_rt(
            &srv.url,
            json!({"smart_playlist_enabled": true, "smart_playlist_length": 2}),
            host,
        );
        let reply = handle(
            &rt,
            tool_call(
                "soulbeet_smart_playlist",
                json!({"tracks": [
                    {"artist": "Artist A", "title": "One"},
                    {"artist": "", "title": ""},
                    {"artist": "Artist B", "title": "Two"}
                ]}),
            ),
        )
        .await
        .unwrap();
        assert_eq!(reply["ok"], true);
        assert_eq!(reply["played"], 1);
        assert_eq!(reply["missing"], json!([{"artist": "", "title": ""}]));
        assert_eq!(reply["ignored"], json!([{"artist": "Artist B", "title": "Two"}]));
        let search_requests = srv
            .requests()
            .iter()
            .filter(|r| r.path.starts_with("/rest/search3?"))
            .count();
        assert_eq!(search_requests, 1, "пустой трек не должен искать в Navidrome");
        let calls = plugin_calls(&mut rx);
        let play = calls
            .iter()
            .find(|c| c.params["tool"] == "play_ids")
            .expect("play_ids");
        assert_eq!(play.params["arguments"]["ids"], json!(["t1"]));
    }

    #[tokio::test]
    async fn smart_playlist_disabled_refuses_without_api_calls() {
        let srv = MockServer::start(|_| (500, vec![], "должен не вызываться".into())).await;
        let (host, mut rx) = FakeHost::new();
        let rt = make_rt(&srv.url, json!({"smart_playlist_enabled": false}), host);
        let reply = handle(
            &rt,
            tool_call("soulbeet_smart_playlist", json!({"tracks": [{"artist": "A", "title": "B"}]})),
        )
        .await
        .unwrap();
        assert_eq!(reply["ok"], false);
        assert!(reply["hint"].as_str().is_some());
        assert!(srv.requests().is_empty());
        assert!(plugin_calls(&mut rx).is_empty());
    }

    #[tokio::test]
    async fn downloads_status_merges_orders_and_import_jobs() {
        let srv = MockServer::start(|req| {
            if req.path == "/api/playlists/import/jobs" {
                (200, vec![], r#"[{"id":"job-1","status":"running"}]"#.into())
            } else {
                (404, vec![], "not found".into())
            }
        })
        .await;
        let (host, _rx) = FakeHost::new();
        let rt = make_rt(&srv.url, json!({}), host);
        rt.orders.insert(
            "req-1".into(),
            Order {
                artist: "Кино".into(),
                title: "Группа крови".into(),
                speaker_user_id: None,
                similar_started: false,
                stage: "acquiring".into(),
            },
        );
        let reply = handle(&rt, tool_call("downloads_status", json!({}))).await.unwrap();
        assert_eq!(reply["ok"], true);
        assert_eq!(reply["orders"].as_array().unwrap().len(), 1);
        assert_eq!(reply["orders"][0]["request_id"], "req-1");
        assert_eq!(reply["orders"][0]["artist"], "Кино");
        assert_eq!(reply["import_jobs"][0]["id"], "job-1");
    }

    #[tokio::test]
    async fn import_playlist_commits_preview_and_counts_outcomes() {
        let srv = MockServer::start(|req| match req.path.as_str() {
            "/api/playlists/import/preview" => (
                200,
                vec![],
                r#"{"platform":"spotify","title":"Мой плейлист","tracks":[{"artist":"A","title":"One","match_status":"in_library"}]}"#.into(),
            ),
            "/api/playlists/import/commit" => (
                200,
                vec![],
                r#"{"playlist_id":"pl-1","queued_for_download":1,"outcomes":[{"status":"in_library"},{"status":"queued"},{"status":"refused"}]}"#.into(),
            ),
            _ => (404, vec![], "not found".into()),
        })
        .await;
        let (host, _rx) = FakeHost::new();
        let rt = make_rt(&srv.url, json!({}), host);
        let reply = handle(&rt, tool_call("import_playlist", json!({"url": "https://open.spotify.com/playlist/x"})))
            .await
            .unwrap();
        assert_eq!(reply["ok"], true);
        assert_eq!(reply["name"], "Мой плейлист");
        assert_eq!(reply["playlist_id"], "pl-1");
        assert_eq!(reply["in_library"], 1);
        assert_eq!(reply["queued"], 1);
        assert_eq!(reply["refused"], 1);
    }
}
