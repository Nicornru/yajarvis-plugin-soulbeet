//! Панельные действия (кнопки карточки плагина) и виджеты главной страницы.
//! Действия отвечают `{message}` / `{prompt}` по контракту ядра (card.rs); ошибки
//! возвращаем сообщением, потому что ядро маскирует runtime-ошибки. Секреты
//! (коды привязки, пароли, токены) не попадают ни в сообщения, ни в логи.
use crate::api::{ApiError, SoulbeetClient};
use crate::events;
use crate::state::{save_json_atomic, Creds};
use crate::{Runtime, Value};
use reqwest::Method;
use serde::Deserialize;
use serde_json::json;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

/// Ядро ждёт ответ panel.action 21 с; оставляем запас на сериализацию/ответ.
const ACTION_TIMEOUT: Duration = Duration::from_secs(19);
/// Виджет должен ответить за 10 с — импортные джобы спрашиваем коротко.
const RENDER_API_TIMEOUT: Duration = Duration::from_secs(3);
const STATUS_API_TIMEOUT: Duration = Duration::from_secs(8);
const MAX_BLOCKS: usize = 12;
const MAX_OPTIONS: usize = 100;

#[derive(Clone)]
enum Pending {
    Import { creds: Creds, speaker_id: Option<String>, name: String, tracks: Value },
    Bind { user_id: String, user_name: String, login: Option<String> },
}

#[derive(Clone)]
struct LibraryStat {
    count: u64,
    title: Option<String>,
}

/// Состояние панели в памяти процесса: незавершённые шаги визардов и кэш статистики.
#[derive(Default)]
pub struct Panel {
    pending: Mutex<HashMap<String, Pending>>,
    library: Mutex<Option<LibraryStat>>,
}

impl Panel {
    fn set_pending(&self, action: &str, pending: Pending) {
        self.pending.lock().unwrap().insert(action.to_string(), pending);
    }

    fn get_pending(&self, action: &str) -> Option<Pending> {
        self.pending.lock().unwrap().get(action).cloned()
    }

    fn take_pending(&self, action: &str) -> Option<Pending> {
        self.pending.lock().unwrap().remove(action)
    }

    fn clear_pending(&self, action: &str) {
        self.pending.lock().unwrap().remove(action);
    }

    /// Запоминает matching_count последнего vibe_preview для виджета «Библиотека».
    pub fn set_library_count(&self, count: u64, title: Option<String>) {
        *self.library.lock().unwrap() = Some(LibraryStat { count, title });
    }
}

pub async fn action(rt: &Runtime, params: Value) -> Result<Value, String> {
    let raw_action = params.get("action").and_then(Value::as_str).unwrap_or("");
    let step = params.get("step").and_then(Value::as_str).unwrap_or("");
    let value = params.get("value").and_then(Value::as_str).unwrap_or("");
    let Some(action) = canonical_action(raw_action) else {
        return Err("неизвестное действие".into());
    };
    match action {
        "check-connection" => Ok(msg(&check_connection(rt).await)),
        "downloads-status" => Ok(msg(&downloads_status(rt).await)),
        "import-playlist" => Ok(import_playlist(rt, step, value).await),
        "bind-user" => Ok(bind_user(rt, step, value).await),
        "list-bindings" => Ok(list_bindings(rt)),
        "unbind-user" => Ok(unbind_user(rt, step, value)),
        _ => Err("неизвестное действие".into()),
    }
}

/// В манифесте id действий только через дефис (valid_id ядра), но принимаем и подчёркивания.
fn canonical_action(action: &str) -> Option<&'static str> {
    match action {
        "check-connection" | "check_connection" => Some("check-connection"),
        "downloads-status" | "downloads_status" => Some("downloads-status"),
        "import-playlist" | "import_playlist" => Some("import-playlist"),
        "bind-user" | "bind_user" => Some("bind-user"),
        "list-bindings" | "list_bindings" => Some("list-bindings"),
        "unbind-user" | "unbind_user" => Some("unbind-user"),
        _ => None,
    }
}

fn clip_chars(s: &str, n: usize) -> String {
    s.chars().take(n).collect()
}

/// Сообщение панели: ядро требует непустое и ≤500 знаков.
fn clip_msg(s: &str) -> String {
    if s.chars().count() <= 500 {
        s.to_string()
    } else {
        let mut out: String = s.chars().take(499).collect();
        out.push('…');
        out
    }
}

fn msg(text: &str) -> Value {
    let text = if text.trim().is_empty() { "Готово" } else { text };
    json!({"message": clip_msg(text)})
}

fn prompt(step: &str, kind: &str, label: &str, options: Option<Vec<Value>>, message: &str) -> Value {
    let mut p = json!({
        "step": step,
        "type": kind,
        "label": clip_chars(label, 120),
    });
    if let Some(options) = options {
        p["options"] = Value::Array(options);
    }
    let mut reply = json!({"prompt": p});
    if !message.trim().is_empty() {
        reply["message"] = json!(clip_msg(message));
    }
    reply
}

fn one_line(s: &str, max: usize) -> String {
    clip_chars(&s.replace(['\n', '\r', '\t'], " ").trim().to_string(), max)
}

fn scrub(text: &str, secrets: &[&str]) -> String {
    let mut out = text.to_string();
    for s in secrets {
        if !s.is_empty() {
            out = out.replace(s, "[redacted]");
        }
    }
    out
}

fn nonempty_opt(v: &Option<String>) -> Option<String> {
    v.as_deref().map(str::trim).filter(|s| !s.is_empty()).map(str::to_string)
}

// ───────────────────────────── check-connection ─────────────────────────────

async fn check_connection(rt: &Runtime) -> String {
    match tokio::time::timeout(ACTION_TIMEOUT, check_connection_inner(rt)).await {
        Ok(text) => text,
        Err(_) => "Проверка соединения не удалась: Soulbeet не ответил вовремя".into(),
    }
}

async fn check_connection_inner(rt: &Runtime) -> String {
    let api: &SoulbeetClient = &rt.api;
    let existing = rt.tokens.lock().unwrap().default.clone();
    let had_token = existing.is_some();
    let mut creds: Option<Creds> = None;
    if let Some(c) = existing {
        match api.call(&c, Method::GET, "/api/auth/me", None).await {
            Ok(Value::Object(_)) => creds = Some(c),
            Ok(_) | Err(ApiError::Auth { .. }) | Err(ApiError::Relogin { .. }) => {}
            Err(e) => return format!("Проверка соединения не удалась: {e}"),
        }
    }
    let mut note = String::new();
    let creds = match creds {
        Some(c) => c,
        None => {
            let (username, password) = {
                let cfg = rt.cfg.read().unwrap();
                (nonempty_opt(&cfg.username), nonempty_opt(&cfg.password))
            };
            let fresh = if let (Some(u), Some(p)) = (username, password) {
                match api.login(&u, &p).await {
                    Ok(mut c) => {
                        c.password = Some(p);
                        Ok(c)
                    }
                    Err(e) => Err(scrub(&e.to_string(), &[&p])),
                }
            } else {
                return if had_token {
                    "Проверка соединения не удалась: токен Soulbeet недействителен (401), а логин/пароль в настройках не заданы".into()
                } else {
                    "Soulbeet не привязан: нет токена, а логин/пароль в настройках не заданы".into()
                };
            };
            let c = match fresh {
                Ok(c) => c,
                Err(text) => return format!("Проверка соединения не удалась: {text}"),
            };
            match api.call(&c, Method::GET, "/api/auth/me", None).await {
                Ok(Value::Object(_)) => {}
                Ok(_) => return "Проверка соединения не удалась: Soulbeet не подтвердил вход (/api/auth/me)".into(),
                Err(e) => return format!("Проверка соединения не удалась: {e}"),
            }
            {
                let mut tokens = rt.tokens.lock().unwrap();
                tokens.default = Some(c.clone());
                if let Err(e) = save_json_atomic(&rt.dir.join("tokens.json"), &*tokens) {
                    log!("panel: токен по умолчанию не сохранён: {e}");
                    note = " (токен не сохранён на диск)".into();
                }
            }
            c
        }
    };
    let base = match api.bootstrap(&creds).await {
        Ok(sub) => {
            let who = if creds.username.trim().is_empty() {
                "аккаунт Soulbeet".to_string()
            } else {
                format!("аккаунт {}", one_line(&creds.username, 60))
            };
            let nd = if sub.base_url.trim().is_empty() {
                "Navidrome доступен".to_string()
            } else {
                format!("Navidrome {}", one_line(&sub.base_url, 120))
            };
            format!("Соединение с Soulbeet работает: {who}, {nd}.{note}")
        }
        Err(e) => format!("Соединение с Soulbeet есть, но bootstrap не удался: {e}"),
    };
    format!("{base}{}", panel_warnings(rt).await)
}

fn station_account_unset_with_bindings(rt: &Runtime) -> bool {
    let unset = rt
        .cfg
        .read()
        .unwrap()
        .station_account
        .as_deref()
        .map(str::trim)
        .unwrap_or("")
        .is_empty();
    unset && !rt.tokens.lock().unwrap().bound.is_empty()
}

async fn panel_warnings(rt: &Runtime) -> String {
    let mut warnings = Vec::new();
    if station_account_unset_with_bindings(rt) {
        warnings.push("выбери аккаунт станции в настройках Soulbeet".to_string());
    }
    if crate::ws::peer_installed(&*rt.host).await == Some(false) {
        warnings.push("установи плеер soulbeet-navidrome".to_string());
    }
    if warnings.is_empty() {
        String::new()
    } else {
        format!(" Внимание: {}.", warnings.join("; "))
    }
}

// ───────────────────────────── downloads-status ─────────────────────────────

async fn downloads_status(rt: &Runtime) -> String {
    let mut lines: Vec<String> = Vec::new();
    let orders = rt.orders.snapshot();
    if orders.is_empty() {
        lines.push("Активных заказов нет.".into());
    } else {
        lines.push(format!("Заказы ({}):", orders.len()));
        for (request_id, order) in orders.iter().take(10) {
            let label = track_label(&order.artist, &order.title, request_id);
            lines.push(format!("• {} — {}", one_line(&label, 80), stage_ru(&order.stage)));
        }
    }
    match events::current_token(rt) {
        Ok(cur) => match tokio::time::timeout(STATUS_API_TIMEOUT, rt.api.import_jobs(&cur.creds)).await {
            Ok(Ok(jobs)) => {
                let arr = jobs.as_array().cloned().unwrap_or_default();
                if arr.is_empty() {
                    lines.push("Импорт плейлистов: джобов нет.".into());
                } else {
                    let active = arr.iter().filter(|j| is_active_status(&job_status(j))).count();
                    lines.push(format!("Импорт плейлистов: всего {}, активных {}.", arr.len(), active));
                    for job in arr.iter().take(5) {
                        lines.push(job_line(job));
                    }
                }
            }
            Ok(Err(e)) => {
                log!("panel: статус загрузок: import_jobs недоступен: {}", cur.api_error(e));
                lines.push("Импорт плейлистов: недоступно (Soulbeet не ответил).".into());
            }
            Err(_) => lines.push("Импорт плейлистов: недоступно (таймаут).".into()),
        },
        Err(_) => lines.push("Импорт плейлистов: нет доступа (Soulbeet не привязан).".into()),
    }
    clip_msg(&lines.join("\n"))
}

fn stage_ru(stage: &str) -> &'static str {
    match stage {
        "acquiring" => "поиск и загрузка",
        "importing" => "импорт",
        "indexing" => "индексация",
        "" => "в очереди",
        _ => "в работе",
    }
}

fn track_label(artist: &str, title: &str, fallback: &str) -> String {
    match (artist.trim().is_empty(), title.trim().is_empty()) {
        (false, false) => format!("{} — {}", artist.trim(), title.trim()),
        (false, true) => artist.trim().to_string(),
        (true, false) => title.trim().to_string(),
        (true, true) => fallback.to_string(),
    }
}

// ───────────────────────────── import-playlist ─────────────────────────────

async fn import_playlist(rt: &Runtime, step: &str, value: &str) -> Value {
    const KEY: &str = "import-playlist";
    match step {
        "" => {
            rt.panel.clear_pending(KEY);
            prompt("url", "text", "Ссылка на плейлист", None, "")
        }
        "url" => {
            rt.panel.clear_pending(KEY);
            let url = value.trim();
            if !(url.starts_with("http://") || url.starts_with("https://")) {
                return prompt(
                    "url",
                    "text",
                    "Ссылка на плейлист",
                    None,
                    "Нужна ссылка, начинающаяся с http:// или https://",
                );
            }
            let cur = match events::current_token(rt) {
                Ok(cur) => cur,
                Err(e) => return msg(&e),
            };
            let preview = match tokio::time::timeout(
                ACTION_TIMEOUT,
                rt.api.playlist_import_preview(&cur.creds, url),
            )
            .await
            {
                Ok(Ok(v)) => v,
                Ok(Err(e)) => return msg(&format!("Не удалось прочитать плейлист: {}", cur.api_error(e))),
                Err(_) => return msg("Soulbeet не ответил вовремя — попробуйте позже"),
            };
            let tracks = preview.get("tracks").cloned().unwrap_or(Value::Null);
            if tracks.as_array().is_none_or(Vec::is_empty) {
                return msg("В плейлисте нет треков для импорта");
            }
            let title = preview
                .get("title")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let default_name = title.unwrap_or_else(|| "Импорт плейлиста".into());
            rt.panel.set_pending(
                KEY,
                Pending::Import {
                    creds: cur.creds,
                    speaker_id: cur.speaker_id,
                    name: default_name.clone(),
                    tracks,
                },
            );
            let label = format!("Название плейлиста (Enter — «{}»)", one_line(&default_name, 70));
            prompt("name", "text", &label, None, "")
        }
        "name" => {
            let Some(Pending::Import { creds, speaker_id, name: default_name, tracks }) = rt.panel.take_pending(KEY) else {
                return msg("Сессия импорта истекла, начните действие заново");
            };
            let given = value.trim();
            let name = if given.is_empty() {
                default_name
            } else {
                clip_chars(given, 100)
            };
            let commit = match tokio::time::timeout(
                ACTION_TIMEOUT,
                rt.api.playlist_import_commit(&creds, &name, tracks),
            )
            .await
            {
                Ok(Ok(v)) => v,
                Ok(Err(e)) => {
                    let cur = events::Current { creds, speaker_id };
                    return msg(&format!("Не удалось импортировать плейлист: {}", cur.api_error(e)));
                }
                Err(_) => return msg("Soulbeet не ответил вовремя — попробуйте позже"),
            };
            let (in_library, queued, refused) = crate::tools::import_counts(&commit);
            log!(
                "panel: импорт плейлиста завершён: в библиотеке {}, в очереди {}, отклонено {}",
                in_library,
                queued,
                refused
            );
            msg(&format!(
                "Плейлист «{}» импортирован: в библиотеке {}, в очереди загрузки {}, отклонено {}",
                one_line(&name, 80),
                in_library,
                queued,
                refused
            ))
        }
        _ => msg("Неизвестный шаг импорта, начните действие заново"),
    }
}

// ───────────────────────────── bind-user / bindings ─────────────────────────────

#[derive(Deserialize, Default, Clone)]
#[serde(default)]
struct Voiceprint {
    id: String,
    name: String,
    profile_id: String,
    disabled: bool,
}

fn find_voiceprints(dir: &Path) -> Option<PathBuf> {
    // cwd = <data_dir>/plugins/soulbeet/data → voiceprints.json лежит в <data_dir> (3 уровня выше);
    // в тестах файл может лежать прямо в каталоге данных плагина.
    dir.ancestors()
        .take(4)
        .map(|a| a.join("voiceprints.json"))
        .find(|p| p.is_file())
}

fn load_voiceprints(dir: &Path) -> Result<Vec<Voiceprint>, String> {
    let Some(path) = find_voiceprints(dir) else {
        return Err("Не найден файл голосовых пользователей voiceprints.json на станции".into());
    };
    let bytes = std::fs::read(&path).map_err(|e| format!("Не удалось прочитать voiceprints.json: {e}"))?;
    let raw: Vec<Voiceprint> =
        serde_json::from_slice(&bytes).map_err(|_| "Файл voiceprints.json повреждён или не той формы".to_string())?;
    Ok(raw
        .into_iter()
        .filter(|v| !v.disabled && !v.id.trim().is_empty() && v.id.len() <= 512)
        .collect())
}

fn voiceprint_label(v: &Voiceprint) -> String {
    let candidate = [v.name.trim(), v.profile_id.trim(), v.id.trim()]
        .into_iter()
        .find(|s| !s.is_empty())
        .unwrap_or("Пользователь");
    let label = one_line(candidate, 120);
    if label.is_empty() { "Пользователь".into() } else { label }
}

async fn bind_user(rt: &Runtime, step: &str, value: &str) -> Value {
    const KEY: &str = "bind-user";
    match step {
        "" => {
            rt.panel.clear_pending(KEY);
            let users = match load_voiceprints(&rt.dir) {
                Ok(users) => users,
                Err(e) => return msg(&e),
            };
            let mut options = Vec::new();
            let mut seen = std::collections::HashSet::new();
            for u in &users {
                if options.len() >= MAX_OPTIONS {
                    break;
                }
                if seen.insert(u.id.clone()) {
                    options.push(json!({"label": voiceprint_label(u), "value": u.id}));
                }
            }
            if options.is_empty() {
                return msg("На станции нет голосовых пользователей — добавьте голоса в разделе биометрии");
            }
            prompt("user", "select", "Голосовой пользователь станции", Some(options), "")
        }
        "user" => {
            let users = match load_voiceprints(&rt.dir) {
                Ok(users) => users,
                Err(e) => return msg(&e),
            };
            let Some(user) = users.iter().find(|u| u.id == value) else {
                rt.panel.clear_pending(KEY);
                return msg("Пользователь не найден в списке голосов, начните привязку заново");
            };
            let user_name = voiceprint_label(user);
            rt.panel.set_pending(
                KEY,
                Pending::Bind {
                    user_id: user.id.clone(),
                    user_name: user_name.clone(),
                    login: None,
                },
            );
            let label = format!("Логин Soulbeet для {}", one_line(&user_name, 60));
            prompt("login", "text", &label, None, "")
        }
        "login" => {
            let Some(Pending::Bind { user_id, user_name, .. }) = rt.panel.get_pending(KEY) else {
                return msg("Сессия привязки истекла, начните действие заново");
            };
            let label = format!("Логин Soulbeet для {}", one_line(&user_name, 60));
            let login = value.trim();
            if login.is_empty() {
                return prompt("login", "text", &label, None, "Логин не указан");
            }
            rt.panel.set_pending(
                KEY,
                Pending::Bind {
                    user_id,
                    user_name: user_name.clone(),
                    login: Some(login.to_string()),
                },
            );
            let label = format!("Пароль Soulbeet для {}", one_line(&user_name, 60));
            prompt("password", "password", &label, None, "")
        }
        "password" => {
            let Some(Pending::Bind { user_id, user_name, login }) = rt.panel.get_pending(KEY) else {
                return msg("Сессия привязки истекла, начните действие заново");
            };
            let Some(login) = login else {
                rt.panel.clear_pending(KEY);
                return msg("Сессия привязки истекла, начните действие заново");
            };
            let label = format!("Пароль Soulbeet для {}", one_line(&user_name, 60));
            let password = value.trim();
            if password.is_empty() {
                return prompt("password", "password", &label, None, "Пароль не указан");
            }
            let result = tokio::time::timeout(ACTION_TIMEOUT, rt.api.login(&login, password)).await;
            match result {
                Ok(Ok(mut creds)) => {
                    rt.panel.take_pending(KEY);
                    creds.password = Some(password.to_string());
                    let username = one_line(&creds.username, 60);
                    let user_id_resp = one_line(&creds.user_id, 40);
                    let save_res = {
                        let mut tokens = rt.tokens.lock().unwrap();
                        tokens.bound.insert(user_id.clone(), creds);
                        save_json_atomic(&rt.dir.join("tokens.json"), &*tokens)
                    };
                    log!(
                        "panel: пользователь {} привязан к аккаунту {}",
                        one_line(&user_id, 40),
                        if username.is_empty() { "—" } else { &username }
                    );
                    let who = if username.is_empty() {
                        "аккаунт Soulbeet".to_string()
                    } else {
                        format!("аккаунт Soulbeet {username}")
                    };
                    let id_part = if user_id_resp.is_empty() {
                        String::new()
                    } else {
                        format!(" (id {user_id_resp})")
                    };
                    let mut text = format!("Пользователь «{user_name}» привязан к {who}{id_part}.");
                    if let Err(e) = save_res {
                        log!("panel: привязка не сохранена на диск: {e}");
                        text.push_str(" Внимание: не удалось сохранить токен на диск.");
                    }
                    msg(&text)
                }
                Ok(Err(e)) => {
                    let text = format!("Не удалось привязать: {}", scrub(&e.to_string(), &[password]));
                    prompt("password", "password", &label, None, &text)
                }
                Err(_) => prompt(
                    "password",
                    "password",
                    &label,
                    None,
                    "Soulbeet не ответил вовремя — проверьте пароль и попробуйте снова",
                ),
            }
        }
        _ => msg("Неизвестный шаг привязки, начните действие заново"),
    }
}

fn list_bindings(rt: &Runtime) -> Value {
    let tokens = rt.tokens.lock().unwrap();
    if tokens.bound.is_empty() {
        return msg("Привязок нет.");
    }
    let names = voiceprint_names(&rt.dir);
    let mut entries: Vec<_> = tokens.bound.iter().collect();
    entries.sort_by(|a, b| a.0.cmp(b.0));
    let mut text = format!("Привязки ({}):", entries.len());
    for (vp, creds) in entries {
        let vp_label = names
            .get(vp)
            .map(|n| format!("{} «{}»", one_line(vp, 40), one_line(n, 40)))
            .unwrap_or_else(|| one_line(vp, 60));
        text.push_str(&format!(
            "\n• {}: {} (id {})",
            vp_label,
            one_line(&creds.username, 40),
            one_line(&creds.user_id, 40)
        ));
    }
    msg(&text)
}

fn voiceprint_names(dir: &Path) -> HashMap<String, String> {
    let Ok(users) = load_voiceprints(dir) else { return HashMap::new() };
    users
        .into_iter()
        .map(|u| (u.id.clone(), voiceprint_label(&u)))
        .collect()
}

fn prompt_safe_label(name: &str, username: &str, vp: &str) -> String {
    let base = if name.trim().is_empty() { vp } else { name };
    let label = if username.trim().is_empty() {
        format!("{base} ({vp})")
    } else {
        format!("{base} — {username}")
    };
    let label = one_line(&label, 120);
    if label.is_empty() { "Пользователь".into() } else { label }
}

fn unbind_user(rt: &Runtime, step: &str, value: &str) -> Value {
    match step {
        "" => {
            let names = voiceprint_names(&rt.dir);
            let mut entries: Vec<_> = {
                let tokens = rt.tokens.lock().unwrap();
                tokens.bound.iter().map(|(vp, c)| (vp.clone(), c.username.clone())).collect()
            };
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            let mut options = Vec::new();
            for (vp, username) in entries {
                if options.len() >= MAX_OPTIONS {
                    break;
                }
                if vp.is_empty() || vp.len() > 512 {
                    continue;
                }
                let label = prompt_safe_label(names.get(&vp).map(String::as_str).unwrap_or(""), &username, &vp);
                options.push(json!({"label": label, "value": vp}));
            }
            if options.is_empty() {
                return msg("Привязок нет.");
            }
            prompt("user", "select", "Какого пользователя отвязать?", Some(options), "")
        }
        "user" => {
            let names = voiceprint_names(&rt.dir);
            let mut tokens = rt.tokens.lock().unwrap();
            let Some(removed) = tokens.bound.remove(value) else {
                return msg("Привязка не найдена — возможно, пользователь уже отвязан");
            };
            match save_json_atomic(&rt.dir.join("tokens.json"), &*tokens) {
                Ok(()) => {
                    let label = prompt_safe_label(
                        names.get(value).map(String::as_str).unwrap_or(""),
                        &removed.username,
                        value,
                    );
                    log!("panel: привязка {} отвязана", one_line(value, 40));
                    msg(&format!("Пользователь «{label}» отвязан от аккаунта Soulbeet."))
                }
                Err(e) => {
                    tokens.bound.insert(value.to_string(), removed);
                    msg(&format!("Не удалось сохранить отвязку: {e}"))
                }
            }
        }
        _ => msg("Неизвестный шаг отвязки, начните действие заново"),
    }
}

// ───────────────────────────── widgets ─────────────────────────────

/// Живая страница: варианты station_account из аккаунтов с токенами (владелец + привязки).
pub fn page_render(rt: &Runtime, _params: Value) -> Result<Value, String> {
    let mut options = Vec::new();
    {
        let tokens = rt.tokens.lock().unwrap();
        if let Some(d) = &tokens.default {
            let who = one_line(&d.username, 60);
            let label = if who.is_empty() { "Владелец".to_string() } else { format!("Владелец — {who}") };
            options.push(json!({"value": "", "label": label}));
        }
        let names = voiceprint_names(&rt.dir);
        let mut entries: Vec<_> = tokens.bound.iter().collect();
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        for (vp, creds) in entries {
            let name = names.get(vp).map(String::as_str).unwrap_or("");
            let label = prompt_safe_label(name, &creds.username, vp);
            options.push(json!({"value": vp, "label": label}));
        }
    }
    let warning = station_account_unset_with_bindings(rt);
    let hint = if warning {
        "выбери аккаунт станции: есть привязки, сейчас по умолчанию — владелец".to_string()
    } else {
        "Какой аккаунт Soulbeet использовать по умолчанию для колонки (пусто — владелец).".to_string()
    };
    Ok(json!({
        "fields": {
            "station_account": {
                "options": options,
                "hint": hint,
                "tone": if warning { "warn" } else { "ok" },
            }
        },
        // 0.11.10: обновлять страницу, когда список привязок меняется в другой вкладке.
        "refresh_s": 30
    }))
}

pub async fn widget_render(rt: &Runtime, params: Value) -> Result<Value, String> {
    let id = params.get("id").and_then(Value::as_str).unwrap_or("");
    match id {
        "progress" => Ok(render_progress(rt).await),
        "stat" => Ok(render_stat(rt)),
        _ => Err("неизвестный виджет".into()),
    }
}

/// У виджетов нет кнопок/переключателей; любое действие — безопасная ошибка.
pub fn widget_action(_rt: &Runtime, params: Value) -> Result<Value, String> {
    let id = params.get("id").and_then(Value::as_str).unwrap_or("");
    if !matches!(id, "progress" | "stat") {
        return Err("неизвестный виджет".into());
    }
    let action = params.get("action").and_then(Value::as_str).unwrap_or("");
    if action.is_empty() {
        return Err("некорректное действие виджета".into());
    }
    Err("неизвестное действие виджета".into())
}

/// Скрытого режима у виджетов ядра нет: пустой `blocks` панель показывает как
/// «Нет данных от плагина.» (PluginWidget.svelte), и checked_render это принимает.
fn hidden(title: &str) -> Value {
    json!({"title": title, "blocks": []})
}

async fn render_progress(rt: &Runtime) -> Value {
    let orders = rt.orders.snapshot();
    let mut blocks: Vec<Value> = Vec::new();
    let mut active = orders.len();
    for (request_id, order) in orders.iter().take(8) {
        let label = track_label(&order.artist, &order.title, request_id);
        blocks.push(json!({
            "type": "progress",
            "label": one_line(&label, 80),
            "value": stage_percent(&order.stage),
            "max": 100.0,
        }));
    }
    if blocks.len() < MAX_BLOCKS {
        if let Ok(cur) = events::current_token(rt) {
            match tokio::time::timeout(RENDER_API_TIMEOUT, rt.api.import_jobs(&cur.creds)).await {
                Ok(Ok(jobs)) => {
                    for job in jobs.as_array().into_iter().flatten() {
                        if blocks.len() >= MAX_BLOCKS {
                            break;
                        }
                        let status = job_status(job);
                        if !is_active_status(&status) {
                            continue;
                        }
                        active += 1;
                        blocks.push(json!({
                            "type": "progress",
                            "label": one_line(&job_name(job, "Импорт"), 80),
                            "value": job_percent(job, &status),
                            "max": 100.0,
                        }));
                    }
                }
                Ok(Err(e)) => log!("panel: виджет загрузок: import_jobs недоступен: {}", cur.api_error(e)),
                Err(_) => log!("panel: виджет загрузок: import_jobs не уложился в таймаут"),
            }
        }
    }
    if blocks.is_empty() {
        return hidden("Загрузки");
    }
    json!({
        "title": "Загрузки",
        "subtitle": format!("Активных загрузок: {active}"),
        "badge": active.to_string(),
        "accent": "acc",
        "blocks": blocks,
    })
}

fn stage_percent(stage: &str) -> f64 {
    match stage {
        "acquiring" => 20.0,
        "importing" => 55.0,
        "indexing" => 85.0,
        "" => 10.0,
        _ => 30.0,
    }
}

fn render_stat(rt: &Runtime) -> Value {
    let stat = rt.panel.library.lock().unwrap().clone();
    let Some(stat) = stat else {
        return hidden("Библиотека");
    };
    let mut block = json!({
        "type": "stat",
        "value": stat.count.to_string(),
        "label": "треков в подборке",
    });
    if let Some(title) = stat.title.filter(|t| !t.trim().is_empty()) {
        block["hint"] = json!(one_line(&title, 120));
    }
    json!({
        "title": "Библиотека",
        "subtitle": "Последняя подборка настроения",
        "badge": stat.count.to_string(),
        "accent": "acc",
        "blocks": [block],
    })
}

fn job_status(job: &Value) -> String {
    job.get("status")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string()
}

fn is_active_status(status: &str) -> bool {
    let s = status.to_ascii_lowercase();
    !(s.contains("complete")
        || s.contains("done")
        || s.contains("finish")
        || s.contains("fail")
        || s.contains("error")
        || s.contains("cancel")
        || s.contains("refus"))
}

fn first_u64(job: &Value, keys: &[&str]) -> Option<u64> {
    keys.iter().find_map(|k| job.get(*k).and_then(Value::as_u64))
}

fn job_counts(job: &Value) -> Option<(u64, u64)> {
    // Схема ImportJobSummary в спеке не зафиксирована — читаем типичные имена полей.
    let total = first_u64(
        job,
        &["total", "total_tracks", "tracks_total", "track_count", "count", "total_items"],
    )?;
    if total == 0 {
        return None;
    }
    let done = first_u64(
        job,
        &[
            "done",
            "completed",
            "processed",
            "completed_tracks",
            "processed_tracks",
            "imported",
            "progress",
        ],
    )?;
    Some((done.min(total), total))
}

fn job_percent(job: &Value, status: &str) -> f64 {
    if let Some((done, total)) = job_counts(job) {
        return (done as f64 * 100.0 / total as f64).clamp(0.0, 100.0);
    }
    let s = status.to_ascii_lowercase();
    if s.contains("queue") || s.contains("pending") || s.contains("wait") {
        10.0
    } else if s.contains("run") || s.contains("process") || s.contains("import") {
        50.0
    } else {
        30.0
    }
}

fn job_name(job: &Value, prefix: &str) -> String {
    let named = ["name", "playlist_name", "title"]
        .iter()
        .find_map(|k| job.get(*k).and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty()));
    let id = ["id", "job_id"]
        .iter()
        .find_map(|k| job.get(*k).and_then(|v| match v {
            Value::String(s) if !s.is_empty() => Some(s.clone()),
            Value::Number(n) => Some(n.to_string()),
            _ => None,
        }));
    let base = named.map(str::to_string).or(id).unwrap_or_else(|| "плейлист".into());
    format!("{prefix}: {base}")
}

fn job_line(job: &Value) -> String {
    let status = job_status(job);
    let status = if status.is_empty() { "статус неизвестен".into() } else { one_line(&status, 30) };
    let progress = job_counts(job)
        .map(|(d, t)| format!(" {d}/{t}"))
        .unwrap_or_default();
    format!("• {}{}: {}", one_line(&job_name(job, "Импорт"), 70), progress, status)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::{load_json, Tokens};
    use crate::ws::{Host, HostFut, Order};
    use crate::Map;
    use serde_json::Value;
    use std::collections::{HashMap, HashSet};
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    struct NoopHost;

    impl Host for NoopHost {
        fn call<'a>(&'a self, _method: &'a str, _params: Value, _timeout: Duration) -> HostFut<'a> {
            Box::pin(async { Ok(json!({"ok": true, "result": Value::Null})) })
        }
    }

    struct PeerlessHost;

    impl Host for PeerlessHost {
        fn call<'a>(&'a self, method: &'a str, _params: Value, _timeout: Duration) -> HostFut<'a> {
            if method == "plugins.list" {
                return Box::pin(async {
                    Ok(json!([{"id": "other", "name": "Другой", "version": "1.0.0", "tools": [{"name": "x"}]}]))
                });
            }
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

    fn temp_dir() -> PathBuf {
        static N: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "soulbeet-panel-test-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn creds(token: &str, username: &str, user_id: &str) -> Creds {
        Creds {
            auth_token: token.into(),
            renewal_secret: None,
            username: username.into(),
            user_id: user_id.into(),
            exp_at: 0,
            password: None,
        }
    }

    fn map(v: Value) -> Map<String, Value> {
        v.as_object().cloned().unwrap_or_default()
    }

    fn make_rt(url: &str, settings: Value) -> Runtime {
        let rt = Runtime::new(temp_dir(), &map(settings), Arc::new(NoopHost));
        {
            let mut tokens = rt.tokens.lock().unwrap();
            tokens.default = Some(creds("tok-default", "owner", "u-1"));
        }
        if !url.is_empty() {
            rt.api.set_urls(url, "");
        }
        rt
    }

    fn write_voiceprints(dir: &Path, users: Value) {
        std::fs::write(dir.join("voiceprints.json"), serde_json::to_vec(&users).unwrap()).unwrap();
    }

    async fn call_action(rt: &Runtime, name: &str, step: &str, value: &str) -> Value {
        let reply = action(rt, json!({"action": name, "step": step, "value": value}))
            .await
            .expect("panel action");
        assert_checked_reply(&reply);
        reply
    }

    // Мини-копия проверок card.rs::checked_reply: форма ответа должна проходить ядро.
    fn valid_id(id: &str) -> bool {
        let b = id.as_bytes();
        (2..=32).contains(&b.len())
            && (b[0].is_ascii_lowercase() || b[0].is_ascii_digit())
            && b.iter().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-')
    }

    fn label_ok(s: &str) -> bool {
        !s.trim().is_empty() && s.chars().count() <= 120
    }

    fn assert_checked_reply(v: &Value) {
        let obj = v.as_object().expect("reply object");
        let message = obj.get("message").and_then(Value::as_str).unwrap_or("");
        assert!(message.chars().count() <= 500, "message > 500: {message}");
        let prompt = obj.get("prompt").filter(|p| !p.is_null());
        if prompt.is_none() {
            assert!(!message.trim().is_empty(), "пустое сообщение без prompt");
        }
        if let Some(p) = prompt {
            let p = p.as_object().expect("prompt object");
            let step = p.get("step").and_then(Value::as_str).unwrap_or("");
            assert!(valid_id(step), "некорректный step {step:?}");
            let label = p.get("label").and_then(Value::as_str).unwrap_or("");
            assert!(label_ok(label), "некорректный label {label:?}");
            let kind = p.get("type").and_then(Value::as_str).unwrap_or("");
            assert!(matches!(kind, "text" | "password" | "select"), "тип {kind:?}");
            let opts = p.get("options").and_then(Value::as_array).cloned().unwrap_or_default();
            assert!(opts.len() <= 100, ">100 options");
            if kind == "select" {
                assert!(!opts.is_empty(), "select без options");
            } else {
                assert!(opts.is_empty(), "options у типа {kind}");
            }
            let mut seen = HashSet::new();
            for o in &opts {
                let val = o.get("value").and_then(Value::as_str).unwrap_or("");
                let lab = o.get("label").and_then(Value::as_str).unwrap_or("");
                assert!(!val.is_empty() && val.len() <= 512, "некорректное value {val:?}");
                assert!(label_ok(lab), "некорректный label опции {lab:?}");
                assert!(seen.insert(val.to_string()), "дубль value {val:?}");
            }
        }
    }

    // Мини-копия widget.rs::checked_render.
    fn assert_checked_render(v: &Value) {
        let obj = v.as_object().expect("render object");
        assert!(obj.get("title").and_then(Value::as_str).unwrap_or("").chars().count() <= 80);
        assert!(obj.get("subtitle").and_then(Value::as_str).unwrap_or("").chars().count() <= 160);
        assert!(obj.get("badge").and_then(Value::as_str).unwrap_or("").chars().count() <= 40);
        let accent = obj.get("accent").and_then(Value::as_str).unwrap_or("");
        assert!(matches!(accent, "" | "ok" | "warn" | "bad" | "acc"), "accent {accent:?}");
        let blocks = obj.get("blocks").and_then(Value::as_array).expect("blocks array");
        assert!(blocks.len() <= 12, ">12 blocks");
        for b in blocks {
            let kind = b.get("type").and_then(Value::as_str).unwrap_or("");
            assert!(
                matches!(kind, "stat" | "list" | "progress" | "toggle" | "actions" | "text"),
                "неизвестный блок {kind:?}"
            );
            match kind {
                "progress" => {
                    let val = b.get("value").and_then(Value::as_f64).expect("progress value");
                    let max = b.get("max").and_then(Value::as_f64).unwrap_or(100.0);
                    assert!(max > 0.0 && val.is_finite() && (0.0..=max).contains(&val));
                    assert!(!b.get("label").and_then(Value::as_str).unwrap_or("").trim().is_empty());
                }
                "stat" => {
                    let nonempty = b.get("value").and_then(Value::as_str).is_some_and(|s| !s.trim().is_empty())
                        || b.get("value").and_then(Value::as_f64).is_some();
                    assert!(nonempty, "пустой stat{b:?}");
                }
                _ => {}
            }
        }
    }

    #[tokio::test]
    async fn import_playlist_three_steps_counts_and_default_name() {
        let srv = MockServer::start(|req| match req.path.as_str() {
            "/api/playlists/import/preview" => (
                200,
                vec![],
                r#"{"platform":"spotify","title":"Мой плейлист","tracks":[{"artist":"A","title":"One","match_status":"in_library"},{"artist":"B","title":"Two","match_status":"missing"}]}"#.into(),
            ),
            "/api/playlists/import/commit" => (
                200,
                vec![],
                r#"{"playlist_id":"pl-1","queued_for_download":1,"outcomes":[{"status":"in_library"},{"status":"in_library"},{"status":"queued"},{"status":"refused"}]}"#.into(),
            ),
            _ => (404, vec![], "not found".into()),
        })
        .await;
        let rt = make_rt(&srv.url, json!({}));

        let r1 = call_action(&rt, "import-playlist", "", "").await;
        assert_eq!(r1["prompt"]["step"], "url");
        assert_eq!(r1["prompt"]["type"], "text");
        assert!(r1["prompt"].get("options").is_none());

        let r2 = call_action(&rt, "import-playlist", "url", "https://open.spotify.com/playlist/x").await;
        assert_eq!(r2["prompt"]["step"], "name");
        assert_eq!(r2["prompt"]["type"], "text");
        assert!(r2["prompt"]["label"].as_str().unwrap().contains("Мой плейлист"));

        let r3 = call_action(&rt, "import-playlist", "name", "").await;
        assert!(r3.get("prompt").is_none(), "финальный ответ без prompt: {r3}");
        let m = r3["message"].as_str().unwrap();
        assert!(m.contains("Мой плейлист"), "{m}");
        assert!(m.contains("в библиотеке 2"), "{m}");
        assert!(m.contains("в очереди загрузки 1"), "{m}");
        assert!(m.contains("отклонено 1"), "{m}");
        assert!(!m.contains("tok-default"));

        let reqs = srv.requests();
        let preview = reqs.iter().find(|r| r.path == "/api/playlists/import/preview").expect("preview");
        assert_eq!(preview.headers.get("authorization").map(String::as_str), Some("Bearer tok-default"));
        let pbody: Value = serde_json::from_str(&preview.body).unwrap();
        assert_eq!(pbody["url"], "https://open.spotify.com/playlist/x");
        let commit = reqs.iter().find(|r| r.path == "/api/playlists/import/commit").expect("commit");
        let cbody: Value = serde_json::from_str(&commit.body).unwrap();
        assert_eq!(cbody["req"]["target"]["kind"], "create");
        assert_eq!(cbody["req"]["target"]["name"], "Мой плейлист");
        assert_eq!(cbody["req"]["tracks"].as_array().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn import_playlist_custom_name_and_safe_errors() {
        let srv = MockServer::start(|req| match req.path.as_str() {
            "/api/playlists/import/preview" => (
                200,
                vec![],
                r#"{"title":"Чужое имя","tracks":[{"artist":"A","title":"One"}]}"#.into(),
            ),
            "/api/playlists/import/commit" => (200, vec![], r#"{"playlist_id":"pl-2","outcomes":[]}"#.into()),
            _ => (404, vec![], "not found".into()),
        })
        .await;
        let rt = make_rt(&srv.url, json!({}));

        let unknown = call_action(&rt, "import-playlist", "bogus", "x").await;
        assert!(unknown.get("prompt").is_none());
        assert!(unknown["message"].as_str().unwrap().contains("заново"));

        let expired = call_action(&rt, "import-playlist", "name", "x").await;
        assert!(expired["message"].as_str().unwrap().contains("заново"));
        assert!(srv.requests().is_empty(), "без pending не должно быть сети");

        let bad_url = call_action(&rt, "import-playlist", "url", "ftp://example.com/list").await;
        assert_eq!(bad_url["prompt"]["step"], "url");
        assert!(bad_url["message"].as_str().unwrap().contains("http"));
        assert!(srv.requests().is_empty(), "невалидный URL не уходит в API");

        let _ = call_action(&rt, "import-playlist", "", "").await;
        let prompt_name = call_action(&rt, "import-playlist", "url", "https://example.com/p").await;
        assert_eq!(prompt_name["prompt"]["step"], "name");
        let done = call_action(&rt, "import-playlist", "name", "Своё имя").await;
        assert!(done["message"].as_str().unwrap().contains("Своё имя"));
        let reqs = srv.requests();
        let commit = reqs.iter().find(|r| r.path == "/api/playlists/import/commit").expect("commit");
        let cbody: Value = serde_json::from_str(&commit.body).unwrap();
        assert_eq!(cbody["req"]["target"]["name"], "Своё имя");
    }

    #[tokio::test]
    async fn import_playlist_api_error_is_reported_without_prompt() {
        let srv = MockServer::start(|_| (500, vec![], r#"{"ServerError":{"code":500,"message":"источник недоступен"}}"#.into())).await;
        let rt = make_rt(&srv.url, json!({}));
        let _ = call_action(&rt, "import-playlist", "", "").await;
        let reply = call_action(&rt, "import-playlist", "url", "https://example.com/p").await;
        assert!(reply.get("prompt").is_none());
        let m = reply["message"].as_str().unwrap();
        assert!(m.contains("Не удалось прочитать плейлист"), "{m}");
        assert!(m.contains("источник недоступен"), "{m}");
        assert!(!m.contains("tok-default"));
    }

    const VOICEPRINTS: &str = r#"[
        {"id":"vp-alice","name":"Алиса","profile_id":"p-alice"},
        {"id":"vp-bob","name":"Боб","profile_id":"p-bob","disabled":true},
        {"id":"vp-carol","name":"Карол","profile_id":"p-carol"}
    ]"#;

    async fn bind_server() -> MockServer {
        MockServer::start(|req| match req.path.as_str() {
            "/api/auth/login" => (
                200,
                vec![("Set-Cookie".into(), "auth_token=jwt-body; Path=/; HttpOnly".into())],
                r#"{"auth_token":"jwt-body","auth_kind":"bearer","user_id":"u-alice","username":"alice","role":"user"}"#.into(),
            ),
            "/api/auth/refresh" => (
                200,
                vec![
                    ("Set-Cookie".into(), "auth_token=jwt-alice-new; Path=/; HttpOnly".into()),
                    ("X-Soulbeet-Renewal".into(), "ren-secret-1".into()),
                ],
                "{}".into(),
            ),
            _ => (404, vec![], "not found".into()),
        })
        .await
    }

    async fn move_bind_to_password_step(rt: &Runtime, srv: &MockServer) -> Value {
        let r1 = call_action(rt, "bind-user", "", "").await;
        assert_eq!(r1["prompt"]["step"], "user");
        assert_eq!(r1["prompt"]["type"], "select");
        let opts = r1["prompt"]["options"].as_array().unwrap();
        let vals: Vec<&str> = opts.iter().map(|o| o["value"].as_str().unwrap()).collect();
        assert!(vals.contains(&"vp-alice") && vals.contains(&"vp-carol"));
        assert!(!vals.contains(&"vp-bob"), "disabled-пользователь не предлагается");
        assert!(opts.iter().any(|o| o["label"] == "Алиса"));
        let r2 = call_action(rt, "bind-user", "user", "vp-alice").await;
        assert_eq!(r2["prompt"]["step"], "login");
        assert_eq!(r2["prompt"]["type"], "text");
        assert!(r2["prompt"]["label"].as_str().unwrap().contains("Алиса"));
        let r3 = call_action(rt, "bind-user", "login", "alice").await;
        assert_eq!(r3["prompt"]["step"], "password");
        assert_eq!(r3["prompt"]["type"], "password");
        assert!(r3["prompt"].get("options").is_none());
        assert!(r3["prompt"]["label"].as_str().unwrap().contains("Алиса"));
        assert!(srv.requests().is_empty(), "до пароля сеть не нужна");
        r3
    }

    #[tokio::test]
    async fn bind_user_wizard_logs_in_persists_bound_token_and_hides_secrets() {
        let srv = bind_server().await;
        let rt = make_rt(&srv.url, json!({}));
        write_voiceprints(&rt.dir, serde_json::from_str(VOICEPRINTS).unwrap());

        let _ = move_bind_to_password_step(&rt, &srv).await;
        let done = call_action(&rt, "bind-user", "password", "SECRET-PW-1").await;
        assert!(done.get("prompt").is_none(), "успех без prompt: {done}");
        let m = done["message"].as_str().unwrap();
        assert!(m.contains("Алиса"), "{m}");
        assert!(m.contains("alice"), "{m}");
        assert!(m.contains("привязан"), "{m}");
        for secret in ["SECRET-PW-1", "jwt-body", "jwt-alice-new", "ren-secret-1", "tok-default"] {
            assert!(!m.contains(secret), "секрет {secret} в сообщении: {m}");
        }

        let reqs = srv.requests();
        let login = reqs.iter().find(|r| r.path == "/api/auth/login").expect("login");
        assert!(login.headers.get("authorization").is_none(), "login без Bearer");
        let rbody: Value = serde_json::from_str(&login.body).unwrap();
        assert_eq!(rbody["username"], "alice");
        assert_eq!(rbody["password"], "SECRET-PW-1");
        let refresh = reqs.iter().find(|r| r.path == "/api/auth/refresh").expect("enroll");
        assert_eq!(refresh.headers.get("authorization").map(String::as_str), Some("Bearer jwt-body"));
        assert_eq!(refresh.headers.get("x-soulbeet-session").map(String::as_str), Some("renewable"));
        assert!(refresh.headers.get("x-soulbeet-enrollment").is_some());

        let saved: Tokens = load_json(&rt.dir.join("tokens.json")).expect("tokens.json записан");
        let alice = saved.bound.get("vp-alice").expect("привязка vp-alice");
        assert_eq!(alice.user_id, "u-alice");
        assert_eq!(alice.username, "alice");
        assert_eq!(alice.auth_token, "jwt-alice-new");
        assert_eq!(alice.renewal_secret.as_deref(), Some("ren-secret-1"));
        assert_eq!(alice.password.as_deref(), Some("SECRET-PW-1"));
        assert!(saved.bound.get("vp-bob").is_none());
        assert_eq!(rt.tokens.lock().unwrap().bound.get("vp-alice").unwrap().user_id, "u-alice");
    }

    #[tokio::test]
    async fn bind_user_login_error_does_not_leak_password() {
        let srv = MockServer::start(|_| {
            (
                400,
                vec![],
                r#"{"ServerError":{"code":400,"message":"неверный пароль SECRET-999","details":null}}"#.into(),
            )
        })
        .await;
        let rt = make_rt(&srv.url, json!({}));
        write_voiceprints(&rt.dir, serde_json::from_str(VOICEPRINTS).unwrap());
        let _ = move_bind_to_password_step(&rt, &srv).await;
        let reply = call_action(&rt, "bind-user", "password", "SECRET-999").await;
        assert_eq!(reply["prompt"]["step"], "password", "можно повторить пароль: {reply}");
        let m = reply["message"].as_str().unwrap();
        assert!(m.contains("Не удалось привязать"), "{m}");
        assert!(!m.contains("SECRET-999"), "пароль утёк в сообщение: {m}");
        assert!(rt.tokens.lock().unwrap().bound.is_empty());
        assert!(load_json::<Tokens>(&rt.dir.join("tokens.json")).is_none());
    }

    #[tokio::test]
    async fn bind_user_401_and_empty_password_are_safe() {
        let srv = MockServer::start(|_| (401, vec![], "Session ended: sign in again".into())).await;
        let rt = make_rt(&srv.url, json!({}));
        write_voiceprints(&rt.dir, serde_json::from_str(VOICEPRINTS).unwrap());
        let r1 = call_action(&rt, "bind-user", "", "").await;
        assert_eq!(r1["prompt"]["step"], "user");
        let empty_login = call_action(&rt, "bind-user", "user", "vp-alice").await;
        assert_eq!(empty_login["prompt"]["step"], "login");
        let empty_login2 = call_action(&rt, "bind-user", "login", "   ").await;
        assert_eq!(empty_login2["prompt"]["step"], "login");
        assert!(empty_login2["message"].as_str().unwrap().contains("не указан"));
        let _ = call_action(&rt, "bind-user", "login", "alice").await;
        let empty = call_action(&rt, "bind-user", "password", "   ").await;
        assert_eq!(empty["prompt"]["step"], "password");
        assert!(empty["message"].as_str().unwrap().contains("не указан"));
        assert!(srv.requests().is_empty(), "пустой пароль не отправляется");
        let reply = call_action(&rt, "bind-user", "password", "BAD-PW").await;
        assert_eq!(reply["prompt"]["step"], "password");
        let m = reply["message"].as_str().unwrap();
        assert!(m.contains("неверный логин или пароль"), "{m}");
        assert!(!m.contains("BAD-PW"));
    }

    #[tokio::test]
    async fn bind_user_unknown_user_and_missing_voiceprints_are_safe() {
        let srv = MockServer::start(|_| (500, vec![], "не должен вызываться".into())).await;
        let rt = make_rt(&srv.url, json!({}));
        let none = call_action(&rt, "bind-user", "", "").await;
        assert!(none["message"].as_str().unwrap().contains("voiceprints.json"));
        write_voiceprints(&rt.dir, serde_json::from_str(VOICEPRINTS).unwrap());
        let bad = call_action(&rt, "bind-user", "user", "vp-bob").await;
        assert!(bad.get("prompt").is_none());
        assert!(bad["message"].as_str().unwrap().contains("не найден"));
        assert!(srv.requests().is_empty());
    }

    #[tokio::test]
    async fn bind_user_finds_voiceprints_in_station_data_dir_three_levels_up() {
        let root = temp_dir();
        let cwd = root.join("plugins").join("soulbeet").join("data");
        std::fs::create_dir_all(&cwd).unwrap();
        std::fs::write(root.join("voiceprints.json"), VOICEPRINTS).unwrap();
        let srv = bind_server().await;
        let rt = Runtime::new(cwd, &map(json!({})), Arc::new(NoopHost));
        rt.api.set_urls(&srv.url, "");
        let r = call_action(&rt, "bind-user", "", "").await;
        assert_eq!(r["prompt"]["step"], "user");
        let opts = r["prompt"]["options"].as_array().unwrap();
        assert!(opts.iter().any(|o| o["value"] == "vp-alice"));
    }

    #[tokio::test]
    async fn list_bindings_and_unbind_user_roundtrip() {
        let srv = MockServer::start(|_| (500, vec![], "не должен вызываться".into())).await;
        let rt = make_rt(&srv.url, json!({}));
        write_voiceprints(&rt.dir, serde_json::from_str(VOICEPRINTS).unwrap());
        {
            let mut t = rt.tokens.lock().unwrap();
            t.bound.insert("vp-alice".into(), creds("tok-a", "alice", "u-alice"));
            t.bound.insert("vp-bob".into(), creds("tok-b", "bob", "u-bob"));
            save_json_atomic(&rt.dir.join("tokens.json"), &*t).unwrap();
        }

        let list = call_action(&rt, "list-bindings", "", "").await;
        let m = list["message"].as_str().unwrap();
        for needle in ["vp-alice", "alice", "u-alice", "vp-bob", "bob", "u-bob"] {
            assert!(m.contains(needle), "нет {needle} в списке: {m}");
        }
        for secret in ["tok-a", "tok-b"] {
            assert!(!m.contains(secret), "токен {secret} в списке привязок");
        }

        let prompt = call_action(&rt, "unbind-user", "", "").await;
        assert_eq!(prompt["prompt"]["step"], "user");
        assert_eq!(prompt["prompt"]["type"], "select");
        let opts = prompt["prompt"]["options"].as_array().unwrap();
        let vals: Vec<&str> = opts.iter().map(|o| o["value"].as_str().unwrap()).collect();
        assert!(vals.contains(&"vp-alice") && vals.contains(&"vp-bob"));
        assert!(opts.iter().any(|o| o["label"].as_str().unwrap().contains("alice")));

        let unknown_step = call_action(&rt, "unbind-user", "bogus", "").await;
        assert!(unknown_step["message"].as_str().unwrap().contains("заново"));

        let done = call_action(&rt, "unbind-user", "user", "vp-alice").await;
        let m = done["message"].as_str().unwrap();
        assert!(m.contains("отвязан"), "{m}");
        assert!(m.contains("Алиса") && m.contains("alice"), "{m}");
        let saved: Tokens = load_json(&rt.dir.join("tokens.json")).expect("tokens.json");
        assert!(saved.bound.get("vp-alice").is_none());
        assert!(saved.bound.get("vp-bob").is_some());
        assert!(rt.tokens.lock().unwrap().bound.get("vp-alice").is_none());

        let again = call_action(&rt, "unbind-user", "user", "vp-alice").await;
        assert!(again["message"].as_str().unwrap().contains("не найдена"));
        assert!(srv.requests().is_empty());
    }

    #[tokio::test]
    async fn list_bindings_truncates_safely_to_500_chars() {
        let rt = make_rt("", json!({}));
        {
            let mut t = rt.tokens.lock().unwrap();
            for i in 0..30 {
                t.bound.insert(
                    format!("vp-user-{i:02}"),
                    creds("tok", &format!("username-{i:02}-длинный"), &format!("user-id-{i:02}")),
                );
            }
        }
        let list = call_action(&rt, "list-bindings", "", "").await;
        let m = list["message"].as_str().unwrap();
        assert!(m.chars().count() <= 500, "{}", m.chars().count());
        assert!(m.ends_with('…'), "длинный список обрезан многоточием: {m}");
    }

    fn login_ok_server() -> impl Fn(&Recorded) -> (u16, Vec<(String, String)>, String) + Send + Sync + 'static {
        |req| match req.path.as_str() {
            "/api/auth/login" => (
                200,
                vec![("Set-Cookie".into(), "auth_token=jwt-login; Path=/; HttpOnly".into())],
                r#"{"username":"owner","user_id":"u-1","role":"user","password_change_required":false}"#.into(),
            ),
            "/api/auth/refresh" => (
                200,
                vec![
                    ("Set-Cookie".into(), "auth_token=jwt-enrolled; Path=/; HttpOnly".into()),
                    ("X-Soulbeet-Renewal".into(), "ren-owner".into()),
                ],
                "{}".into(),
            ),
            "/api/auth/me" => (200, vec![], r#"{"username":"owner","user_id":"u-1","role":"user"}"#.into()),
            "/api/client/bootstrap" => (
                200,
                vec![],
                r#"{"navidrome":{"base_url":"http://127.0.0.1:4533","username":"nd","subsonic_salt":"s","subsonic_token":"t","api_version":"1.16.1","client_name":"Soulbeet"}}"#.into(),
            ),
            _ => (404, vec![], "not found".into()),
        }
    }

    #[tokio::test]
    async fn check_connection_logs_in_verifies_me_bootstraps_and_persists_default() {
        let srv = MockServer::start(login_ok_server()).await;
        let rt = make_rt(&srv.url, json!({"username": "owner", "password": "pw-secret"}));
        rt.tokens.lock().unwrap().default = None;

        let reply = call_action(&rt, "check-connection", "", "").await;
        let m = reply["message"].as_str().unwrap();
        assert!(m.contains("работает"), "{m}");
        assert!(m.contains("owner"), "{m}");
        assert!(m.contains("127.0.0.1:4533"), "{m}");
        for secret in ["pw-secret", "jwt-login", "jwt-enrolled", "ren-owner"] {
            assert!(!m.contains(secret), "секрет {secret} в сообщении: {m}");
        }

        let saved: Tokens = load_json(&rt.dir.join("tokens.json")).expect("tokens.json");
        let d = saved.default.expect("default creds");
        assert_eq!(d.auth_token, "jwt-enrolled");
        assert_eq!(d.renewal_secret.as_deref(), Some("ren-owner"));
        assert_eq!(d.username, "owner");
        assert_eq!(d.user_id, "u-1");
        assert_eq!(d.password.as_deref(), Some("pw-secret"), "пароль из настроек сохраняется для relogin");

        let reqs = srv.requests();
        assert!(reqs.iter().any(|r| r.path == "/api/auth/login"));
        assert!(reqs.iter().any(|r| r.path == "/api/auth/me"));
        let me = reqs.iter().find(|r| r.path == "/api/auth/me").unwrap();
        assert_eq!(me.headers.get("authorization").map(String::as_str), Some("Bearer jwt-enrolled"));
        let boot = reqs.iter().find(|r| r.path == "/api/client/bootstrap").unwrap();
        assert_eq!(boot.headers.get("authorization").map(String::as_str), Some("Bearer jwt-enrolled"));
    }

    #[tokio::test]
    async fn check_connection_reuses_existing_valid_token_without_login() {
        let srv = MockServer::start(login_ok_server()).await;
        let rt = make_rt(&srv.url, json!({"username": "owner", "password": "pw-secret"}));
        let reply = call_action(&rt, "check-connection", "", "").await;
        let m = reply["message"].as_str().unwrap();
        assert!(m.contains("работает") && m.contains("owner"), "{m}");
        let reqs = srv.requests();
        assert!(!reqs.iter().any(|r| r.path == "/api/auth/login"), "живой токен не перелогинивается");
        let me = reqs.iter().find(|r| r.path == "/api/auth/me").unwrap();
        assert_eq!(me.headers.get("authorization").map(String::as_str), Some("Bearer tok-default"));
    }

    #[tokio::test]
    async fn check_connection_recovers_from_failed_relogin_and_saves_settings_password() {
        let srv = MockServer::start(|req| match req.path.as_str() {
            "/api/auth/login" => {
                let body: Value = serde_json::from_str(&req.body).unwrap_or(Value::Null);
                if body["password"] == "pw-secret" {
                    (
                        200,
                        vec![("Set-Cookie".into(), "auth_token=jwt-login; Path=/; HttpOnly".into())],
                        r#"{"username":"owner","user_id":"u-1","role":"user"}"#.into(),
                    )
                } else {
                    (401, vec![], "Session ended: sign in again".into())
                }
            }
            "/api/auth/refresh" => (
                200,
                vec![
                    ("Set-Cookie".into(), "auth_token=jwt-enrolled; Path=/; HttpOnly".into()),
                    ("X-Soulbeet-Renewal".into(), "ren-owner".into()),
                ],
                "{}".into(),
            ),
            "/api/auth/me" => {
                let ok = req.headers.get("authorization").map(String::as_str) == Some("Bearer jwt-enrolled");
                if ok {
                    (200, vec![], r#"{"username":"owner","user_id":"u-1","role":"user"}"#.into())
                } else {
                    (401, vec![], "Session ended: sign in again".into())
                }
            }
            "/api/client/bootstrap" => (
                200,
                vec![],
                r#"{"navidrome":{"base_url":"http://127.0.0.1:4533","username":"nd","subsonic_salt":"s","subsonic_token":"t","api_version":"1.16.1","client_name":"Soulbeet"}}"#.into(),
            ),
            _ => (404, vec![], "not found".into()),
        })
        .await;
        let rt = make_rt(&srv.url, json!({"username": "owner", "password": "pw-secret"}));
        {
            let mut old = creds("tok-old", "owner", "u-1");
            old.password = Some("old-pw".into());
            rt.tokens.lock().unwrap().default = Some(old);
        }

        let reply = call_action(&rt, "check-connection", "", "").await;
        let m = reply["message"].as_str().unwrap();
        assert!(m.contains("работает"), "{m}");
        for secret in ["pw-secret", "old-pw", "jwt-login", "jwt-enrolled", "ren-owner"] {
            assert!(!m.contains(secret), "секрет {secret} в сообщении: {m}");
        }
        let saved: Tokens = load_json(&rt.dir.join("tokens.json")).expect("tokens.json");
        let d = saved.default.expect("default creds");
        assert_eq!(d.auth_token, "jwt-enrolled");
        assert_eq!(d.password.as_deref(), Some("pw-secret"));
        let logins: Vec<_> = srv.requests().into_iter().filter(|r| r.path == "/api/auth/login").collect();
        assert_eq!(logins.len(), 2, "сначала relogin старым паролем, затем вход из настроек");
    }

    #[tokio::test]
    async fn login_from_settings_logs_in_and_persists_password() {
        let srv = MockServer::start(login_ok_server()).await;
        let rt = make_rt(&srv.url, json!({"username": "owner", "password": "pw-secret"}));
        rt.tokens.lock().unwrap().default = None;

        rt.login_from_settings().await;

        let saved: Tokens = load_json(&rt.dir.join("tokens.json")).expect("tokens.json");
        let d = saved.default.expect("default creds");
        assert_eq!(d.auth_token, "jwt-enrolled");
        assert_eq!(d.password.as_deref(), Some("pw-secret"));
        let reqs = srv.requests();
        assert!(reqs.iter().any(|r| r.path == "/api/auth/login"));
        assert!(reqs.iter().any(|r| r.path == "/api/auth/refresh"));
    }

    #[tokio::test]
    async fn configure_logs_in_from_saved_credentials() {
        let srv = MockServer::start(login_ok_server()).await;
        let rt = Arc::new(Runtime::new(temp_dir(), &map(json!({})), Arc::new(NoopHost)));
        let plugin = crate::SoulbeetPlugin { rt: rt.clone() };
        jarvis_plugin_sdk::Plugin::configure(
            &plugin,
            map(json!({"url_lan": srv.url, "username": "owner", "password": "pw-secret"})),
        );
        let mut saved = None;
        for _ in 0..100 {
            if let Some(t) = load_json::<Tokens>(&rt.dir.join("tokens.json")) {
                if t.default.is_some() {
                    saved = Some(t);
                    break;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        let d = saved.expect("tokens.json после configure").default.expect("default creds");
        assert_eq!(d.auth_token, "jwt-enrolled");
        assert_eq!(d.password.as_deref(), Some("pw-secret"));
    }

    #[test]
    fn page_render_lists_token_accounts_and_warns_station_account() {
        let rt = Runtime::new(temp_dir(), &map(json!({})), Arc::new(NoopHost));
        write_voiceprints(&rt.dir, serde_json::from_str(VOICEPRINTS).unwrap());
        {
            let mut tokens = rt.tokens.lock().unwrap();
            tokens.default = Some(creds("tok-owner", "owner", "u-1"));
            tokens
                .bound
                .insert("vp-alice".into(), creds("tok-alice", "alice", "u-alice"));
        }
        let page = page_render(&rt, json!({})).unwrap();
        let options = page["fields"]["station_account"]["options"].as_array().unwrap();
        assert_eq!(options[0]["value"], "");
        assert!(options[0]["label"].as_str().unwrap().contains("owner"));
        let alice = options.iter().find(|o| o["value"] == "vp-alice").expect("vp-alice");
        let label = alice["label"].as_str().unwrap();
        assert!(label.contains("Алиса") && label.contains("alice"), "{label}");
        assert!(page["fields"]["station_account"]["hint"].as_str().unwrap().contains("выбери аккаунт станции"));
        assert_eq!(page["fields"]["station_account"]["tone"], "warn");
        assert_eq!(page["refresh_s"], 30);

        rt.cfg.write().unwrap().station_account = Some("vp-alice".into());
        let page = page_render(&rt, json!({})).unwrap();
        assert!(!page["fields"]["station_account"]["hint"].as_str().unwrap().contains("выбери аккаунт станции"));
        assert_eq!(page["fields"]["station_account"]["tone"], "ok");
    }

    #[tokio::test]
    async fn panel_warns_station_account_when_unset_with_bindings() {
        let srv = MockServer::start(login_ok_server()).await;
        let rt = make_rt(&srv.url, json!({}));
        rt.tokens
            .lock()
            .unwrap()
            .bound
            .insert("vp-alice".into(), creds("tok-alice", "alice", "u-alice"));
        let m = call_action(&rt, "check-connection", "", "").await["message"].clone();
        let m = m.as_str().unwrap();
        assert!(m.contains("выбери аккаунт станции"), "нет предупреждения про аккаунт станции: {m}");
        assert!(m.contains("работает"), "{m}");
    }

    #[tokio::test]
    async fn panel_warns_missing_player() {
        let srv = MockServer::start(login_ok_server()).await;
        let rt = Runtime::new(temp_dir(), &map(json!({})), Arc::new(PeerlessHost));
        rt.tokens.lock().unwrap().default = Some(creds("tok-default", "owner", "u-1"));
        rt.api.set_urls(&srv.url, "");
        let m = call_action(&rt, "check-connection", "", "").await["message"].clone();
        let m = m.as_str().unwrap();
        assert!(m.contains("установи плеер soulbeet-navidrome"), "нет предупреждения о плеере: {m}");
    }

    #[tokio::test]
    async fn check_connection_failure_messages() {
        // Неверный логин/пароль.
        let srv = MockServer::start(|_| (401, vec![], "Session ended: sign in again".into())).await;
        let rt = make_rt(&srv.url, json!({"username": "owner", "password": "pw-secret"}));
        rt.tokens.lock().unwrap().default = None;
        let m = call_action(&rt, "check-connection", "", "").await["message"].clone();
        let m = m.as_str().unwrap();
        assert!(m.contains("не удалась") && m.contains("неверный логин или пароль"), "{m}");
        assert!(!m.contains("pw-secret"));

        // Нет ни токена, ни настроек входа.
        let rt = make_rt("", json!({}));
        rt.tokens.lock().unwrap().default = None;
        let m = call_action(&rt, "check-connection", "", "").await["message"].clone();
        assert!(m.as_str().unwrap().contains("не привязан"), "{m}");

        // Bootstrap падает после успешной проверки токена.
        let srv = MockServer::start(|req| match req.path.as_str() {
            "/api/auth/me" => (200, vec![], r#"{"username":"owner","user_id":"u-1"}"#.into()),
            "/api/client/bootstrap" => (500, vec![], r#"{"ServerError":{"code":500,"message":"navidrome лежит"}}"#.into()),
            _ => (404, vec![], "not found".into()),
        })
        .await;
        let rt = make_rt(&srv.url, json!({}));
        let m = call_action(&rt, "check-connection", "", "").await["message"].clone();
        let m = m.as_str().unwrap();
        assert!(m.contains("bootstrap не удался") && m.contains("navidrome лежит"), "{m}");
        assert!(!m.contains("tok-default"));
    }

    #[tokio::test]
    async fn downloads_status_lists_orders_and_import_jobs_without_raw_fields() {
        let srv = MockServer::start(|req| match req.path.as_str() {
            "/api/playlists/import/jobs" => (
                200,
                vec![],
                r#"[{"id":"job-1","name":"Дорога","status":"running","completed_tracks":3,"total_tracks":10,"username":"secret-user"},{"id":"job-2","name":"Готово","status":"completed"}]"#.into(),
            ),
            _ => (404, vec![], "not found".into()),
        })
        .await;
        let rt = make_rt(&srv.url, json!({}));
        rt.orders.insert(
            "req-1".into(),
            Order {
                artist: "Кино".into(),
                title: "Группа крови".into(),
                speaker_user_id: None,
                similar_started: false,
                stage: "importing".into(),
            },
        );
        rt.orders.insert(
            "req-2".into(),
            Order {
                artist: "Ария".into(),
                title: "Беспечный ангел".into(),
                speaker_user_id: None,
                similar_started: false,
                stage: "acquiring".into(),
            },
        );
        let reply = call_action(&rt, "downloads-status", "", "").await;
        let m = reply["message"].as_str().unwrap();
        assert!(m.contains("Заказы (2)"), "{m}");
        assert!(m.contains("Кино — Группа крови — импорт"), "{m}");
        assert!(m.contains("Ария — Беспечный ангел — поиск и загрузка"), "{m}");
        assert!(m.contains("Импорт плейлистов: всего 2, активных 1"), "{m}");
        assert!(m.contains("Дорога") && m.contains("3/10") && m.contains("running"), "{m}");
        assert!(!m.contains("secret-user"), "сырые поля джобы не показываем: {m}");
        assert!(!m.contains("tok-default"));
    }

    #[tokio::test]
    async fn downloads_status_degrades_when_api_fails_or_no_token() {
        let srv = MockServer::start(|_| (500, vec![], "boom".into())).await;
        let rt = make_rt(&srv.url, json!({}));
        rt.orders.insert(
            "req-1".into(),
            Order {
                artist: "Кино".into(),
                title: "Группа крови".into(),
                speaker_user_id: None,
                similar_started: false,
                stage: "indexing".into(),
            },
        );
        let m = call_action(&rt, "downloads-status", "", "").await["message"].clone();
        let m = m.as_str().unwrap();
        assert!(m.contains("Кино — Группа крови — индексация"), "{m}");
        assert!(m.contains("недоступно"), "{m}");

        let rt = make_rt("", json!({}));
        rt.tokens.lock().unwrap().default = None;
        let m = call_action(&rt, "downloads-status", "", "").await["message"].clone();
        let m = m.as_str().unwrap();
        assert!(m.contains("Активных заказов нет"), "{m}");
        assert!(m.contains("нет доступа"), "{m}");
    }

    fn order(artist: &str, title: &str, stage: &str) -> Order {
        Order {
            artist: artist.into(),
            title: title.into(),
            speaker_user_id: None,
            similar_started: false,
            stage: stage.into(),
        }
    }

    #[tokio::test]
    async fn widget_progress_shows_orders_and_active_import_jobs() {
        let srv = MockServer::start(|req| match req.path.as_str() {
            "/api/playlists/import/jobs" => (
                200,
                vec![],
                r#"[{"id":"job-1","status":"running","completed_tracks":4,"total_tracks":8},{"id":"job-2","status":"completed"},{"id":"job-3","status":"queued"}]"#.into(),
            ),
            _ => (404, vec![], "not found".into()),
        })
        .await;
        let rt = make_rt(&srv.url, json!({}));
        rt.orders.insert("r1".into(), order("Кино", "Группа крови", "acquiring"));
        rt.orders.insert("r2".into(), order("Ария", "Штиль", "importing"));
        rt.orders.insert("r3".into(), order("", "", "indexing"));

        let view = widget_render(&rt, json!({"id": "progress", "config": {}})).await.unwrap();
        assert_checked_render(&view);
        assert_eq!(view["title"], "Загрузки");
        assert_eq!(view["badge"], "5");
        let blocks = view["blocks"].as_array().unwrap();
        assert_eq!(blocks.len(), 5, "3 заказа + 2 активных джобы: {view}");
        let by_label = |needle: &str| -> &Value {
            blocks
                .iter()
                .find(|b| b["label"].as_str().is_some_and(|l| l.contains(needle)))
                .unwrap_or_else(|| panic!("нет блока {needle}: {view}"))
        };
        assert_eq!(by_label("Кино — Группа крови")["value"], 20.0);
        assert_eq!(by_label("Ария — Штиль")["value"], 55.0);
        assert_eq!(by_label("r3")["value"], 85.0);
        assert_eq!(by_label("Импорт: job-1")["value"], 50.0);
        assert_eq!(by_label("Импорт: job-3")["value"], 10.0);
        assert!(blocks.iter().all(|b| b["type"] == "progress"));
    }

    #[tokio::test]
    async fn widget_progress_degrades_on_api_error_and_is_hidden_when_empty() {
        let srv = MockServer::start(|_| (500, vec![], "boom".into())).await;
        let rt = make_rt(&srv.url, json!({}));
        rt.orders.insert("r1".into(), order("Кино", "Группа крови", "acquiring"));
        let view = widget_render(&rt, json!({"id": "progress"})).await.unwrap();
        assert_checked_render(&view);
        let blocks = view["blocks"].as_array().unwrap();
        assert_eq!(blocks.len(), 1, "заказ остаётся, джобы пропали: {view}");
        assert_eq!(blocks[0]["label"], "Кино — Группа крови");

        let rt = make_rt("", json!({}));
        rt.tokens.lock().unwrap().default = None;
        let view = widget_render(&rt, json!({"id": "progress"})).await.unwrap();
        assert_checked_render(&view);
        assert_eq!(view["title"], "Загрузки");
        assert!(view["blocks"].as_array().unwrap().is_empty(), "скрытый виджет: {view}");
    }

    #[tokio::test]
    async fn widget_stat_uses_last_preview_count_and_hides_when_empty() {
        let srv = MockServer::start(|req| match req.path.as_str() {
            "/api/vibe/preview" => (
                200,
                vec![],
                r#"{"matching_count":1234,"generated_title":"Вечерний микс","tracks":[{"song_id":"s1","owned":true}]}"#.into(),
            ),
            _ => (404, vec![], "not found".into()),
        })
        .await;
        let rt = make_rt(&srv.url, json!({}));

        let empty = widget_render(&rt, json!({"id": "stat"})).await.unwrap();
        assert_checked_render(&empty);
        assert_eq!(empty["title"], "Библиотека");
        assert!(empty["blocks"].as_array().unwrap().is_empty(), "скрытый виджет без данных: {empty}");

        let mood = crate::tools::handle(&rt, json!({"name": "mood_session", "arguments": {}}))
            .await
            .expect("mood_session");
        assert_eq!(mood["ok"], true);

        let view = widget_render(&rt, json!({"id": "stat"})).await.unwrap();
        assert_checked_render(&view);
        assert_eq!(view["title"], "Библиотека");
        let blocks = view["blocks"].as_array().unwrap();
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0]["type"], "stat");
        assert_eq!(blocks[0]["value"], "1234");
        assert_eq!(blocks[0]["hint"], "Вечерний микс");
        assert!(!view.to_string().contains("tok-default"));
    }

    #[tokio::test]
    async fn unknown_widget_and_action_are_safe_errors() {
        let rt = make_rt("", json!({}));
        let e = widget_render(&rt, json!({"id": "nope"})).await.err().expect("неизвестный виджет");
        assert!(e.contains("неизвестный виджет"));
        assert!(widget_render(&rt, Value::Null).await.is_err());
        assert!(widget_render(&rt, json!({"id": 42})).await.is_err());
        let e = widget_action(&rt, json!({"id": "progress", "action": "reset", "payload": null}))
            .err()
            .expect("действий у виджетов нет");
        assert!(e.contains("неизвестное действие"));
        let e = widget_action(&rt, json!({"id": "nope", "action": "reset"})).err().expect("неизвестный виджет");
        assert!(e.contains("неизвестный виджет"));
        assert!(widget_action(&rt, json!({"id": "stat", "action": ""})).is_err());
        assert!(widget_action(&rt, Value::Null).is_err());
    }

    #[tokio::test]
    async fn unknown_panel_action_is_error() {
        let rt = make_rt("", json!({}));
        let e = action(&rt, json!({"action": "nope", "step": "", "value": ""}))
            .await
            .err()
            .expect("неизвестное действие");
        assert!(e.contains("неизвестное действие"));
        // Подчёркивания из плана тоже принимаются как алиас дефисного id манифеста.
        assert!(action(&rt, json!({"action": "list_bindings", "step": "", "value": ""})).await.is_ok());
    }

    #[test]
    fn plugin_json_declares_valid_actions_and_widgets() {
        let manifest: Value = serde_json::from_str(include_str!("../plugin.json")).expect("plugin.json");
        let actions = manifest["actions"].as_array().expect("actions");
        assert!(!actions.is_empty() && actions.len() <= 16);
        let mut ids = HashSet::new();
        for a in actions {
            let id = a["id"].as_str().unwrap();
            assert!(valid_id(id), "некорректный id действия {id:?} (ядро допускает только [a-z0-9-])");
            assert!(ids.insert(id.to_string()), "дубль действия {id}");
            assert!(label_ok(a["label"].as_str().unwrap_or("")), "label действия {id}");
            assert_eq!(canonical_action(id), Some(id), "действие {id} не обрабатывается");
        }
        let widgets = manifest["widgets"].as_array().expect("widgets");
        assert!(!widgets.is_empty() && widgets.len() <= 8);
        let mut wids = HashSet::new();
        for w in widgets {
            let id = w["id"].as_str().unwrap();
            assert!(valid_id(id), "некорректный id виджета {id:?}");
            assert!(wids.insert(id.to_string()), "дубль виджета {id}");
            let title = w["title"].as_str().unwrap_or("");
            assert!(!title.trim().is_empty() && title.chars().count() <= 80);
            let desc = w["description"].as_str().unwrap_or("");
            assert!(desc.chars().count() <= 200);
            let size = w["default_size"].as_str().unwrap_or("");
            assert!(matches!(size, "" | "sm" | "md" | "lg" | "full"));
            let refresh = w["refresh_s"].as_u64().unwrap_or(60);
            assert!((5..=3600).contains(&refresh));
        }
        assert_eq!(wids, HashSet::from(["progress".to_string(), "stat".to_string()]));
        assert_eq!(manifest["live_page"], true);
        assert_eq!(manifest["version"], env!("CARGO_PKG_VERSION"));
        assert_eq!(manifest["min_core"], "0.11.10");
        assert_eq!(manifest["depends"], json!(["soulbeet-navidrome"]));
        assert_eq!(manifest["types"], json!(["music", "tools"]));
        assert_eq!(manifest["homepage"], "https://github.com/Nicornru/yajarvis-plugin-soulbeet");
        let settings = manifest["settings"].as_array().expect("settings");
        assert!(!settings.iter().any(|s| s["key"] == "pairing_code"), "pairing_code срезан");
        let station = settings
            .iter()
            .find(|s| s["key"] == "station_account")
            .expect("station_account");
        assert_eq!(station["type"], "select");
        assert!(station.get("options").is_none(), "options наполняет live_page");
    }
}
