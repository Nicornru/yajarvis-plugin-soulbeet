//! soulbeet — Rust-плагин YaJarvis: заказ музыки через Soulbeet, фоновые загрузки,
//! токены по аккаунтам и привязка голосов. Данные — в cwd, секреты не логируются.
mod api;
mod state;

use jarvis_plugin_sdk::process::HostLink;
use jarvis_plugin_sdk::{process, Map, Plugin, Response, Value};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, RwLock};

macro_rules! log {
    ($($t:tt)*) => { eprintln!("soulbeet: {}", format!($($t)*)) };
}

mod ws;
mod tools;
mod events;
mod panel;

#[derive(Clone, serde::Deserialize)]
#[serde(default)]
struct Settings {
    url_lan: String,
    url_public: String,
    station_account: Option<String>,
    username: Option<String>,
    password: Option<String>,
    on_missing: String,
    while_downloading: String,
    smart_playlist_enabled: bool,
    smart_playlist_length: u32,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            url_lan: String::new(),
            url_public: String::new(),
            station_account: None,
            username: None,
            password: None,
            on_missing: "ask".into(),
            while_downloading: "similar".into(),
            smart_playlist_enabled: false,
            smart_playlist_length: 15,
        }
    }
}

impl Settings {
    fn from_map(s: &Map<String, Value>) -> Self {
        let mut cfg = serde_json::from_value::<Settings>(Value::Object(s.clone())).unwrap_or_default();
        cfg.url_lan = cfg.url_lan.trim().to_string();
        cfg.url_public = cfg.url_public.trim().to_string();
        cfg.station_account = cfg
            .station_account
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        if !matches!(cfg.on_missing.as_str(), "ask" | "always" | "nothing") {
            cfg.on_missing = "ask".into();
        }
        if !matches!(cfg.while_downloading.as_str(), "similar" | "silent" | "ask") {
            cfg.while_downloading = "similar".into();
        }
        cfg.smart_playlist_length = cfg.smart_playlist_length.clamp(1, 30);
        cfg
    }
}

struct Runtime {
    dir: PathBuf,
    cfg: RwLock<Settings>,
    tokens: Arc<Mutex<state::Tokens>>,
    /// voiceprint-id последнего уверенного говорящего (dialog.speaker).
    speaker: Mutex<Option<String>>,
    api: Arc<api::SoulbeetClient>,
    orders: Arc<ws::OrderRegistry>,
    host: Arc<dyn ws::Host>,
    /// Незавершённые шаги панельных визардов и кэш для виджета «Библиотека».
    panel: panel::Panel,
}

impl Runtime {
    fn new(dir: PathBuf, settings: &Map<String, Value>, host: Arc<dyn ws::Host>) -> Self {
        let tokens = Arc::new(Mutex::new(
            state::load_json(&dir.join("tokens.json")).unwrap_or_default(),
        ));
        let cfg = Settings::from_map(settings);
        let api = api::SoulbeetClient::new(&cfg.url_lan, &cfg.url_public);
        api.set_token_store(tokens.clone(), dir.join("tokens.json"));
        Self {
            dir,
            cfg: RwLock::new(cfg),
            tokens,
            speaker: Mutex::new(None),
            api: Arc::new(api),
            orders: Arc::new(ws::OrderRegistry::new()),
            host,
            panel: panel::Panel::default(),
        }
    }

    /// Вход по логину/паролю из настроек: заменяет default-токен и сохраняет пароль для relogin.
    async fn login_from_settings(&self) {
        let (username, password) = {
            let cfg = self.cfg.read().unwrap();
            (
                cfg.username.as_deref().map(str::trim).filter(|s| !s.is_empty()).map(str::to_string),
                cfg.password.as_deref().map(str::trim).filter(|s| !s.is_empty()).map(str::to_string),
            )
        };
        let (Some(username), Some(password)) = (username, password) else { return };
        match self.api.login(&username, &password).await {
            Ok(mut creds) => {
                creds.password = Some(password);
                let save = {
                    let mut tokens = self.tokens.lock().unwrap();
                    tokens.default = Some(creds);
                    state::save_json_atomic(&self.dir.join("tokens.json"), &*tokens)
                };
                if let Err(e) = save {
                    log!("вход выполнен, но токен не сохранён: {e}");
                } else {
                    log!("вход по логину/паролю из настроек выполнен: {username}");
                }
                events::spawn_push_creds(self);
            }
            Err(e) => log!("вход по логину/паролю из настроек не удался: {e}"),
        }
    }

    fn spawn_login_from_settings(self: &Arc<Self>) {
        let rt = self.clone();
        tokio::spawn(async move { rt.login_from_settings().await });
    }
}

struct SoulbeetPlugin {
    rt: Arc<Runtime>,
}

impl Plugin for SoulbeetPlugin {
    fn tools(&self) -> Vec<Value> {
        tools::schemas()
    }

    fn configure(&self, settings: Map<String, Value>) {
        let cfg = Settings::from_map(&settings);
        self.rt.api.set_urls(&cfg.url_lan, &cfg.url_public);
        log!(
            "настройки обновлены: on_missing={}, while_downloading={}, smart_playlist={}",
            cfg.on_missing,
            cfg.while_downloading,
            cfg.smart_playlist_enabled
        );
        *self.rt.cfg.write().unwrap() = cfg;
        self.rt.spawn_login_from_settings();
        events::spawn_push_creds(&self.rt);
    }

    fn request(&self, method: &str, params: Value) -> Response<'_> {
        let rt = self.rt.clone();
        let method = method.to_string();
        Box::pin(async move {
            match method.as_str() {
                "tool" => tools::handle(&rt, params).await,
                "event" => events::handle(&rt, params),
                "panel.action" => panel::action(&rt, params).await,
                "panel.page.render" => panel::page_render(&rt, params),
                "panel.widget.render" => panel::widget_render(&rt, params).await,
                "panel.widget.action" => panel::widget_action(&rt, params),
                _ => Err("неизвестный метод".into()),
            }
        })
    }

    fn stop(&self) {}
}

/// Фоновые воркеры: WebSocket событий загрузок Soulbeet и продление токенов раз в сутки.
fn spawn_workers(rt: Arc<Runtime>, host: HostLink) {
    ws::WsWorker::spawn(
        rt.api.clone(),
        rt.orders.clone(),
        host,
        rt.tokens.clone(),
        rt.dir.join("tokens.json"),
    );
    events::spawn_refresher(rt.clone());
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    process::serve_rpc(|init, host| {
        let dir = std::env::current_dir().map_err(|e| format!("нет доступа к каталогу данных: {e}"))?;
        let rt = Arc::new(Runtime::new(dir, &init.settings, Arc::new(host.clone())));
        let cfg = rt.cfg.read().unwrap();
        let tokens = rt.tokens.lock().unwrap();
        log!(
            "запущен: dir={}, url_lan={:?}, url_public={:?}, on_missing={}, while_downloading={}, smart_playlist={}/{}, токенов: default={}, привязанных={}",
            rt.dir.display(),
            cfg.url_lan,
            cfg.url_public,
            cfg.on_missing,
            cfg.while_downloading,
            cfg.smart_playlist_enabled,
            cfg.smart_playlist_length,
            tokens.default.is_some(),
            tokens.bound.len()
        );
        drop(tokens);
        drop(cfg);
        spawn_workers(rt.clone(), host);
        rt.spawn_login_from_settings();
        events::spawn_push_creds(&rt);
        Ok(Box::new(SoulbeetPlugin { rt }))
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    struct NoopHost;

    impl ws::Host for NoopHost {
        fn call<'a>(&'a self, _method: &'a str, _params: Value, _timeout: Duration) -> ws::HostFut<'a> {
            Box::pin(async { Ok(Value::Null) })
        }
    }

    #[tokio::test]
    async fn event_request_routes_dialog_speaker_to_state() {
        let dir = std::env::temp_dir().join(format!("soulbeet-main-event-test-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let rt = Arc::new(Runtime::new(dir, &Map::new(), Arc::new(NoopHost)));
        let creds = |username: &str| state::Creds {
            auth_token: "t".into(),
            renewal_secret: None,
            username: username.into(),
            user_id: "u-1".into(),
            exp_at: 0,
            password: None,
        };
        {
            let mut tokens = rt.tokens.lock().unwrap();
            tokens.default = Some(creds("owner"));
            tokens.bound.insert("vp-1".into(), creds("alice"));
        }
        let plugin = SoulbeetPlugin { rt: rt.clone() };
        let payload = serde_json::json!({
            "type": "dialog.speaker",
            "speaker": {"id": "vp-1", "name": "Алиса", "profile_id": "p1", "score": 0.9, "confident": true}
        });
        assert!(plugin.request("event", payload).await.is_ok());
        assert_eq!(events::current_token(&rt).unwrap().speaker_id.as_deref(), Some("vp-1"));
        let reset = serde_json::json!({"type": "dialog.speaker", "speaker": null});
        assert!(plugin.request("event", reset).await.is_ok());
        let cur = events::current_token(&rt).unwrap();
        assert!(cur.speaker_id.is_none());
        assert_eq!(cur.creds.username, "owner");
    }

    #[test]
    fn settings_parse_station_account_and_ignore_pairing_code() {
        let cfg = Settings::from_map(&Map::from_iter([
            ("station_account".to_string(), Value::String("  vp-alice  ".into())),
            ("pairing_code".to_string(), Value::String("OLD".into())),
        ]));
        assert_eq!(cfg.station_account.as_deref(), Some("vp-alice"));
        let empty = Settings::from_map(&Map::from_iter([(
            "station_account".to_string(),
            Value::String("   ".into()),
        )]));
        assert!(empty.station_account.is_none());
        assert_eq!(Settings::default().station_account, None);
    }

    #[tokio::test]
    async fn unknown_request_method_is_error() {
        let dir = std::env::temp_dir().join(format!("soulbeet-main-test-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let rt = Arc::new(Runtime::new(dir, &Map::new(), Arc::new(NoopHost)));
        let plugin = SoulbeetPlugin { rt };
        let err = plugin.request("bogus", Value::Null).await.err().expect("неизвестный метод должен быть ошибкой");
        assert_eq!(err, "неизвестный метод");
    }

    #[tokio::test]
    async fn panel_request_methods_route() {
        let dir = std::env::temp_dir().join(format!("soulbeet-main-panel-test-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let rt = Arc::new(Runtime::new(dir, &Map::new(), Arc::new(NoopHost)));
        let plugin = SoulbeetPlugin { rt };
        let reply = plugin
            .request("panel.action", serde_json::json!({"action": "list-bindings", "step": "", "value": ""}))
            .await
            .expect("panel.action");
        assert_eq!(reply["message"], "Привязок нет.");
        let view = plugin
            .request("panel.widget.render", serde_json::json!({"id": "stat", "config": {}}))
            .await
            .expect("panel.widget.render");
        assert_eq!(view["title"], "Библиотека");
        assert!(view["blocks"].as_array().unwrap().is_empty());
        let err = plugin
            .request("panel.widget.action", serde_json::json!({"id": "stat", "action": "reset"}))
            .await
            .err()
            .expect("у виджетов нет действий");
        assert!(err.contains("неизвестное действие"));
        let err = plugin
            .request("panel.action", serde_json::json!({"action": "bogus", "step": "", "value": ""}))
            .await
            .err()
            .expect("неизвестное действие");
        assert!(err.contains("неизвестное действие"));
    }
}
