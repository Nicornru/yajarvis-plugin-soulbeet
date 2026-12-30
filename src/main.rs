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

#[derive(Clone, serde::Deserialize)]
#[serde(default)]
struct Settings {
    url_lan: String,
    url_public: String,
    pairing_code: Option<String>,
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
            pairing_code: None,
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
    api: Arc<api::SoulbeetClient>,
    orders: Arc<ws::OrderRegistry>,
    host: Arc<dyn ws::Host>,
}

impl Runtime {
    fn new(dir: PathBuf, settings: &Map<String, Value>, host: Arc<dyn ws::Host>) -> Self {
        let tokens = state::load_json(&dir.join("tokens.json")).unwrap_or_default();
        let cfg = Settings::from_map(settings);
        let api = api::SoulbeetClient::new(&cfg.url_lan, &cfg.url_public);
        Self {
            dir,
            cfg: RwLock::new(cfg),
            tokens: Arc::new(Mutex::new(tokens)),
            api: Arc::new(api),
            orders: Arc::new(ws::OrderRegistry::new()),
            host,
        }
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
    }

    fn request(&self, method: &str, params: Value) -> Response<'_> {
        let rt = self.rt.clone();
        let method = method.to_string();
        Box::pin(async move {
            match method.as_str() {
                "tool" => tools::handle(&rt, params).await,
                _ => Err("неизвестный метод".into()),
            }
        })
    }

    fn stop(&self) {}
}

/// Фоновые воркеры: WebSocket событий загрузок Soulbeet (refresh токенов — Task 9).
fn spawn_workers(rt: Arc<Runtime>, host: HostLink) {
    ws::WsWorker::spawn(
        rt.api.clone(),
        rt.orders.clone(),
        host,
        rt.tokens.clone(),
        rt.dir.join("tokens.json"),
    );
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
    async fn unknown_request_method_is_error() {
        let dir = std::env::temp_dir().join(format!("soulbeet-main-test-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let rt = Arc::new(Runtime::new(dir, &Map::new(), Arc::new(NoopHost)));
        let plugin = SoulbeetPlugin { rt };
        let err = plugin.request("bogus", Value::Null).await.err().expect("неизвестный метод должен быть ошибкой");
        assert_eq!(err, "неизвестный метод");
    }
}
