//! Файлы состояния в каталоге данных плагина (cwd): токены Soulbeet по аккаунтам.
//! Секреты не логируются: у Creds/Tokens намеренно нет Debug.
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::collections::HashMap;
use std::io::Write;
use std::path::Path;

#[derive(Clone, Serialize, Deserialize)]
pub struct Creds {
    pub auth_token: String,
    pub renewal_secret: Option<String>,
    pub username: String,
    pub user_id: String,
    /// Unix-время истечения JWT, секунды.
    pub exp_at: i64,
    /// Пароль Soulbeet (только у привязок, для авто-релогина; в логи не попадает).
    #[serde(default)]
    pub password: Option<String>,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Tokens {
    pub default: Option<Creds>,
    /// Ключ — voiceprint-пользователь (id из dialog.speaker).
    pub bound: HashMap<String, Creds>,
}

/// Атомарная запись JSON: tmp-файл (0600 на unix) + rename поверх целевого.
#[allow(dead_code)] // запись токенов подключат задачи 6–9; сейчас покрыта тестами
pub fn save_json_atomic<T: Serialize>(path: &Path, value: &T) -> Result<(), String> {
    let bytes = serde_json::to_vec_pretty(value).map_err(|e| e.to_string())?;
    let tmp = path.with_extension("tmp");
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    {
        let mut file = opts.open(&tmp).map_err(|e| format!("запись {}: {e}", tmp.display()))?;
        file.write_all(&bytes).map_err(|e| format!("запись {}: {e}", tmp.display()))?;
        file.sync_all().map_err(|e| format!("запись {}: {e}", tmp.display()))?;
    }
    #[cfg(unix)]
    {
        // tmp мог остаться от прошлого запуска с другими правами — доводим до 0600.
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
    }
    std::fs::rename(&tmp, path).map_err(|e| {
        let _ = std::fs::remove_file(&tmp);
        format!("переименование {}: {e}", path.display())
    })
}

/// Читает JSON; нет файла или он битый/не той формы — None.
pub fn load_json<T: DeserializeOwned>(path: &Path) -> Option<T> {
    let bytes = std::fs::read(path).ok()?;
    serde_json::from_slice(&bytes).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn temp_path(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("soulbeet-test-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir.join("tokens.json")
    }

    fn creds(token: &str, username: &str) -> Creds {
        Creds {
            auth_token: token.into(),
            renewal_secret: Some("renew-secret".into()),
            username: username.into(),
            user_id: "u-1".into(),
            exp_at: 1_900_000_000,
            password: None,
        }
    }

    #[test]
    fn save_then_load_roundtrips_tokens() {
        let path = temp_path("roundtrip");
        let mut tokens = Tokens::default();
        tokens.default = Some(creds("jwt-default", "owner"));
        let mut alice = creds("jwt-alice", "alice");
        alice.password = Some("pw-alice".into());
        tokens.bound.insert("vp-alice".into(), alice);

        save_json_atomic(&path, &tokens).unwrap();
        assert!(path.is_file());
        assert!(!path.with_extension("tmp").exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        let loaded: Tokens = load_json(&path).expect("tokens load");
        let default = loaded.default.expect("default creds");
        assert_eq!(default.auth_token, "jwt-default");
        assert_eq!(default.renewal_secret.as_deref(), Some("renew-secret"));
        assert_eq!(default.username, "owner");
        assert_eq!(default.user_id, "u-1");
        assert_eq!(default.exp_at, 1_900_000_000);
        let alice = loaded.bound.get("vp-alice").expect("bound creds");
        assert_eq!(alice.auth_token, "jwt-alice");
        assert_eq!(alice.username, "alice");
        assert_eq!(alice.password.as_deref(), Some("pw-alice"));

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn save_overwrites_existing_file() {
        let path = temp_path("overwrite");
        save_json_atomic(&path, &Tokens::default()).unwrap();
        let mut tokens = Tokens::default();
        tokens.default = Some(creds("jwt-new", "owner"));
        save_json_atomic(&path, &tokens).unwrap();
        let loaded: Tokens = load_json(&path).expect("tokens load");
        assert_eq!(loaded.default.unwrap().auth_token, "jwt-new");
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn corrupt_or_missing_file_is_none() {
        let path = temp_path("corrupt");
        assert!(load_json::<Tokens>(&path).is_none());
        std::fs::write(&path, b"{not json").unwrap();
        assert!(load_json::<Tokens>(&path).is_none());
        std::fs::write(&path, b"{\"bound\": 42}").unwrap();
        assert!(load_json::<Tokens>(&path).is_none());
        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }
}
