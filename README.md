# Soulbeet — плагин YaJarvis

Rust-плагин для голосового доступа к **Soulbeet** (Soulseek через slskd,
библиотека и воспроизведение через Navidrome). Работает в паре с Lua-плагином
**`soulbeet-navidrome`** (≥ 1.2.0): Soulbeet-плагин — «мозг» (заказ и загрузка
музыки, moods, статус, импорт плейлистов, умный плейлист, привязка голосов к
аккаунтам, выдача Subsonic-кредов и волны), `soulbeet-navidrome` — плеер
(воспроизведение, очереди, обложки, поиск по библиотеке).

## Что умеет

### Голосовые инструменты (LLM)

- `soulbeet_order(artist, title, user_confirmed)` — заказ трека и включение,
  когда он скачается. Нужно явное согласие (`user_confirmed=true`); при
  `on_missing="ask"` без него возвращает подсказку «спроси пользователя».
  Имеющийся трек включается сразу; пока трек качается, играет похожее (по
  `while_downloading`).
- `mood_session` — до 50 треков под настроение через `/api/vibe/preview`
  (энергия, BPM, настроения, стили, ротация), ставит их вперемешку через
  `play_ids` плеера и запоминает число найденных для виджета «Библиотека».
- `downloads_status` — активные заказы и задания импорта плейлистов.
- `import_playlist(url, name?)` — импорт по ссылке (preview → commit), счётчики:
  в библиотеке / в очереди / отклонено.
- `soulbeet_smart_playlist(tracks, shuffle)` — при включённом
  `smart_playlist_enabled` проверяет треки поиском в Navidrome (4 с на трек),
  убирает дубли, найденные ставит в очередь, промахи и лишние сверх лимита
  возвращает для замены.

### Фон и связка с soulbeet-navidrome

- **WebSocket-воркер** слушает `/api/downloads/updates`: готовый трек включает
  через `play_ids` плеера (запущенное плагином похожее заменяет без вопроса;
  при занятом плеере сообщает через `say`), об ошибке загрузки говорит голосом.
  При 401 токен владельца продлевается по HTTP, соединение переподключается.
- **Продление токенов** раз в сутки, если до истечения ≤ 7 дней; `tokens.json`
  сохраняется атомарно.
- **Креды Subsonic для плеера**: при смене аккаунта/токена плагин пушит
  пейлоад `proto:1` в `soulbeet-navidrome` (`creds_update`); плеер также может
  запросить его сам (`soulbeet_creds`) и взять волну (`soulbeet_wave`).
  Оба инструмента доступны только вызову от `soulbeet-navidrome`.
- **Волна** («включи музыку», плейлист-запросы) отдаётся плеером на
  `soulbeet_wave`; воспроизведение, поиск по библиотеке и очередь —
  в `soulbeet-navidrome`.

## Требования

- Ядро **YaJarvis ≥ 0.11.10 на всех станциях** (SDK v0.11.10, `dialog.speaker`,
  event-рассылка).
- Soulbeet с slskd и Navidrome; для мультиаккаунта — household-пользователи
  в Soulbeet.
- Плагин-плеер **`soulbeet-navidrome` ≥ 1.2.0** (Lua; инструменты `play_ids` /
  `enqueue_ids` / `state` / `creds_update`, воспроизведение и волна).
- Манифест: `kind: "rust"`, `api: 2`, `types: ["music", "tools"]`,
  `min_core: "0.11.10"`, `depends: ["soulbeet-navidrome"]`, `provides:
  ["tools", "events"]`, `permissions: ["tools", "events", "plugins", "say"]` —
  инструменты, событие `dialog.speaker`, вызов инструментов `navidrome`,
  голосовые уведомления. Живая страница (`page_render`) отдаёт `tone` и
  `refresh_s: 30` (0.11.10).

## Установка и обновление

ZIP из GitHub Releases ставится и обновляется через веб-панель YaJarvis
(«Плагины» → установить/обновить из файла):

- `jarvis-plugin-arm64.zip` — станции arm64 (aarch64/musl);
- `jarvis-plugin-armv7.zip` — станции armv7 (armhf/musl);
- `jarvis-plugin-android-arm64.zip` — Станция 1 (Android, форк ядра `android-station1`:
  он принимает `arch: "android-arm64"`; стоковое ядро — только `arm64`/`armv7`).

В ZIP лежат `plugin.json` (с подставленным `arch`), бинарник `soulbeet` и
`icon.svg`. После установки заполните настройки и нажмите «Проверить
соединение».

## Настройки

| Ключ | Тип | По умолч. | Описание |
|---|---|---|---|
| `url_lan` | text | — | Локальный адрес, напр. `http://IP-адрес:3000`; пробуется первым. |
| `url_public` | text | — | Внешний адрес, напр. `https://soulbeet.example.com`; запасной, нужен публичный HTTPS с валидным сертификатом. |
| `username` | text | — | Логин аккаунта владельца по умолчанию. |
| `password` | password | — | Пароль владельца (вход и продление токена). |
| `station_account` | select | — | Аккаунт станции: чей аккаунт Soulbeet использовать для колонки по умолчанию (владелец или привязанный пользователь). Пусто — владелец. |
| `on_missing` | select | `ask` | Нет трека в библиотеке: `ask` — спрашивать, `always` — качать сразу, `nothing` — не качать. |
| `while_downloading` | select | `similar` | Пока трек качается: `similar` — включить похожее, `silent` — ждать, `ask` — спросить. |
| `smart_playlist_enabled` | bool | `false` | Разрешить умный плейлист. |
| `smart_playlist_length` | number | `15` | Максимум треков в умном плейлисте (1–30). |

Принимаются `http://` и `https://`; TLS — rustls + webpki-roots (самоподписанные
сертификаты не подходят). WebSocket: `ws://` для HTTP, `wss://` для HTTPS.

## Кнопки панели

- `check-connection` «Проверить соединение» — проверяет токен (`/api/auth/me`)
  или входит по логину и паролю, делает `bootstrap`, сохраняет токен владельца.
- `downloads-status` «Статус загрузок» — активные заказы и импорт плейлистов.
- `import-playlist` «Импортировать плейлист» — мастер: `url` → `name` (пусто —
  название из источника) → commit и счётчики.
- `bind-user` «Привязать пользователя» — мастер: голосовой пользователь из
  `voiceprints.json` → логин и пароль его аккаунта Soulbeet → `login`; токен
  (и пароль для авто-релогина) сохраняется в `tokens.json` под id пользователя.
- `list-bindings` «Привязки» — пользователь → логин и id Soulbeet (без токенов).
- `unbind-user` «Отвязать пользователя» — удаляет привязку.

Кнопка **«Обновить миксы» пока не реализована** (нужен отдельный триггер
обновления миксов — отложено).

## Виджеты

- `progress` «Загрузки» (15 с): активные заказы текущего запуска — процент
  **по стадиям** (acquiring/importing/indexing), не по байтам — и активные
  задания импорта из Soulbeet. Нет активных — пустые блоки, панель пишет
  «Нет данных от плагина.»
- `stat` «Библиотека» (60 с): число треков последнего `mood_session` и название
  подборки. До первой mood-сессии и после перезапуска — «Нет данных от
  плагина.»

## Голосовые сценарии

- «Включи <исполнитель> — <трек>»: ассистент проверяет Navidrome; если трека
  нет — по `on_missing` спрашивает разрешение, качает сразу или отказывает.
  После явного «да» — `soulbeet_order` с `user_confirmed=true`; на время
  загрузки похожее/тишина/вопрос по `while_downloading`; готовый трек
  включается сам (или звучит сообщение).
- «Включи спокойное / под настроение» — `mood_session`; «что с загрузками?» —
  `downloads_status`; «импортируй плейлист <ссылка>» — `import_playlist`;
  «собери плейлист для тренировки» — `soulbeet_smart_playlist` (LLM предлагает
  треки, плагин проверяет их в Navidrome и ставит найденные).
- «Включи дневной микс», «включи музыку» — волна через `soulbeet_wave`,
  воспроизводит `soulbeet-navidrome`.

**Мультиаккаунт по голосу.** Ядро шлёт `dialog.speaker` с уверенно опознанным
voiceprint-id. Если для него есть привязка в `tokens.json`, заказы/moods/импорт/
умный плейлист идут от его аккаунта Soulbeet, иначе — от аккаунта владельца
(или `station_account`, если выбран). При 401 персонального токена выполняется
авто-релогин по сохранённому паролю; если пароль на сервере сменился — явная
ошибка «пользователя нужно перепривязать», без тихого отката.
`dialog.ended` или неуверенное совпадение возвращают аккаунт по умолчанию.

## Безопасность и состояние

- `tokens.json` в каталоге данных плагина: `default` (владелец) и `bound`
  (ключ — voiceprint-id). Запись атомарная (tmp + `fsync` + `rename`), на Unix
  права `0600`.
- Для привязанных пользователей в `tokens.json` хранятся токен, секрет
  продления и пароль (для авто-релогина при 401). Логин/пароль владельца — в
  настройках ядра.
- Токены и коды не попадают в сообщения панели и логи (ошибки чистятся от
  секретов). Не делитесь `tokens.json` и логами с токенами.
- Продление токенов раз в сутки; при неудаче токен остаётся прежним, следующая
  попытка через сутки.
- Адреса: сначала `url_lan`, при недоступности — `url_public` (для HTTP и
  WebSocket).

## Сборка и проверка

Нужны Rust stable, Python 3 (stdlib), доступ к git-зависимости
`jarvis-plugin-sdk` из `newfpv/YaJarvis`; для musl с TLS (ring) — кросс-C-
компилятор, для Android — NDK r25+.

```bash
cargo test --locked

rustup target add aarch64-unknown-linux-musl armv7-unknown-linux-musleabihf aarch64-linux-android
CC_aarch64_unknown_linux_musl=aarch64-linux-gnu-gcc \
  cargo build --release --locked --target aarch64-unknown-linux-musl
CC_armv7_unknown_linux_musleabihf=arm-linux-gnueabihf-gcc \
  cargo build --release --locked --target armv7-unknown-linux-musleabihf

ndk=/opt/android-ndk-r25c
clang=$ndk/toolchains/llvm/prebuilt/linux-x86_64/bin/aarch64-linux-android23-clang
CC_aarch64_linux_android=$clang AR_aarch64_linux_android=$(dirname $clang)/llvm-ar \
  CARGO_TARGET_AARCH64_LINUX_ANDROID_LINKER=$clang \
  cargo build --release --locked --target aarch64-linux-android

python3 tools/package.py --check   # только проверка, ничего не пишет
python3 tools/package.py           # dist/*.zip + dist/SHA256SUMS
```

На Windows: `python tools\package.py --check`, тесты —
`cargo +stable-x86_64-pc-windows-gnu test --locked`. `--check` проверяет
манифест, иконку (≤16 КБ, safe SVG) и ELF/e_machine всех трёх бинарников.

## Релиз

`.github/workflows/release.yml` запускается на тег `v*` и вручную
(`workflow_dispatch`): `cargo test --locked`, установка
`gcc-aarch64-linux-gnu`/`gcc-arm-linux-gnueabihf` для ring, сборка трёх
таргетов (musl + `aarch64-linux-android` через NDK), `tools/package.py`,
артефакты `jarvis-plugin-{arm64,armv7,android-arm64}.zip` и `SHA256SUMS`; на
теге — `gh release create`. Для публикации нужны git-remote и push тега
(`git tag v0.1.0 && git push origin v0.1.0`). Сейчас remote не настроен, тег и
релиз `v0.1.0` не создавались.

## Ограничения и что не проверено

- Приёмка на живом железе (Tasks 12–13) не проводилась: станции, реальные
  Soulbeet/slskd/Navidrome, голос и привязка голосов не проверены end-to-end.
- Прогресс заказов — по стадиям, не по байтам; разбор полей заданий импорта —
  эвристика, требует проверки на реальном ответе Soulbeet.
- Виджет «Библиотека» скрыт до первой mood-сессии в текущем запуске.
- Кнопки «Обновить миксы» нет.
- WebSocket слушает события загрузок под токеном владельца (`default`); если
  Soulbeet ограничивает события по пользователю, заказы привязанных
  пользователей могут не получать событие готовности — проверить live.
- Кросс-компиляция с TLS (ring) в Actions не запускалась (workflow не пушился);
  первый прогон на теге нужно проверить.
- Ошибки продления токенов повторяются раз в сутки.
- HTTPS/WSS на живом Soulbeet не проверены (TLS добавлен в `e0e890f`).

## Кредиты

- Платформа и API плагинов: [newfpv/YaJarvis](https://github.com/newfpv/YaJarvis) —
  plugin SDK, Rust-рантайм, `docs/PLUGIN-AGENT.md`.
- Мультиаккаунт по голосу (событие `dialog.speaker`, мастер привязки, действия
  `bind-user` / `list-bindings` / `unbind-user`) сделан по образцу плагина
  [xpoh697/yajarvis-plugin-music-assistant](https://github.com/xpoh697/yajarvis-plugin-music-assistant)
  (MIT, © 2026 xpoh697).
