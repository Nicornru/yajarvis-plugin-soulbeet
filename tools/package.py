#!/usr/bin/env python3
"""Проверяет манифест, иконку и ELF и упаковывает плагин Soulbeet под
arm64, armv7 и android-arm64 (Станция 1 / Android).

Запуск из каталога soulbeet после сборки всех таргетов:
    cargo build --release --target aarch64-unknown-linux-musl
    cargo build --release --target armv7-unknown-linux-musleabihf
    cargo build --release --target aarch64-linux-android   # NDK clang, см. README
    python3 tools/package.py           # проверить и собрать dist/
    python3 tools/package.py --check   # только проверить, ничего не писать
"""

import hashlib
import json
import os
import re
import struct
import sys
import zipfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ARCHES = [
    ("arm64", "aarch64-unknown-linux-musl", 183),
    ("armv7", "armv7-unknown-linux-musleabihf", 40),
    ("android-arm64", "aarch64-linux-android", 183),
]
ICON_MAX = 16 * 1024
ICON_NAME_RE = re.compile(r"[a-z0-9_-]{1,32}\.svg")
SVG_WS = b" \t\n\r\x0b\x0c"
SVG_BANNED = (
    b"<script",
    b"javascript:",
    b"<foreignobject",
    b"<iframe",
    b"<object",
    b"<embed",
    b"<!entity",
    b"<!doctype",
    b'href="http',
    b"href='http",
    b'href="//',
    b"href='//",
    b"url(http",
    b"url(//",
    b'url("http',
    b"url('http",
    b"@import",
)


def fail(message):
    raise SystemExit(f"ошибка: {message}")


def load_manifest():
    path = os.path.join(ROOT, "plugin.json")
    try:
        with open(path, encoding="utf-8") as f:
            manifest = json.load(f)
    except (OSError, ValueError) as e:
        fail(f"не удалось прочитать plugin.json: {e}")
    if not isinstance(manifest, dict):
        fail("plugin.json должен быть JSON-объектом")
    name = manifest.get("main")
    if (
        not isinstance(name, str)
        or not name
        or "/" in name
        or "\\" in name
        or ".." in name
    ):
        fail("plugin.json: main должен быть именем файла в корне пакета")
    return manifest


def safe_svg(data):
    """Зеркало jarvis::plugins::safe_svg: без скриптов, событий и внешних ссылок."""
    try:
        low = data.decode("utf-8").lower()
    except UnicodeDecodeError:
        return False
    head = low.lstrip("\ufeff").lstrip()
    if not (head.startswith("<svg") or head.startswith("<?xml")) or "<svg" not in low:
        return False
    raw = low.encode("utf-8")
    if any(b in raw for b in SVG_BANNED):
        return False
    for i in range(1, max(1, len(raw) - 2)):
        if raw[i - 1] in SVG_WS and raw[i] == ord("o") and raw[i + 1] == ord("n"):
            rest = raw[i + 2 :]
            letters = 0
            while letters < len(rest) and ord("a") <= rest[letters] <= ord("z"):
                letters += 1
            after = next((c for c in rest[letters:] if c not in SVG_WS), None)
            if letters > 0 and after == ord("="):
                return False
    return True


def validate():
    """Общая проверка для --check и сборки: манифест, иконка и все 3 ELF."""
    manifest = load_manifest()
    name = manifest["main"]

    icon = manifest.get("icon")
    if (
        not isinstance(icon, str)
        or not icon.endswith(".svg")
        or not ICON_NAME_RE.fullmatch(icon)
    ):
        fail(
            "plugin.json: icon должен указывать на свой SVG в корне пакета (например, icon.svg)"
        )
    icon_path = os.path.join(ROOT, icon)
    if not os.path.isfile(icon_path):
        fail(f"в корне плагина нет иконки {icon}")
    try:
        with open(icon_path, "rb") as f:
            icon_bytes = f.read(ICON_MAX + 1)
    except OSError as e:
        fail(f"не удалось прочитать иконку {icon}: {e}")
    if len(icon_bytes) > ICON_MAX:
        fail(f"иконка {icon} больше 16 КБ")
    if not safe_svg(icon_bytes):
        fail(
            f"иконка {icon} не проходит проверку безопасного SVG (скрипты, события, внешние ссылки)"
        )

    binaries = []
    for arch, target, machine in ARCHES:
        bin_path = os.path.join(ROOT, "target", target, "release", name)
        rel = os.path.relpath(bin_path, ROOT)
        if not os.path.isfile(bin_path):
            fail(
                f"{arch}: нет бинарника {rel} — соберите cargo build --release --target {target}"
            )
        try:
            with open(bin_path, "rb") as f:
                head = f.read(64)
        except OSError as e:
            fail(f"{arch}: не удалось прочитать {rel}: {e}")
        if head[:4] != b"\x7fELF":
            fail(f"{arch}: {rel} не ELF")
        if len(head) < 20:
            fail(f"{arch}: {rel} слишком короткий для ELF-заголовка")
        got = struct.unpack_from("<H", head, 18)[0]
        if got != machine:
            fail(f"{arch}: ожидался e_machine {machine}, а в {rel} {got}")
        binaries.append((arch, bin_path, machine))
    return manifest, icon, icon_bytes, binaries


def main(argv):
    if len(argv) > 2 or (len(argv) == 2 and argv[1] != "--check"):
        fail("использование: package.py [--check]")
    check_only = len(argv) == 2
    manifest, icon, icon_bytes, binaries = validate()
    name = manifest["main"]

    if check_only:
        print(
            f"ok: plugin.json, {icon} ({len(icon_bytes)} байт) и ELF для {', '.join(a for a, _, _ in binaries)}"
        )
        return

    dist = os.path.join(ROOT, "dist")
    os.makedirs(dist, exist_ok=True)
    for arch, bin_path, _ in binaries:
        out = os.path.join(dist, f"jarvis-plugin-{arch}.zip")
        m = dict(manifest)
        m["arch"] = arch
        with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
            z.writestr(
                "plugin.json", json.dumps(m, ensure_ascii=False, indent=2) + "\n"
            )
            z.write(bin_path, name)
            z.writestr(icon, icon_bytes)
        with zipfile.ZipFile(out) as z:
            print("zip:", out, os.path.getsize(out), "байт;", z.namelist())

    sums = []
    for arch, _, _ in binaries:
        path = os.path.join(dist, f"jarvis-plugin-{arch}.zip")
        with open(path, "rb") as f:
            digest = hashlib.sha256(f.read()).hexdigest()
        sums.append(f"{digest}  jarvis-plugin-{arch}.zip")
    sums_path = os.path.join(dist, "SHA256SUMS")
    with open(sums_path, "w", encoding="ascii", newline="\n") as f:
        f.write("\n".join(sums) + "\n")
    print("sums:", sums_path)


if __name__ == "__main__":
    main(sys.argv)
