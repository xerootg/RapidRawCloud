#!/usr/bin/env python3
"""Fork invariants that an upstream merge can silently undo.

Upstream merges resolve `src-tauri/tauri.conf.json` and the Android manifest
by hand, and taking upstream's side of either file breaks cloud features with
no build or test failure:

- The `plugins.deep-link` block. Without a `mobile` entry matching
  `rapidraw://auth-callback`, tauri-plugin-deep-link's Android side drops
  every incoming intent, so the "Pair with cloud" redirect opens the app but
  never reaches it (added by 599682a1, dropped by the 104a5e34 merge).
- A non-empty `app.security.capabilities` list. Only the named capabilities
  then apply, so the sync-only `capabilities/sync/sync.json` is never loaded
  and every `plugin:rrcloud` command is denied (docs/UPSTREAM_TOUCHES.md,
  tauri.conf.json row).
- The `rapidraw://auth-callback` intent filter in the checked-in Android
  manifest.

Both config keys are guarded in `tauri.conf.json` only: a platform config
(`tauri.<platform>.conf.json` or `Tauri.<platform>.toml`), which Tauri merges
over it, may not touch either.

The check covers what decides whether the callback is delivered: the plugin's
matching rules and the intent filter's own. It does not model the rest of the
manifest.

Stdlib only, so CI needs nothing but python3. The cases this must catch are
pinned by test_check_fork_config.py beside it.
"""

import json
import sys
import tomllib
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SRC_TAURI = ROOT / "src-tauri"
CONF = "tauri.conf.json"
MANIFEST = "gen/android/app/src/main/AndroidManifest.xml"
PLATFORM_CONFS = ("tauri.*.conf.json", "Tauri.*.toml")
SCHEME = "rapidraw"
HOST = "auth-callback"
ANDROID = "{http://schemas.android.com/apk/res/android}"
# The callback's path is empty and it names no port, so an entry or <data>
# element carrying any of these never matches it.
PATH_KEYS = ("path", "pathPattern", "pathPrefix", "pathSuffix")
DATA_KEYS = PATH_KEYS + ("pathAdvancedPattern", "port")


def mapping(parent: dict, key: str) -> dict:
    """`parent[key]` when it is an object, else `{}` (unset, null or malformed)."""
    value = parent.get(key)
    return value if isinstance(value, dict) else {}


def check_conf(conf: dict, name: str) -> list[str]:
    errors = []
    mobile = mapping(mapping(conf, "plugins"), "deep-link").get("mobile")
    entries = mobile if isinstance(mobile, list) else []
    if not any(
        isinstance(entry, dict)
        and isinstance(entry.get("scheme"), list)
        and SCHEME in entry["scheme"]
        and entry.get("host") == HOST
        and not any(entry.get(key) for key in PATH_KEYS)
        for entry in entries
    ):
        errors.append(
            f"{name}: plugins.deep-link.mobile has no "
            f'{{"scheme": ["{SCHEME}"], "host": "{HOST}"}} entry; Android drops the '
            "Pair with cloud redirect without it"
        )
    capabilities = mapping(mapping(conf, "app"), "security").get("capabilities")
    if capabilities is None:
        capabilities = []  # absent and [] both mean "every capability build.rs loads"
    if not isinstance(capabilities, list) or capabilities:
        errors.append(
            f"{name}: app.security.capabilities must be unset or []; "
            "a non-empty list disables the sync capability (capabilities/sync/sync.json)"
        )
    return errors


def platform_overrides(conf: dict) -> list[str]:
    """Guarded config keys a platform config would change.

    Tauri merges it over `tauri.conf.json` with JSON Merge Patch (RFC 7396),
    where a null deletes the key it names.
    """
    plugins = conf.get("plugins", {})
    touches = (
        ("plugins.deep-link", not isinstance(plugins, dict) or "deep-link" in plugins),
        (
            "app.security.capabilities",
            "capabilities" in mapping(mapping(conf, "app"), "security"),
        ),
    )
    return [key for key, touched in touches if touched]


def check_manifest(text: str, name: str) -> list[str]:
    """Pass when one activity has an intent filter a browser's VIEW intent for
    `rapidraw://auth-callback` resolves to.

    Android matches a filter against the union of its <data> elements, so the
    scheme and the host may sit on one element or on separate ones.
    """
    missing = (
        f"{name}: no intent filter for {SCHEME}://{HOST}; "
        "the Pair with cloud redirect cannot open the app"
    )
    try:
        root = ET.fromstring(text)
    except ET.ParseError as error:
        return [f"{name}: not well-formed XML ({error})"]
    for activity in root.iter():
        if activity.tag not in ("activity", "activity-alias"):
            continue
        for intent_filter in activity.findall("intent-filter"):
            actions = {e.get(ANDROID + "name") for e in intent_filter.findall("action")}
            categories = {
                e.get(ANDROID + "name") for e in intent_filter.findall("category")
            }
            data = [e.attrib for e in intent_filter.findall("data")]
            if "android.intent.action.VIEW" not in actions:
                continue
            if not {"android.intent.category.DEFAULT", "android.intent.category.BROWSABLE"} <= categories:
                continue
            schemes = {a.get(ANDROID + "scheme") for a in data}
            hosts = {a.get(ANDROID + "host") for a in data}
            if (
                SCHEME in schemes
                and HOST in hosts
                and not any(ANDROID + key in a for a in data for key in DATA_KEYS)
            ):
                return []
    return [missing]


def read_config(path: Path) -> tuple[dict | None, str | None]:
    """The parsed config, or an error saying why it cannot be used."""
    try:
        text = path.read_text()
        conf = tomllib.loads(text) if path.suffix == ".toml" else json.loads(text)
    except (OSError, ValueError) as error:  # TOMLDecodeError is a ValueError
        return None, f"cannot read it ({error})"
    if not isinstance(conf, dict):
        return None, "its top level must be an object"
    return conf, None


def check_tree(src_tauri: Path) -> list[str]:
    """Every violation under `src-tauri`."""
    conf, error = read_config(src_tauri / CONF)
    errors = [f"src-tauri/{CONF}: {error}"] if error else check_conf(conf, f"src-tauri/{CONF}")

    try:
        manifest = (src_tauri / MANIFEST).read_text()
    except OSError as error:
        errors.append(f"src-tauri/{MANIFEST}: cannot read it ({error})")
    else:
        errors += check_manifest(manifest, f"src-tauri/{MANIFEST}")

    for pattern in PLATFORM_CONFS:
        for path in sorted(src_tauri.glob(pattern)):
            conf, error = read_config(path)
            name = f"src-tauri/{path.name}"
            if error:
                errors.append(f"{name}: {error}")
                continue
            overrides = platform_overrides(conf)
            if overrides:
                errors.append(
                    f"{name}: must not touch {', '.join(overrides)}; "
                    "it is merged over tauri.conf.json and would undo the checks above"
                )
    return errors


def main() -> int:
    errors = check_tree(SRC_TAURI)
    for error in errors:
        print(f"::error::{error}")
    if not errors:
        print("fork config invariants hold")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
