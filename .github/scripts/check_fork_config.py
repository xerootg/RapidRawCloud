#!/usr/bin/env python3
"""Fork invariants that an upstream merge can silently undo.

Upstream merges resolve `src-tauri/tauri.conf.json` and the Android manifest
by hand, and taking upstream's side of either file breaks cloud features with
no build or test failure:

- The `plugins.deep-link` block. Without a `mobile` entry matching
  `rapidraw://auth-callback`, tauri-plugin-deep-link's Android side drops
  every incoming intent, so the "Pair with cloud" redirect opens the app but
  never reaches it (added by 599682a1, dropped by the 104a5e34 merge).
- The absence of `app.security.capabilities`. With a non-empty list, only the
  named capabilities apply, so the sync-only `capabilities/sync/sync.json` is
  never loaded and every `plugin:rrcloud` command is denied
  (docs/UPSTREAM_TOUCHES.md, tauri.conf.json row).
- The `rapidraw://auth-callback` intent filter in the checked-in Android
  manifest.

Both config keys must live in `tauri.conf.json`: a `tauri.<platform>.conf.json`
may not override either.

Stdlib only, so CI needs nothing but python3. The cases this must catch are
pinned by test_check_fork_config.py beside it.
"""

import json
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SRC_TAURI = ROOT / "src-tauri"
CONF = SRC_TAURI / "tauri.conf.json"
MANIFEST = (
    SRC_TAURI / "gen" / "android" / "app" / "src" / "main" / "AndroidManifest.xml"
)
SCHEME = "rapidraw"
HOST = "auth-callback"
ANDROID = "{http://schemas.android.com/apk/res/android}"
# The callback's path is empty, so an entry or <data> element carrying any of
# these never matches it.
PATH_KEYS = ("path", "pathPattern", "pathPrefix", "pathSuffix")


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
    """Guarded config keys set by a `tauri.<platform>.conf.json`.

    Tauri merges that file over `tauri.conf.json`, so either key there wins
    over the values check_conf approved.
    """
    overrides = []
    if "deep-link" in mapping(conf, "plugins"):
        overrides.append("plugins.deep-link")
    if "capabilities" in mapping(mapping(conf, "app"), "security"):
        overrides.append("app.security.capabilities")
    return overrides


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
                and not any(ANDROID + key in a for a in data for key in PATH_KEYS)
            ):
                return []
    return [missing]


def main() -> int:
    errors = check_conf(json.loads(CONF.read_text()), CONF.relative_to(ROOT).as_posix())
    errors += check_manifest(
        MANIFEST.read_text(), MANIFEST.relative_to(ROOT).as_posix()
    )
    for path in sorted(SRC_TAURI.glob("tauri.*.conf.json")):
        overrides = platform_overrides(json.loads(path.read_text()))
        if overrides:
            errors.append(
                f"{path.relative_to(ROOT).as_posix()}: must not set {', '.join(overrides)}; "
                "it is merged over tauri.conf.json and would undo the checks above"
            )
    for error in errors:
        print(f"::error::{error}")
    if not errors:
        print("fork config invariants hold")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
