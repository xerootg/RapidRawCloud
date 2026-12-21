#!/usr/bin/env python3
"""Fork invariants that an upstream merge can silently undo.

Upstream merges resolve `src-tauri/tauri.conf.json` and the Android manifest
by hand, and taking upstream's side of either file breaks cloud features with
no build or test failure:

- The `plugins.deep-link` block. Without a `mobile` entry,
  tauri-plugin-deep-link's Android side drops every incoming intent, so the
  "Pair with cloud" redirect `rapidraw://auth-callback` opens the app but never
  reaches it (lost once in the v1.7.2 merge, first fixed in 599682a1).
- The absence of `app.security.capabilities`. With an explicit list, only the
  named capabilities apply, so the sync-only `capabilities/sync/sync.json` is
  never loaded and every `plugin:rrcloud` command is denied
  (docs/UPSTREAM_TOUCHES.md, tauri.conf.json row).
- The `rapidraw://auth-callback` intent filter in the checked-in Android
  manifest.

Stdlib only, so CI needs nothing but python3. Run from the repo root.
"""

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CONF = ROOT / "src-tauri" / "tauri.conf.json"
MANIFEST = ROOT / "src-tauri" / "gen" / "android" / "app" / "src" / "main" / "AndroidManifest.xml"
SCHEME = "rapidraw"
HOST = "auth-callback"


def check_conf(conf: dict) -> list[str]:
    errors = []
    deep_link = conf.get("plugins", {}).get("deep-link", {})
    mobile = deep_link.get("mobile", [])
    if not any(
        SCHEME in (entry.get("scheme") or []) and entry.get("host") == HOST
        for entry in mobile
        if isinstance(entry, dict)
    ):
        errors.append(
            f"{CONF.relative_to(ROOT)}: plugins.deep-link.mobile has no "
            f'{{"scheme": ["{SCHEME}"], "host": "{HOST}"}} entry; Android drops the '
            "Pair with cloud redirect without it"
        )
    if "capabilities" in conf.get("app", {}).get("security", {}):
        errors.append(
            f"{CONF.relative_to(ROOT)}: app.security.capabilities must not be set; "
            "an explicit list disables the sync capability (capabilities/sync/sync.json)"
        )
    return errors


def check_manifest(text: str) -> list[str]:
    if f'android:scheme="{SCHEME}"' in text and f'android:host="{HOST}"' in text:
        return []
    return [
        f"{MANIFEST.relative_to(ROOT)}: no intent filter for {SCHEME}://{HOST}; "
        "the Pair with cloud redirect cannot open the app"
    ]


def main() -> int:
    errors = check_conf(json.loads(CONF.read_text()))
    errors += check_manifest(MANIFEST.read_text())
    for error in errors:
        print(f"::error::{error}")
    if not errors:
        print("fork config invariants hold")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
