#!/usr/bin/env python3
"""Regression cases for check_fork_config.py: python3 .github/scripts/test_check_fork_config.py"""

import importlib.util
import json
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

sys.dont_write_bytecode = True  # loading the script below would else leave a __pycache__/

_SCRIPT = Path(__file__).with_name("check_fork_config.py")
_spec = importlib.util.spec_from_file_location("check_fork_config", _SCRIPT)
check = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(check)

CONF = "src-tauri/tauri.conf.json"
DEEP_LINK = {"mobile": [{"scheme": ["rapidraw"], "host": "auth-callback"}]}
GOOD_CONF = {"plugins": {"deep-link": DEEP_LINK}}
NS = 'xmlns:android="http://schemas.android.com/apk/res/android"'
VIEW = '<action android:name="android.intent.action.VIEW" />'
CATEGORIES = (
    '<category android:name="android.intent.category.DEFAULT" />'
    '<category android:name="android.intent.category.BROWSABLE" />'
)
ONE_DATA = '<data android:scheme="rapidraw" android:host="auth-callback" />'
SPLIT_DATA = '<data android:scheme="rapidraw" /><data android:host="auth-callback" />'


def manifest(*bodies: str) -> str:
    """One activity per body; each body is the inside of an intent filter."""
    activities = "".join(f"<activity><intent-filter>{b}</intent-filter></activity>" for b in bodies)
    return f"<manifest {NS}><application>{activities}</application></manifest>"


GOOD_MANIFEST = manifest(VIEW + CATEGORIES + ONE_DATA)


class ConfTest(unittest.TestCase):
    def test_deep_link_block_without_capabilities_list(self):
        self.assertEqual(check.check_conf(GOOD_CONF, CONF), [])

    def test_empty_capabilities_list_means_every_capability(self):
        conf = dict(GOOD_CONF, app={"security": {"capabilities": []}})
        self.assertEqual(check.check_conf(conf, CONF), [])

    def test_named_capabilities_disable_sync(self):
        conf = dict(GOOD_CONF, app={"security": {"capabilities": ["default"]}})
        errors = check.check_conf(conf, CONF)
        self.assertEqual(len(errors), 1)
        self.assertIn("app.security.capabilities", errors[0])

    def test_path_restriction_would_not_match_the_callback(self):
        entry = dict(DEEP_LINK["mobile"][0], pathPrefix=["/cb"])
        errors = check.check_conf({"plugins": {"deep-link": {"mobile": [entry]}}}, CONF)
        self.assertEqual(len(errors), 1)
        self.assertIn("deep-link.mobile", errors[0])

    def test_null_and_missing_containers_are_reported_not_raised(self):
        cases = ({}, {"plugins": None, "app": None}, {"plugins": {"deep-link": None}, "app": {"security": None}})
        for conf in cases:
            with self.subTest(conf=conf):
                errors = check.check_conf(conf, CONF)
                self.assertEqual(len(errors), 1)
                self.assertIn("deep-link.mobile", errors[0])

    def test_platform_config_may_not_touch_either_key(self):
        self.assertEqual(check.platform_overrides({"bundle": {}, "plugins": {"updater": {}}}), [])
        # A null deletes the key under JSON Merge Patch, so it counts as touching it.
        self.assertEqual(check.platform_overrides({"plugins": None}), ["plugins.deep-link"])
        conf = {"plugins": {"deep-link": None}, "app": {"security": {"capabilities": []}}}
        self.assertEqual(
            check.platform_overrides(conf),
            ["plugins.deep-link", "app.security.capabilities"],
        )


class ManifestTest(unittest.TestCase):
    def test_scheme_and_host_on_one_data_element(self):
        self.assertEqual(check.check_manifest(GOOD_MANIFEST, "m"), [])

    def test_scheme_and_host_on_separate_data_elements(self):
        self.assertEqual(check.check_manifest(manifest(VIEW + CATEGORIES + SPLIT_DATA), "m"), [])

    def test_single_quoted_attributes(self):
        self.assertEqual(check.check_manifest(manifest(VIEW + CATEGORIES + ONE_DATA.replace('"', "'")), "m"), [])

    def test_only_in_a_comment(self):
        text = f"<manifest {NS}><!-- {VIEW}{ONE_DATA} --></manifest>"
        self.assertEqual(len(check.check_manifest(text, "m")), 1)

    def test_scheme_and_host_in_different_filters(self):
        scheme = VIEW + CATEGORIES + '<data android:scheme="rapidraw" />'
        host = VIEW + CATEGORIES + '<data android:host="auth-callback" />'
        self.assertEqual(len(check.check_manifest(manifest(scheme, host), "m")), 1)

    def test_any_other_data_attribute(self):
        attributes = (
            'android:pathPrefix="/cb"',
            'android:pathAdvancedPattern=".*"',
            'android:port="80"',
            'android:mimeType="text/plain"',
            'android:sspPrefix="x"',
        )
        for attribute in attributes:
            with self.subTest(attribute=attribute):
                data = ONE_DATA.replace("/>", f"{attribute} />")
                self.assertEqual(len(check.check_manifest(manifest(VIEW + CATEGORIES + data), "m")), 1)

    def test_filter_a_browser_cannot_fire(self):
        default_only = '<category android:name="android.intent.category.DEFAULT" />'
        self.assertEqual(len(check.check_manifest(manifest(VIEW + default_only + ONE_DATA), "m")), 1)
        self.assertEqual(len(check.check_manifest(manifest(CATEGORIES + ONE_DATA), "m")), 1)

    def test_filter_on_a_service_does_not_count(self):
        text = f'<manifest {NS}><service><intent-filter>{VIEW}{CATEGORIES}{ONE_DATA}</intent-filter></service></manifest>'
        self.assertEqual(len(check.check_manifest(text, "m")), 1)

    def test_unparsable_manifest_fails_with_a_message(self):
        errors = check.check_manifest("<manifest><activity>", "m")
        self.assertEqual(len(errors), 1)
        self.assertIn("not well-formed", errors[0])


class TreeTest(unittest.TestCase):
    """check_tree over a whole `src-tauri`, the way the workflow runs it."""

    def tree(self, conf_text=json.dumps(GOOD_CONF), manifest_text=GOOD_MANIFEST, **extra: str) -> Path:
        root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root)
        if manifest_text is not None:
            manifest = root / check.MANIFEST
            manifest.parent.mkdir(parents=True)
            manifest.write_text(manifest_text)
        root.joinpath(check.CONF).write_text(conf_text)
        for name, text in extra.items():
            root.joinpath(name).write_text(text)
        return root

    def test_clean_tree(self):
        self.assertEqual(check.check_tree(self.tree()), [])

    def test_config_as_left_by_the_104a5e34_merge(self):
        conf = {"app": {"security": {"capabilities": ["default", "desktop-cloud", "viewer"]}}}
        errors = check.check_tree(self.tree(json.dumps(conf)))
        self.assertEqual(len(errors), 2)

    def test_platform_config_that_leaves_the_keys_alone(self):
        other = '{"bundle": {}, "plugins": {"updater": {}}}'
        self.assertEqual(check.check_tree(self.tree(**{"tauri.linux.conf.json": other})), [])

    def test_platform_config_that_deletes_or_overrides_a_key(self):
        for name, text in (
            ("tauri.linux.conf.json", '{"plugins": null}'),
            ("tauri.macos.conf.json", '{"app": {"security": {"capabilities": []}}}'),
        ):
            with self.subTest(file=name):
                errors = check.check_tree(self.tree(**{name: text}))
                self.assertEqual(len(errors), 1)
                self.assertIn(name, errors[0])

    def test_platform_config_in_a_form_this_check_does_not_parse(self):
        for name, text in (
            ("tauri.android.conf.json5", "{plugins: null}"),
            ("Tauri.linux.toml", "[plugins.deep-link]\nmobile = []\n"),
        ):
            with self.subTest(file=name):
                errors = check.check_tree(self.tree(**{name: text}))
                self.assertEqual(len(errors), 1)
                self.assertIn("not read by this check", errors[0])

    def test_unusable_files_are_reported_not_raised(self):
        cases = {
            "malformed conf": dict(conf_text="{"),
            "conf that is not an object": dict(conf_text="null"),
            "missing manifest": dict(manifest_text=None),
            "malformed platform config": dict(**{"tauri.linux.conf.json": "{"}),
        }
        for label, files in cases.items():
            with self.subTest(case=label):
                errors = check.check_tree(self.tree(**files))
                self.assertEqual(len(errors), 1)
                self.assertIn("src-tauri/", errors[0])

    def test_manifest_that_is_not_text(self):
        root = self.tree()
        (root / check.MANIFEST).write_bytes(b"\x89PNG\r\n\x1a\n")
        errors = check.check_tree(root)
        self.assertEqual(len(errors), 1)
        self.assertIn("AndroidManifest.xml", errors[0])


if __name__ == "__main__":
    unittest.main()
