#!/usr/bin/env python3
"""Regression cases for check_fork_config.py: python3 .github/scripts/test_check_fork_config.py"""

import importlib.util
import sys
import unittest
from pathlib import Path

sys.dont_write_bytecode = True  # loading the script below would else leave a __pycache__/

_SCRIPT = Path(__file__).with_name("check_fork_config.py")
_spec = importlib.util.spec_from_file_location("check_fork_config", _SCRIPT)
check = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(check)

CONF = "src-tauri/tauri.conf.json"
DEEP_LINK = {"mobile": [{"scheme": ["rapidraw"], "host": "auth-callback"}]}
VIEW = '<action android:name="android.intent.action.VIEW" />'
CATEGORIES = (
    '<category android:name="android.intent.category.DEFAULT" />'
    '<category android:name="android.intent.category.BROWSABLE" />'
)
ONE_DATA = '<data android:scheme="rapidraw" android:host="auth-callback" />'
SPLIT_DATA = '<data android:scheme="rapidraw" /><data android:host="auth-callback" />'


NS = 'xmlns:android="http://schemas.android.com/apk/res/android"'


def manifest(*bodies: str) -> str:
    """One activity per body; each body is the inside of an intent filter."""
    activities = "".join(f"<activity><intent-filter>{b}</intent-filter></activity>" for b in bodies)
    return f"<manifest {NS}>{activities}</manifest>"


class ConfTest(unittest.TestCase):
    def test_deep_link_block_without_capabilities_list(self):
        self.assertEqual(check.check_conf({"plugins": {"deep-link": DEEP_LINK}}, CONF), [])

    def test_empty_capabilities_list_means_every_capability(self):
        conf = {"plugins": {"deep-link": DEEP_LINK}, "app": {"security": {"capabilities": []}}}
        self.assertEqual(check.check_conf(conf, CONF), [])

    def test_named_capabilities_disable_sync(self):
        conf = {"plugins": {"deep-link": DEEP_LINK}, "app": {"security": {"capabilities": ["default"]}}}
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

    def test_platform_file_may_not_override_either_key(self):
        self.assertEqual(check.platform_overrides({"bundle": {}}), [])
        conf = {"plugins": {"deep-link": None}, "app": {"security": {"capabilities": []}}}
        self.assertEqual(
            check.platform_overrides(conf),
            ["plugins.deep-link", "app.security.capabilities"],
        )


class ManifestTest(unittest.TestCase):
    def test_scheme_and_host_on_one_data_element(self):
        self.assertEqual(check.check_manifest(manifest(VIEW + CATEGORIES + ONE_DATA), "m"), [])

    def test_scheme_and_host_on_separate_data_elements(self):
        self.assertEqual(check.check_manifest(manifest(VIEW + CATEGORIES + SPLIT_DATA), "m"), [])

    def test_single_quoted_attributes(self):
        self.assertEqual(check.check_manifest(manifest(VIEW + CATEGORIES + ONE_DATA.replace('"', "'")), "m"), [])

    def test_only_in_a_comment(self):
        self.assertEqual(len(check.check_manifest(f"<manifest {NS}><!-- {VIEW}{ONE_DATA} --></manifest>", "m")), 1)

    def test_scheme_and_host_in_different_filters(self):
        text = manifest(VIEW + CATEGORIES + '<data android:scheme="rapidraw" />', VIEW + CATEGORIES + '<data android:host="auth-callback" />')
        self.assertEqual(len(check.check_manifest(text, "m")), 1)

    def test_path_restriction(self):
        data = ONE_DATA.replace("/>", 'android:pathPrefix="/cb" />')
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


if __name__ == "__main__":
    unittest.main()
