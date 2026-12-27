import os
import unittest

from mantisbase_sdk import AuthStore, MantisBase

from .harness import start_harness


def _live_enabled() -> bool:
    return bool(os.environ.get("MB_TEST_BIN") or os.environ.get("MB_INTEGRATION") == "1")


@unittest.skipUnless(_live_enabled(), "set MB_TEST_BIN or MB_INTEGRATION=1")
class LiveTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.harness = start_harness()
        cls.base = cls.harness.base_url

    @classmethod
    def tearDownClass(cls):
        cls.harness.stop()

    def test_health_crud_scripts(self):
        mb = MantisBase(self.base, auth_store=AuthStore())
        self.assertEqual(mb.health()["status"], "OK")
        mb.admins.auth_with_password(self.harness.admin_email, self.harness.admin_password)
        mb.schemas.create({
            "name": "posts",
            "type": "base",
            "fields": [{"name": "title", "type": "string", "required": True}],
            "rules": {
                "list": {"mode": "public", "expr": ""},
                "get": {"mode": "public", "expr": ""},
                "add": {"mode": "auth", "expr": ""},
                "update": {"mode": "auth", "expr": ""},
                "delete": {"mode": "auth", "expr": ""},
            },
        })
        rec = mb.entity("posts").create({"title": "Hi"})
        self.assertTrue(rec.get("id"))
        script = mb.send("GET", "/api/v1/custom/health", raw=True)
        self.assertEqual(script["source"], "script")


@unittest.skipUnless(_live_enabled(), "set MB_TEST_BIN or MB_INTEGRATION=1")
class ScriptingDisabledTests(unittest.TestCase):
    def test_custom_routes_404_when_scripting_off(self):
        harness = start_harness(disable_scripting=True)
        try:
            mb = MantisBase(harness.base_url, auth_store=AuthStore())
            self.assertEqual(mb.health()["status"], "OK")
            with self.assertRaises(Exception):
                mb.send("GET", "/api/v1/custom/health", raw=True)
        finally:
            harness.stop()
