import base64
import tempfile
import unittest
from pathlib import Path

from init_env import init_env, settings

TEMPLATE = (
    "# uses __GENERATE_HEX__\nPORT=1\nA=__GENERATE_HEX__\nB=__GENERATE_HEX__\n"
    "F=__GENERATE_FERNET__\n"
)


class InitEnvTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        (self.root / ".env.example").write_text(TEMPLATE)

    def env(self):
        return settings((self.root / ".env").read_text())

    def test_creates_env_with_distinct_secrets(self):
        self.assertIn("created", init_env(self.root))
        env = self.env()
        self.assertEqual(env["PORT"], "1")
        self.assertNotEqual(env["A"], env["B"])
        self.assertEqual(len(bytes.fromhex(env["A"])), 24)
        self.assertEqual(len(base64.urlsafe_b64decode(env["F"])), 32)

    def test_never_overwrites_existing_values(self):
        (self.root / ".env").write_text("PORT=9\nA=mine\n")
        self.assertEqual(init_env(self.root), "added 2 new setting(s) to .env")
        env = self.env()
        self.assertEqual((env["PORT"], env["A"]), ("9", "mine"))
        self.assertEqual(set(env), {"PORT", "A", "B", "F"})
        self.assertEqual(init_env(self.root), ".env is up to date")


if __name__ == "__main__":
    unittest.main()
