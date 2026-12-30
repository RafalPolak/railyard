"""The version is written in one place, and the changelog knows it."""

import re
import tomllib
import unittest
from pathlib import Path

ROOT = Path(__file__).parents[1]


class VersionTest(unittest.TestCase):
    def test_the_newest_entry_of_the_changelog_is_this_version(self):
        project = tomllib.loads((ROOT / "airflow/pyproject.toml").read_text("utf-8"))["project"]
        entries = re.findall(
            r"^## (\S+) \(\d{4}-\d\d-\d\d\)$", (ROOT / "CHANGELOG.md").read_text("utf-8"), re.M
        )
        self.assertEqual(entries[0], project["version"])
        self.assertRegex(project["version"], r"^\d+\.\d+\.\d+$")


if __name__ == "__main__":
    unittest.main()
