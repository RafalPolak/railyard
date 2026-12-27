"""Create .env from .env.example, replacing __GENERATE_*__ markers with random secrets.

Uses only the standard library so it runs on a bare host. An existing .env is never overwritten:
settings that are new in .env.example are appended, and everything else is left alone.
"""

from __future__ import annotations

import base64
import re
import secrets
import sys
from collections.abc import Callable
from pathlib import Path

GENERATORS: dict[str, Callable[[], str]] = {
    "__GENERATE_HEX__": lambda: secrets.token_hex(24),
    "__GENERATE_FERNET__": lambda: base64.urlsafe_b64encode(secrets.token_bytes(32)).decode(),
}
SETTING = re.compile(r"^([A-Z][A-Z0-9_]*)=(.*)$")


def render(template: str) -> str:
    """Replace each marker occurrence with its own fresh secret."""
    for marker, generate in GENERATORS.items():
        while marker in template:
            template = template.replace(marker, generate(), 1)
    return template


def settings(text: str) -> dict[str, str]:
    """The settings in the text of an .env file. Comments are left out."""
    return dict(m.groups() for line in text.splitlines() if (m := SETTING.match(line)))


def init_env(root: Path) -> str:
    """Creates .env in this directory, or adds what is new. Returns what it has done."""
    template = (root / ".env.example").read_text(encoding="utf-8")
    # The comment header mentions the markers too, so only settings are rendered.
    lines = [render(line) if SETTING.match(line) else line for line in template.splitlines()]
    target = root / ".env"
    if not target.exists():
        target.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
        return "created .env with fresh secrets"
    current = target.read_text(encoding="utf-8")
    known = settings(current)
    missing = [f"{k}={v}" for k, v in settings("\n".join(lines)).items() if k not in known]
    if not missing:
        return ".env is up to date"
    target.write_text(
        current.rstrip("\n") + "\n" + "\n".join(missing) + "\n", encoding="utf-8", newline="\n"
    )
    return f"added {len(missing)} new setting(s) to .env"


if __name__ == "__main__":
    print(init_env(Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).parents[1]))
