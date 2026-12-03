"""Load .env from the workspace root. No third-party dependencies.

Usage:
    from load_env import get_required, load_env

    load_env()                                  # populates os.environ
    token = get_required("HUBSPOT_ACCESS_TOKEN")  # raises if missing/blank
"""

from __future__ import annotations

import os
from pathlib import Path

def _find_workspace_root() -> Path:
    """Walk up from this file until the folder holding .env / env.example is found.

    This module lives in lib/ at the workspace root, so parent.parent is normally
    the answer. The walk is here so a project folder nested any depth under the
    root still resolves to the one shared .env.
    """
    here = Path(__file__).resolve()
    for candidate in here.parents:
        if (candidate / ".env").is_file() or (candidate / "env.example").is_file():
            return candidate
    return here.parent.parent


WORKSPACE_ROOT = _find_workspace_root()
ENV_PATH = WORKSPACE_ROOT / ".env"


def parse_env(path: Path) -> dict[str, str]:
    """Parse a .env file into a dict. Ignores blanks and # comments."""
    values: dict[str, str] = {}
    if not path.is_file():
        return values

    # utf-8-sig so a BOM from a Windows editor doesn't corrupt the first key.
    for lineno, raw in enumerate(path.read_text(encoding="utf-8-sig").splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export "):].lstrip()
        if "=" not in line:
            raise ValueError(f"{path.name} line {lineno}: expected KEY=value, got {raw!r}")

        key, _, value = line.partition("=")
        key = key.strip()
        value = value.strip()
        # Strip one layer of matching quotes if present.
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        values[key] = value

    return values


def load_env(override: bool = False) -> dict[str, str]:
    """Read .env into os.environ. Real environment variables win unless override."""
    values = parse_env(ENV_PATH)
    for key, value in values.items():
        if override or key not in os.environ:
            os.environ[key] = value
    return values


def get_required(name: str) -> str:
    """Return a credential, or raise with a message that never echoes the value."""
    load_env()
    value = os.environ.get(name, "").strip()
    if not value:
        raise RuntimeError(
            f"{name} is not set. Add it to {ENV_PATH} "
            f"(copy .env.example if the file is missing)."
        )
    return value


def status() -> dict[str, str]:
    """Report which keys are set, by length only — never the value itself."""
    load_env()
    report = {}
    for name in (
        "HUBSPOT_ACCESS_TOKEN",
        "SUPABASE_DB_URL",
        "SUPABASE_SCHEMA",
        "SUPABASE_DB_URL_RW",
        "SUPABASE_WRITE_SCHEMA",
        "PIPEDRIVE_API_TOKEN",
        "PIPEDRIVE_DOMAIN",
        "PANDADOC_API_KEY",
        "CLICKUP_API_TOKEN",
        "SUPABASE_ACCESS_TOKEN",
        "ZAPIER_GRAVITY_HOOK_URL",
        "GRAVITY_API_KEY",
    ):
        value = os.environ.get(name, "").strip()
        report[name] = f"set ({len(value)} chars)" if value else "NOT SET"
    return report


if __name__ == "__main__":
    print(f".env: {ENV_PATH}  ({'found' if ENV_PATH.is_file() else 'MISSING'})")
    known = status()
    for name, state in known.items():
        print(f"  {name}: {state}")
    # Keys in the file but not on the roster above — names only, never values.
    # Without this, a newly added key is invisible here and looks missing.
    extras = [k for k in parse_env(ENV_PATH) if k not in known]
    if extras:
        print(f"  also in .env, not on the roster: {', '.join(extras)}")
