#!/usr/bin/env python3
"""
Advanced Minecraft Mod Download Tracker
======================================

Tracks daily download totals and analytics for Minecraft mods on:
- Modrinth (public API)
- CurseForge (official API when CURSEFORGE_API_KEY is set; website scraping fallback)

Features
--------
- Multi-project support
- Daily snapshots stored in SQLite
- Daily delta calculation
- Loader breakdown (Fabric / NeoForge / Forge / Quilt / Unknown)
- Minecraft version breakdown
- 7-day rolling averages
- Spike detection versus trailing baseline
- Release tagging / event tracking
- CSV exports
- PNG charts
- Summary reports by project/platform/loader/Minecraft version
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import os
import re
import shutil
import sqlite3
import sys
import time
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterable, Optional, Sequence
from urllib.parse import parse_qsl, urlencode, urljoin, urlsplit, urlunsplit
from zoneinfo import ZoneInfo
from zoneinfo import ZoneInfoNotFoundError

import cloudscraper
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import requests
from bs4 import BeautifulSoup


# ============================================================================
# CONFIGURATION
# ============================================================================

DEFAULT_CONFIG: dict[str, Any] = {
    "db_path": "mod_downloads.sqlite3",
    "output_dir": "tracker_output",

    "enable_modrinth": True,
    "enable_curseforge": True,

    "projects": ["hearthguard"],

    "release_tags": [
        {"date": "2026-04-11", "project": "HearthGuard", "tag": "1.0.3-release"},
    ],

    "spike_window_days": 7,
    "spike_min_multiplier": 2.0,
    "spike_min_absolute_increase": 10,

    "http_timeout_seconds": 30,
    "http_retries": 4,
    "curseforge_browser_fallback": True,
    "curseforge_browser_headless": True,
    "curseforge_browser_timeout_seconds": 60,
    "curseforge_browser_user_data_dir": "tracker_output/curseforge_browser_profile",
    "snapshot_day_offset_days": 1,

    "chart_dpi": 140,
    "verbose_console": True,
}
CONFIG_PATH = Path(__file__).with_name("tracker_config.json")


MODRINTH_BASE = "https://api.modrinth.com/v2"
CURSEFORGE_API_BASE = "https://api.curseforge.com/v1"
CURSEFORGE_MINECRAFT_GAME_ID = 432
CURSEFORGE_MINECRAFT_MODS_CLASS_ID = 6
CURSEFORGE_FILES_PAGE_SIZE = 20
CURSEFORGE_API_FILES_PAGE_SIZE = 50
CURSEFORGE_MAX_FILES_PAGES = 500
try:
    ET_TZ = ZoneInfo("America/New_York")
    ET_TZ_FALLBACK = False
except ZoneInfoNotFoundError:
    ET_TZ = None
    ET_TZ_FALLBACK = True


# ============================================================================
# DATA CLASSES
# ============================================================================

@dataclass
class SnapshotRow:
    snapshot_date: str
    platform: str
    project_name: str
    project_platform_id: str
    item_id: str
    item_name: str
    version_label: str
    mod_version: str
    loader: str
    game_versions: str
    total_downloads: int

    def as_db_tuple(self) -> tuple:
        return (
            self.snapshot_date,
            self.platform,
            self.project_name,
            self.project_platform_id,
            self.item_id,
            self.item_name,
            self.version_label,
            self.mod_version,
            self.loader,
            self.game_versions,
            self.total_downloads,
        )


class RequestFailedError(RuntimeError):
    def __init__(self, url: str, last_exc: Exception, status_code: Optional[int] = None) -> None:
        self.url = url
        self.status_code = status_code
        self.last_exc = last_exc
        super().__init__(f"Request failed for {url}: {last_exc}")


# ============================================================================
# UTILS
# ============================================================================

def warn(message: str) -> None:
    print(f"WARNING: {message}", file=sys.stderr)


def format_request_url(url: str, params: Optional[Any] = None) -> str:
    if not params:
        return url
    prepared = requests.Request("GET", url, params=params).prepare()
    return prepared.url or url


def remove_url_query_params(url: str, param_names: set[str]) -> str:
    if not param_names:
        return url

    parts = urlsplit(url)
    query_items = [
        (key, value)
        for key, value in parse_qsl(parts.query, keep_blank_values=True)
        if key not in param_names
    ]
    return urlunsplit((
        parts.scheme,
        parts.netloc,
        parts.path,
        urlencode(query_items, doseq=True),
        parts.fragment,
    ))


def fallback_eastern_now() -> dt.datetime:
    utc_now = dt.datetime.now(dt.UTC)
    year = utc_now.year

    march_1 = dt.date(year, 3, 1)
    march_first_sunday = 1 + ((6 - march_1.weekday()) % 7)
    second_sunday_march = march_first_sunday + 7
    dst_start_utc = dt.datetime(year, 3, second_sunday_march, 7, 0, tzinfo=dt.UTC)

    nov_1 = dt.date(year, 11, 1)
    nov_first_sunday = 1 + ((6 - nov_1.weekday()) % 7)
    dst_end_utc = dt.datetime(year, 11, nov_first_sunday, 6, 0, tzinfo=dt.UTC)

    if dst_start_utc <= utc_now < dst_end_utc:
        tz = dt.timezone(dt.timedelta(hours=-4), "EDT")
    else:
        tz = dt.timezone(dt.timedelta(hours=-5), "EST")
    return utc_now.astimezone(tz)


def et_now() -> dt.datetime:
    if ET_TZ_FALLBACK:
        return fallback_eastern_now()
    return dt.datetime.now(ET_TZ)


def et_today() -> str:
    return et_now().date().isoformat()


def et_now_timestamp() -> str:
    now = et_now()
    tz_name = str(now.tzname() or "ET")
    return now.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] + f" {tz_name}"


def snapshot_date_for_run(config: Optional[dict[str, Any]] = None) -> str:
    offset_days = 1
    if config is not None:
        offset_days = safe_int(config.get("snapshot_day_offset_days", 1), 1)
    return (et_now().date() - dt.timedelta(days=offset_days)).isoformat()


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Minecraft mod download tracker")
    parser.add_argument(
        "-u",
        "--platform-updates-only",
        action="store_true",
        help=(
            "Only print the platform breakdown table, with each value showing "
            "the change since the previous run."
        ),
    )
    parser.add_argument(
        "snapshot_day_offset_days",
        nargs="?",
        type=int,
        choices=(0, 1),
        default=None,
        help="Snapshot day offset override (default from config is 1; use 0 for same-day).",
    )
    return parser.parse_args(argv)


def curseforge_files_url(slug: str) -> str:
    return f"https://www.curseforge.com/minecraft/mc-mods/{slug}/files/all"


def default_project_name_from_slug(slug: str) -> str:
    return slug.strip()


def normalize_project_entry(raw: Any) -> dict[str, Any]:
    if isinstance(raw, str):
        slug = raw.strip()
        if not slug:
            raise RuntimeError("Project slug entries must be non-empty strings.")
        return {
            "name": default_project_name_from_slug(slug),
            "modrinth": {"id": slug},
            "curseforge": {
                "slug": slug,
                "base_url": curseforge_files_url(slug),
            },
        }

    if not isinstance(raw, dict):
        raise RuntimeError("Each project entry must be a string slug or object.")

    shorthand_slug = str(raw.get("slug") or "").strip()
    if shorthand_slug:
        name = str(raw.get("name") or default_project_name_from_slug(shorthand_slug)).strip()
        project: dict[str, Any] = {"name": name}

        modrinth_cfg = raw.get("modrinth")
        if modrinth_cfg is None:
            project["modrinth"] = {"id": shorthand_slug}
        elif isinstance(modrinth_cfg, dict):
            modrinth_id = str(modrinth_cfg.get("id") or shorthand_slug).strip()
            if modrinth_id:
                project["modrinth"] = {"id": modrinth_id}
        else:
            raise RuntimeError("Project modrinth config must be an object when provided.")

        curseforge_cfg = raw.get("curseforge")
        if curseforge_cfg is None:
            project["curseforge"] = {
                "slug": shorthand_slug,
                "base_url": curseforge_files_url(shorthand_slug),
            }
        elif isinstance(curseforge_cfg, dict):
            cf_slug = str(curseforge_cfg.get("slug") or shorthand_slug).strip()
            if cf_slug:
                project["curseforge"] = {
                    "slug": cf_slug,
                    "base_url": str(curseforge_cfg.get("base_url") or curseforge_files_url(cf_slug)).strip(),
                }
        else:
            raise RuntimeError("Project curseforge config must be an object when provided.")

        return project

    name = str(raw.get("name") or "").strip()
    if not name:
        raise RuntimeError("Project object entries must include 'name' or 'slug'.")

    project = {"name": name}
    modrinth_cfg = raw.get("modrinth")
    if isinstance(modrinth_cfg, dict):
        modrinth_id = str(modrinth_cfg.get("id") or "").strip()
        if modrinth_id:
            project["modrinth"] = {"id": modrinth_id}

    curseforge_cfg = raw.get("curseforge")
    if isinstance(curseforge_cfg, dict):
        cf_slug = str(curseforge_cfg.get("slug") or "").strip()
        if cf_slug:
            project["curseforge"] = {
                "slug": cf_slug,
                "base_url": str(curseforge_cfg.get("base_url") or curseforge_files_url(cf_slug)).strip(),
            }

    return project


def normalize_projects(raw_projects: Any) -> list[dict[str, Any]]:
    if not isinstance(raw_projects, list):
        raise RuntimeError("Config 'projects' must be a JSON array.")
    return [normalize_project_entry(x) for x in raw_projects]


def load_config(config_path: Path = CONFIG_PATH) -> dict[str, Any]:
    with config_path.open("r", encoding="utf-8") as f:
        loaded = json.load(f)

    if not isinstance(loaded, dict):
        raise RuntimeError(f"Config file must contain a JSON object: {config_path}")

    config = dict(DEFAULT_CONFIG)
    config.update(loaded)
    config["projects"] = normalize_projects(config.get("projects"))
    return config


def curseforge_api_key_from_config(config: dict[str, Any]) -> str:
    env_key = os.environ.get("CURSEFORGE_API_KEY", "").strip()
    if env_key:
        return env_key
    return str(config.get("curseforge_api_key") or "").strip()


def config_bool(config: dict[str, Any], key: str, default: bool = False) -> bool:
    value = config.get(key, default)
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "on"}
    return bool(value)


def ensure_dir(path: str | Path) -> Path:
    p = Path(path)
    p.mkdir(parents=True, exist_ok=True)
    return p


def normalize_list(values: Iterable[str]) -> str:
    seen: list[str] = []
    for value in values:
        if not value:
            continue
        v = str(value).strip()
        if v and v not in seen:
            seen.append(v)
    return ",".join(seen)


def parse_csv_field(value: str | None) -> list[str]:
    if not value:
        return []
    return [x.strip() for x in value.split(",") if x.strip()]


def guess_loader_from_filename(filename: str) -> list[str]:
    lower = filename.lower()
    hits: list[str] = []
    for loader in ("fabric", "neoforge", "forge", "quilt"):
        if loader in lower:
            hits.append(loader)
    return hits


def canonical_loader_group(loaders_csv: str) -> str:
    loaders = {x.strip().lower() for x in parse_csv_field(loaders_csv)}
    if "fabric" in loaders:
        return "fabric"
    if "neoforge" in loaders:
        return "neoforge"
    if "forge" in loaders:
        return "forge"
    if "quilt" in loaders:
        return "quilt"
    return "unknown"


def safe_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except Exception:
        return default


def extract_mod_version(*candidates: str) -> str:
    for raw in candidates:
        if not raw:
            continue
        text = str(raw).strip()
        if not text:
            continue
        text = re.sub(r"\.(jar|zip)$", "", text, flags=re.IGNORECASE)
        text = re.sub(r"\s*\([^)]*\)\s*$", "", text)
        pair_matches = re.findall(
            r"\d+(?:\.\d+)+-(\d+(?:\.\d+)+(?:[-+][0-9A-Za-z.]+)?)",
            text,
        )
        if pair_matches:
            return pair_matches[-1]

        matches = re.findall(r"\d+(?:\.\d+)+(?:[-+][0-9A-Za-z.]+)?", text)
        if matches:
            return matches[-1]
    return "unknown"


def apply_known_version_fixes(
    *,
    item_name: str,
    version_label: str,
    mod_version: str,
    game_versions_csv: str,
) -> tuple[str, str, str]:
    """
    Normalize known historical filename/version labeling mistakes.
    """
    out_item = item_name
    out_label = version_label
    versions = parse_csv_field(game_versions_csv)

    if mod_version == "1.0.2":
        out_item = out_item.replace("26.1-1.0.2", "26.1.1-1.0.2")
        out_label = out_label.replace("26.1-1.0.2", "26.1.1-1.0.2")
        versions = ["26.1.1" if v == "26.1" else v for v in versions]

    return out_item, out_label, normalize_list(versions)


def extract_primary_mc_version(*candidates: str) -> str:
    for raw in candidates:
        if not raw:
            continue
        text = str(raw).strip()
        if not text:
            continue
        text = re.sub(r"\.(jar|zip)$", "", text, flags=re.IGNORECASE)
        text = re.sub(r"\s*\([^)]*\)\s*$", "", text)
        m = re.findall(r"(\d+(?:\.\d+)+)-\d+(?:\.\d+)+(?:[-+][0-9A-Za-z.]+)?", text)
        if m:
            return m[-1]
    return "unknown"


def row_primary_mc_version(row: dict[str, Any]) -> str:
    parsed = extract_primary_mc_version(row.get("item_name", ""), row.get("version_label", ""))
    if parsed != "unknown":
        return parsed
    versions = parse_csv_field(row.get("game_versions", ""))
    return versions[0] if versions else "unknown"


def mc_chart_bucket(version: str) -> str:
    v = (version or "").strip()
    if v.startswith("26."):
        return "26.*"
    return v or "unknown"


def request_text(
    session,
    url: str,
    *,
    headers: Optional[dict[str, str]] = None,
    params: Optional[dict[str, Any]] = None,
    timeout: int = 30,
    retries: int = 4,
) -> str:
    last_exc: Optional[Exception] = None
    last_status_code: Optional[int] = None
    attempted_url = format_request_url(url, params)

    for attempt in range(1, retries + 1):
        try:
            resp = session.get(url, headers=headers, params=params, timeout=timeout)
            if resp.status_code in (429, 500, 502, 503, 504):
                if attempt < retries:
                    time.sleep(min(2 ** attempt, 12))
                    continue
            resp.raise_for_status()
            return resp.text
        except requests.HTTPError as exc:
            last_exc = exc
            response = getattr(exc, "response", None)
            status_code = getattr(response, "status_code", None)
            last_status_code = status_code if isinstance(status_code, int) else None
            if last_status_code in (429, 500, 502, 503, 504) and attempt < retries:
                time.sleep(min(2 ** attempt, 12))
                continue
            break
        except Exception as exc:
            last_exc = exc
            if attempt < retries:
                time.sleep(min(2 ** attempt, 12))
                continue

    raise RequestFailedError(attempted_url, last_exc or RuntimeError("unknown error"), last_status_code) from last_exc


def request_json(
    session,
    url: str,
    *,
    headers: Optional[dict[str, str]] = None,
    params: Optional[dict[str, Any]] = None,
    timeout: int = 30,
    retries: int = 4,
) -> Any:
    text = request_text(session, url, headers=headers, params=params, timeout=timeout, retries=retries)
    return json.loads(text)


# ============================================================================
# DB
# ============================================================================

def create_db(conn: sqlite3.Connection) -> None:
    conn.execute("""
        CREATE TABLE IF NOT EXISTS snapshots (
            snapshot_date TEXT NOT NULL,
            platform TEXT NOT NULL,
            project_name TEXT NOT NULL,
            project_platform_id TEXT NOT NULL,
            item_id TEXT NOT NULL,
            item_name TEXT NOT NULL,
            version_label TEXT NOT NULL,
            mod_version TEXT NOT NULL DEFAULT 'unknown',
            loader TEXT NOT NULL,
            game_versions TEXT NOT NULL,
            total_downloads INTEGER NOT NULL,
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (snapshot_date, platform, item_id)
        )
    """)

    conn.execute("""
        CREATE INDEX IF NOT EXISTS idx_snapshots_item
        ON snapshots(platform, item_id, snapshot_date)
    """)

    conn.execute("""
        CREATE INDEX IF NOT EXISTS idx_snapshots_project
        ON snapshots(project_name, platform, snapshot_date)
    """)

    conn.execute("""
        CREATE TABLE IF NOT EXISTS release_tags (
            release_date TEXT NOT NULL,
            project_name TEXT NOT NULL,
            tag TEXT NOT NULL,
            notes TEXT NOT NULL DEFAULT '',
            PRIMARY KEY (release_date, project_name, tag)
        )
    """)

    conn.execute("""
        CREATE TABLE IF NOT EXISTS spikes (
            snapshot_date TEXT NOT NULL,
            project_name TEXT NOT NULL,
            platform TEXT NOT NULL,
            daily_downloads INTEGER NOT NULL,
            rolling_avg_7d REAL,
            release_tags TEXT NOT NULL DEFAULT '',
            spike_multiplier REAL,
            spike_absolute_increase REAL,
            detected_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (snapshot_date, project_name, platform)
        )
    """)

    conn.execute("""
        CREATE TABLE IF NOT EXISTS project_catalog (
            project_name TEXT NOT NULL PRIMARY KEY,
            catalog_json TEXT NOT NULL,
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
    """)

    conn.commit()

    cur = conn.cursor()
    cur.execute("PRAGMA table_info(snapshots)")
    existing_columns = {str(r[1]) for r in cur.fetchall()}
    if "mod_version" not in existing_columns:
        conn.execute("ALTER TABLE snapshots ADD COLUMN mod_version TEXT NOT NULL DEFAULT 'unknown'")
        conn.commit()


def sync_release_tags(conn: sqlite3.Connection, tags: Sequence[dict[str, Any]]) -> None:
    rows: list[tuple[str, str, str, str]] = []
    seen: set[tuple[str, str, str]] = set()
    for tag in tags:
        release_date = str(tag["date"])
        project_name = str(tag["project"])
        label = str(tag["tag"])
        notes = str(tag.get("notes", ""))
        key = (release_date, project_name, label)
        if key in seen:
            continue
        seen.add(key)
        rows.append((release_date, project_name, label, notes))

    with conn:
        conn.execute("DELETE FROM release_tags")
        if not rows:
            return
        conn.executemany("""
            INSERT INTO release_tags (release_date, project_name, tag, notes)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(release_date, project_name, tag) DO UPDATE SET
                notes = excluded.notes
        """, rows)


def upsert_snapshots(conn: sqlite3.Connection, rows: Sequence[SnapshotRow]) -> None:
    if not rows:
        return

    created_at = et_now_timestamp()
    db_rows = [row.as_db_tuple() + (created_at,) for row in rows]

    with conn:
        conn.executemany("""
            INSERT INTO snapshots (
                snapshot_date, platform, project_name, project_platform_id, item_id,
                item_name, version_label, mod_version, loader, game_versions, total_downloads, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(snapshot_date, platform, item_id) DO UPDATE SET
                project_name = excluded.project_name,
                project_platform_id = excluded.project_platform_id,
                item_name = excluded.item_name,
                version_label = excluded.version_label,
                mod_version = excluded.mod_version,
                loader = excluded.loader,
                game_versions = excluded.game_versions,
                total_downloads = excluded.total_downloads,
                created_at = excluded.created_at
        """, db_rows)


# ============================================================================
# MODRINTH
# ============================================================================

def fetch_modrinth_versions(
    session,
    *,
    project_name: str,
    project_id_or_slug: str,
    snapshot_date: str,
    timeout: int,
    retries: int,
) -> list[SnapshotRow]:
    try:
        payload = request_json(
            session,
            f"{MODRINTH_BASE}/project/{project_id_or_slug}/version",
            params={"include_changelog": "false"},
            timeout=timeout,
            retries=retries,
        )
    except RequestFailedError as exc:
        status = f"HTTP {exc.status_code}" if exc.status_code is not None else "request failed"
        if exc.status_code == 404:
            warn(
                "Skipping Modrinth data for "
                f"{project_name} ({project_id_or_slug}): project is not available via the Modrinth API."
            )
        else:
            warn(f"Skipping Modrinth data for {project_name} ({project_id_or_slug}): {status}.")
        return []
    except json.JSONDecodeError:
        warn(f"Skipping Modrinth data for {project_name} ({project_id_or_slug}): invalid JSON.")
        return []

    if not isinstance(payload, list):
        warn(f"Skipping Modrinth data for {project_name} ({project_id_or_slug}): unexpected response.")
        return []

    rows: list[SnapshotRow] = []

    for version in payload:
        version_id = str(version.get("id", ""))
        version_name = str(version.get("name") or "")
        version_number = str(version.get("version_number") or version_name or version_id)
        downloads = safe_int(version.get("downloads"), 0)
        loaders = [str(x) for x in (version.get("loaders") or [])]
        game_versions = [str(x) for x in (version.get("game_versions") or [])]
        files = version.get("files") or []

        item_name = version_name or version_number or version_id
        for file_obj in files:
            if file_obj.get("primary") is True:
                item_name = str(file_obj.get("filename") or item_name)
                break
        else:
            if files:
                item_name = str(files[0].get("filename") or item_name)

        mod_version = extract_mod_version(item_name, version_number, version_name)
        game_versions_csv = normalize_list(game_versions)
        item_name, version_number, game_versions_csv = apply_known_version_fixes(
            item_name=item_name,
            version_label=version_number,
            mod_version=mod_version,
            game_versions_csv=game_versions_csv,
        )

        rows.append(SnapshotRow(
            snapshot_date=snapshot_date,
            platform="modrinth",
            project_name=project_name,
            project_platform_id=project_id_or_slug,
            item_id=version_id,
            item_name=item_name,
            version_label=version_number,
            mod_version=mod_version,
            loader=normalize_list(loaders),
            game_versions=game_versions_csv,
            total_downloads=downloads,
        ))

    return rows


def fetch_modrinth_project_metadata(
    session,
    *,
    project_id_or_slug: str,
    timeout: int,
    retries: int,
) -> dict[str, str]:
    try:
        payload = request_json(
            session,
            f"{MODRINTH_BASE}/project/{project_id_or_slug}",
            timeout=timeout,
            retries=retries,
        )
    except Exception:
        return {}

    if not isinstance(payload, dict):
        return {}

    slug = str(payload.get("slug") or "").strip()
    icon_url = str(payload.get("icon_url") or "").strip()
    out: dict[str, str] = {}
    if slug:
        out["slug"] = slug
    if icon_url:
        out["icon_url"] = icon_url

    try:
        members_payload = request_json(
            session,
            f"{MODRINTH_BASE}/project/{project_id_or_slug}/members",
            timeout=timeout,
            retries=retries,
        )
    except Exception:
        members_payload = []

    if isinstance(members_payload, list):
        preferred: Optional[dict[str, Any]] = None
        fallback: Optional[dict[str, Any]] = None
        for member in members_payload:
            if not isinstance(member, dict):
                continue
            user_obj = member.get("user") if isinstance(member.get("user"), dict) else {}
            username = str(user_obj.get("username") or member.get("username") or "").strip()
            if not username:
                continue
            role = str(member.get("role") or "").strip().lower()
            is_owner = bool(member.get("is_owner"))
            candidate = {"username": username}
            if fallback is None:
                fallback = candidate
            if is_owner or "owner" in role:
                preferred = candidate
                break
        chosen = preferred or fallback
        if chosen:
            out["author_name"] = chosen["username"]
            out["author_url"] = f"https://modrinth.com/user/{chosen['username']}"

    return out


# ============================================================================
# CURSEFORGE SCRAPING
# ============================================================================

def curseforge_api_headers(api_key: str) -> dict[str, str]:
    return {
        "Accept": "application/json",
        "x-api-key": api_key,
    }


def curseforge_response_data(payload: Any) -> Any:
    if isinstance(payload, dict) and "data" in payload:
        return payload.get("data")
    return payload


def select_curseforge_mod_from_search(payload: Any, project_slug: str) -> Optional[dict[str, Any]]:
    data = curseforge_response_data(payload)
    if not isinstance(data, list):
        return None

    slug_lower = project_slug.strip().lower()
    fallback: Optional[dict[str, Any]] = None
    for mod_obj in data:
        if not isinstance(mod_obj, dict):
            continue
        if fallback is None:
            fallback = mod_obj
        if str(mod_obj.get("slug") or "").strip().lower() == slug_lower:
            return mod_obj
    return fallback


def fetch_curseforge_mod_by_api(
    session,
    *,
    project_slug: str,
    api_key: str,
    timeout: int,
    retries: int,
) -> Optional[dict[str, Any]]:
    payload = request_json(
        session,
        f"{CURSEFORGE_API_BASE}/mods/search",
        headers=curseforge_api_headers(api_key),
        params={
            "gameId": CURSEFORGE_MINECRAFT_GAME_ID,
            "classId": CURSEFORGE_MINECRAFT_MODS_CLASS_ID,
            "slug": project_slug,
            "pageSize": 10,
        },
        timeout=timeout,
        retries=retries,
    )
    return select_curseforge_mod_from_search(payload, project_slug)


def curseforge_file_row_from_api(file_obj: dict[str, Any]) -> Optional[dict[str, Any]]:
    name = str(file_obj.get("displayName") or file_obj.get("fileName") or "").strip()
    if not name:
        return None

    raw_versions = [str(x).strip() for x in (file_obj.get("gameVersions") or []) if str(x).strip()]
    loaders: list[str] = []
    versions: list[str] = []
    loader_words = {"fabric", "neoforge", "forge", "quilt"}
    for value in raw_versions:
        if value.lower() in loader_words:
            loaders.append(value)
        elif re.fullmatch(r"[0-9]+(?:\.[0-9]+)*", value):
            versions.append(value)

    if not loaders:
        loaders = guess_loader_from_filename(name)

    mod_version = extract_mod_version(name)
    item_name, version_label, game_versions_csv = apply_known_version_fixes(
        item_name=name,
        version_label=name,
        mod_version=mod_version,
        game_versions_csv=normalize_list(versions),
    )
    return {
        "raw_item_name": name,
        "item_name": item_name,
        "version_label": version_label,
        "mod_version": mod_version,
        "game_versions": game_versions_csv,
        "loader": normalize_list(loaders),
        "total_downloads": safe_int(file_obj.get("downloadCount"), 0),
    }


def fetch_curseforge_files_by_api(
    session,
    *,
    project_name: str,
    project_slug: str,
    api_key: str,
    snapshot_date: str,
    timeout: int,
    retries: int,
) -> Optional[list[SnapshotRow]]:
    try:
        mod_obj = fetch_curseforge_mod_by_api(
            session,
            project_slug=project_slug,
            api_key=api_key,
            timeout=timeout,
            retries=retries,
        )
    except RequestFailedError as exc:
        status_text = f"HTTP {exc.status_code}" if exc.status_code is not None else "request failed"
        warn(
            "CurseForge API lookup failed for "
            f"{project_name} ({project_slug}) ({status_text}). Falling back to website scraping."
        )
        return None
    except Exception as exc:
        warn(
            "CurseForge API lookup failed for "
            f"{project_name} ({project_slug}) ({type(exc).__name__}). Falling back to website scraping."
        )
        return None

    if not mod_obj:
        warn(
            "CurseForge API did not find "
            f"{project_name} ({project_slug}). Falling back to website scraping."
        )
        return None

    mod_id = safe_int(mod_obj.get("id"), -1)
    if mod_id < 0:
        warn(
            "CurseForge API did not return a valid project id for "
            f"{project_name} ({project_slug}). Falling back to website scraping."
        )
        return None

    all_rows: list[SnapshotRow] = []
    seen_names: set[str] = set()
    index = 0

    while True:
        try:
            payload = request_json(
                session,
                f"{CURSEFORGE_API_BASE}/mods/{mod_id}/files",
                headers=curseforge_api_headers(api_key),
                params={
                    "index": index,
                    "pageSize": CURSEFORGE_API_FILES_PAGE_SIZE,
                },
                timeout=timeout,
                retries=retries,
            )
        except (RequestFailedError, json.JSONDecodeError) as exc:
            status_code = getattr(exc, "status_code", None)
            status_text = f"HTTP {status_code}" if status_code is not None else type(exc).__name__
            warn(
                "CurseForge API files lookup failed for "
                f"{project_name} ({project_slug}) at index {index} ({status_text})."
            )
            return all_rows if all_rows else None

        files = curseforge_response_data(payload)
        if not isinstance(files, list) or not files:
            break

        for file_obj in files:
            if not isinstance(file_obj, dict):
                continue
            if safe_int(file_obj.get("releaseType"), 1) == 3:
                continue

            row = curseforge_file_row_from_api(file_obj)
            if row is None:
                continue

            item_name = row["item_name"]
            source_name = row.get("raw_item_name", item_name)
            if item_name in seen_names:
                continue
            seen_names.add(item_name)

            all_rows.append(SnapshotRow(
                snapshot_date=snapshot_date,
                platform="curseforge",
                project_name=project_name,
                project_platform_id=project_slug,
                item_id=f"{project_slug}:{source_name}",
                item_name=item_name,
                version_label=row["version_label"],
                mod_version=row.get("mod_version", "unknown"),
                loader=row["loader"],
                game_versions=row["game_versions"],
                total_downloads=row["total_downloads"],
            ))

        if len(files) < CURSEFORGE_API_FILES_PAGE_SIZE:
            break

        index += CURSEFORGE_API_FILES_PAGE_SIZE
        if index >= CURSEFORGE_MAX_FILES_PAGES * CURSEFORGE_API_FILES_PAGE_SIZE:
            warn(
                "Stopping CurseForge API pagination for "
                f"{project_name} ({project_slug}) after index {index}."
            )
            break

    return all_rows


def curseforge_project_metadata_from_api_mod(mod_obj: dict[str, Any]) -> dict[str, str]:
    out: dict[str, str] = {}

    logo = mod_obj.get("logo") if isinstance(mod_obj.get("logo"), dict) else {}
    icon_url = str(logo.get("thumbnailUrl") or logo.get("url") or "").strip()
    if icon_url:
        out["icon_url"] = icon_url

    authors = mod_obj.get("authors") if isinstance(mod_obj.get("authors"), list) else []
    if authors:
        first = authors[0]
        if isinstance(first, dict):
            author_name = str(first.get("name") or "").strip()
            author_url = str(first.get("url") or "").strip()
            if author_name:
                out["author_name"] = author_name
            if author_url:
                out["author_url"] = author_url

    return out


def fetch_curseforge_project_metadata_by_api(
    session,
    *,
    project_slug: str,
    api_key: str,
    timeout: int,
    retries: int,
) -> dict[str, str]:
    try:
        mod_obj = fetch_curseforge_mod_by_api(
            session,
            project_slug=project_slug,
            api_key=api_key,
            timeout=timeout,
            retries=retries,
        )
    except Exception:
        return {}

    if not mod_obj:
        return {}
    return curseforge_project_metadata_from_api_mod(mod_obj)


CF_ROW_PATTERN = re.compile(
    r'^R\s+'
    r'(?P<name>.+?)\s+'
    r'(?P<uploaded>[A-Z][a-z]{2}\s+\d{1,2},\s+\d{4})\s+'
    r'(?P<size>\S+\s+(?:KB|MB|GB))\s+'
    r'(?P<rest>.+?)\s+'
    r'(?P<downloads>[\d,]+)$'
)

def split_cf_rest(name: str, rest: str) -> tuple[list[str], list[str]]:
    tokens = rest.split()
    versions: list[str] = []
    loaders: list[str] = []

    loader_words = {"fabric", "neoforge", "forge", "quilt"}
    i = 0
    while i < len(tokens):
        token = tokens[i]
        lower = token.lower()

        if lower in loader_words:
            loaders.append(token)
            i += 1
            continue

        if token == "+" and i + 1 < len(tokens) and tokens[i + 1].isdigit():
            i += 2
            continue

        if re.fullmatch(r'[0-9]+(?:\.[0-9]+)*', token):
            versions.append(token)
            i += 1
            continue

        i += 1

    if not loaders:
        loaders = guess_loader_from_filename(name)

    return versions, loaders


def extract_curseforge_files_from_next_payload(html: str) -> list[dict[str, Any]]:
    """
    Parse server-rendered Next.js chunks and extract the structured `files` payload.
    """
    chunk_pattern = re.compile(r'_next_f\.push\(\[\d+,"((?:\\.|[^"\\])*)"\]\)')
    record_pattern = re.compile(r"^[0-9a-f]+:(\[.*)$", re.MULTILINE)
    out: list[dict[str, Any]] = []
    seen_ids: set[int] = set()

    for raw_chunk in chunk_pattern.findall(html):
        try:
            decoded = json.loads(f"\"{raw_chunk}\"")
        except json.JSONDecodeError:
            continue

        for payload in record_pattern.findall(decoded):
            if '"files":[' not in payload:
                continue
            try:
                obj = json.loads(payload)
            except json.JSONDecodeError:
                continue

            if not (isinstance(obj, list) and len(obj) >= 4 and isinstance(obj[3], dict)):
                continue

            files = obj[3].get("files")
            if not isinstance(files, list):
                continue

            for file_obj in files:
                if not isinstance(file_obj, dict):
                    continue
                file_id = safe_int(file_obj.get("id"), -1)
                if file_id < 0 or file_id in seen_ids:
                    continue
                seen_ids.add(file_id)
                out.append(file_obj)

    return out


def scrape_curseforge_file_rows_from_html(html: str, project_slug: str) -> list[dict[str, Any]]:
    payload_files = extract_curseforge_files_from_next_payload(html)
    if payload_files:
        rows: list[dict[str, Any]] = []
        for file_obj in payload_files:
            name = str(file_obj.get("displayName") or file_obj.get("fileName") or "").strip()
            if not name:
                continue

            downloads = safe_int(file_obj.get("totalDownloads"), 0)
            versions = [str(x) for x in (file_obj.get("gameVersions") or [])]

            loaders: list[str] = []
            flavor = file_obj.get("flavor") or {}
            flavor_name = str(flavor.get("name") or "").strip()
            if flavor_name:
                loaders.append(flavor_name)
            for f in file_obj.get("flavors") or []:
                n = str((f or {}).get("name") or "").strip()
                if n:
                    loaders.append(n)
            if not loaders:
                loaders = guess_loader_from_filename(name)

            mod_version = extract_mod_version(name)
            item_name, version_label, game_versions_csv = apply_known_version_fixes(
                item_name=name,
                version_label=name,
                mod_version=mod_version,
                game_versions_csv=normalize_list(versions),
            )
            rows.append({
                "raw_item_name": name,
                "item_name": item_name,
                "version_label": version_label,
                "mod_version": mod_version,
                "game_versions": game_versions_csv,
                "loader": normalize_list(loaders),
                "total_downloads": downloads,
            })

        return rows

    # Fallback: plain-text parsing when structured payload is unavailable.
    soup = BeautifulSoup(html, "html.parser")
    text = soup.get_text("\n", strip=True)
    lines = [line.strip() for line in text.splitlines() if line.strip()]

    rows: list[dict[str, Any]] = []
    for line in lines:
        m = CF_ROW_PATTERN.match(line)
        if not m:
            continue

        name = m.group("name").strip()

        rest = m.group("rest").strip()
        downloads = safe_int(m.group("downloads").replace(",", ""), 0)
        versions, loaders = split_cf_rest(name, rest)

        mod_version = extract_mod_version(name)
        item_name, version_label, game_versions_csv = apply_known_version_fixes(
            item_name=name,
            version_label=name,
            mod_version=mod_version,
            game_versions_csv=normalize_list(versions),
        )
        rows.append({
            "raw_item_name": name,
            "item_name": item_name,
            "version_label": version_label,
            "mod_version": mod_version,
            "game_versions": game_versions_csv,
            "loader": normalize_list(loaders),
            "total_downloads": downloads,
        })

    deduped: list[dict[str, Any]] = []
    seen: set[str] = set()
    for row in rows:
        key = row.get("raw_item_name", row["item_name"])
        if key not in seen:
            seen.add(key)
            deduped.append(row)
    return deduped


def curseforge_files_page_is_empty(html: str) -> bool:
    if "no-results" not in html:
        return False
    heading = BeautifulSoup(html, "html.parser").select_one(".tab-content .no-results h2")
    return heading is not None and heading.get_text(strip=True) == "No Results"


def fetch_curseforge_html_by_browser(
    *,
    page_url: str,
    project_name: str,
    project_slug: str,
    timeout: int,
    user_data_dir: str,
    headless: bool,
) -> Optional[str]:
    try:
        from playwright.sync_api import TimeoutError as PlaywrightTimeoutError
        from playwright.sync_api import sync_playwright
    except Exception:
        warn(
            "CurseForge browser fallback is enabled, but Playwright is not installed. "
            "Install it with: pip install playwright; python -m playwright install chromium"
        )
        return None

    profile_dir = Path(user_data_dir)
    profile_dir.mkdir(parents=True, exist_ok=True)
    timeout_ms = max(timeout, 1) * 1000
    user_agent = (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    )

    try:
        with sync_playwright() as playwright:
            launch_kwargs = {
                "headless": headless,
                "viewport": {"width": 1365, "height": 900},
                "user_agent": user_agent,
                "locale": "en-US",
                "timezone_id": "America/New_York",
                "args": [
                    "--disable-blink-features=AutomationControlled",
                    "--no-default-browser-check",
                ],
            }
            try:
                context = playwright.chromium.launch_persistent_context(
                    str(profile_dir),
                    channel="chrome",
                    **launch_kwargs,
                )
            except Exception:
                context = playwright.chromium.launch_persistent_context(
                    str(profile_dir),
                    **launch_kwargs,
                )

            try:
                page = context.pages[0] if context.pages else context.new_page()
                page.goto(page_url, wait_until="domcontentloaded", timeout=timeout_ms)

                deadline = time.monotonic() + max(timeout, 1)
                html = page.content()
                while time.monotonic() < deadline:
                    if (
                        scrape_curseforge_file_rows_from_html(html, project_slug)
                        or curseforge_files_page_is_empty(html)
                    ):
                        break
                    try:
                        page.wait_for_load_state("networkidle", timeout=2000)
                    except PlaywrightTimeoutError:
                        pass
                    page.wait_for_timeout(1000)
                    html = page.content()

                return html
            finally:
                context.close()
    except PlaywrightTimeoutError:
        warn(
            "CurseForge browser fallback timed out for "
            f"{project_name} ({project_slug}). Tried URL: {page_url}"
        )
    except Exception as exc:
        warn(
            "CurseForge browser fallback failed for "
            f"{project_name} ({project_slug}) ({type(exc).__name__}: {exc})."
        )

    return None


def fetch_curseforge_files_by_scrape(
    session,
    *,
    project_name: str,
    project_slug: str,
    base_url: str,
    snapshot_date: str,
    timeout: int,
    retries: int,
    browser_fallback: bool = False,
    browser_timeout: int = 60,
    browser_user_data_dir: str = "tracker_output/curseforge_browser_profile",
    browser_headless: bool = True,
) -> list[SnapshotRow]:
    page = 1
    page_size = CURSEFORGE_FILES_PAGE_SIZE
    files_url = remove_url_query_params(base_url, {"page", "pageSize", "showAlphaFiles"})
    all_rows: list[SnapshotRow] = []
    seen_names: set[str] = set()

    while True:
        page_params = {"page": page, "pageSize": page_size, "showAlphaFiles": "hide"}
        page_url = format_request_url(files_url, page_params)
        parsed_rows = []
        page_is_empty = False
        direct_status = ""
        browser_status = ""
        request_failed = False
        try_browser = False
        retry_delays = (0, 1, 2) if page == 1 else (0,)
        for attempt, delay in enumerate(retry_delays, start=1):
            if delay:
                time.sleep(delay)
            try:
                html = request_text(
                    session,
                    files_url,
                    params=page_params,
                    timeout=timeout,
                    retries=retries,
                )
            except RequestFailedError as exc:
                status = f"HTTP {exc.status_code}" if exc.status_code is not None else "request failed"
                direct_status = f"direct fetch {attempt}: {status}"
                request_failed = True
                try_browser = browser_fallback and exc.status_code == 403
                break

            parsed_rows = scrape_curseforge_file_rows_from_html(html, project_slug)
            if parsed_rows:
                break
            page_is_empty = curseforge_files_page_is_empty(html)
            if page_is_empty:
                break
            direct_status = f"{attempt} direct fetch(es) returned no parseable file rows"
        else:
            try_browser = browser_fallback and page == 1

        if not parsed_rows and not page_is_empty and try_browser:
            html = fetch_curseforge_html_by_browser(
                page_url=page_url,
                project_name=project_name,
                project_slug=project_slug,
                timeout=browser_timeout,
                user_data_dir=browser_user_data_dir,
                headless=browser_headless,
            )
            if html is None:
                browser_status = ", browser fallback did not load the page"
            else:
                parsed_rows = scrape_curseforge_file_rows_from_html(html, project_slug)
                page_is_empty = not parsed_rows and curseforge_files_page_is_empty(html)
                browser_status = ", browser fallback returned no parseable file rows"

        if not parsed_rows:
            if not page_is_empty and (page == 1 or request_failed):
                warn(
                    f"No CurseForge file rows found for {project_name} ({project_slug}) "
                    f"on files page {page} ({direct_status}{browser_status}). Tried URL: {page_url}"
                )
            if request_failed and not page_is_empty:
                return []
            break

        new_count = 0
        for row in parsed_rows:
            item_name = row["item_name"]
            source_name = row.get("raw_item_name", item_name)
            if item_name in seen_names:
                continue
            seen_names.add(item_name)
            new_count += 1

            item_id = f"{project_slug}:{source_name}"

            all_rows.append(SnapshotRow(
                snapshot_date=snapshot_date,
                platform="curseforge",
                project_name=project_name,
                project_platform_id=project_slug,
                item_id=item_id,
                item_name=item_name,
                version_label=row["version_label"],
                mod_version=row.get("mod_version", "unknown"),
                loader=row["loader"],
                game_versions=row["game_versions"],
                total_downloads=row["total_downloads"],
            ))

        if new_count == 0:
            break

        if len(parsed_rows) < page_size:
            break

        page += 1
        if page > CURSEFORGE_MAX_FILES_PAGES:
            warn(
                "Stopping CurseForge pagination for "
                f"{project_name} ({project_slug}) after {CURSEFORGE_MAX_FILES_PAGES} files pages."
            )
            break

    return all_rows


def fetch_curseforge_project_metadata(
    session,
    *,
    project_url: str,
    timeout: int,
    retries: int,
) -> dict[str, str]:
    try:
        html = request_text(
            session,
            project_url,
            timeout=timeout,
            retries=retries,
        )
    except Exception:
        return {}

    soup = BeautifulSoup(html, "html.parser")
    out: dict[str, str] = {}

    og_img = soup.find("meta", attrs={"property": "og:image"})
    if og_img:
        content = str(og_img.get("content") or "").strip()
        if content:
            out["icon_url"] = content

    author_link = soup.select_one('a[href*="/members/"][href*="/projects"]')
    if author_link and author_link.get("href"):
        href = str(author_link.get("href") or "").strip()
        if href:
            out["author_url"] = urljoin(project_url, href)
        author_name = str(author_link.get_text(strip=True) or "").strip()
        if author_name:
            out["author_name"] = author_name

    # Fallback: extract author path from embedded JSON/HTML if the anchor selector misses.
    if not out.get("author_url"):
        escaped_match = re.search(
            r"members\\\\?/([^/\"\\]+)\\\\?/projects",
            html,
            flags=re.IGNORECASE,
        )
        plain_match = re.search(
            r"/members/([^/\"\\]+)/projects",
            html,
            flags=re.IGNORECASE,
        )
        chosen = escaped_match or plain_match
        if chosen:
            member_slug = str(chosen.group(1)).strip()
            if member_slug:
                out["author_url"] = f"https://www.curseforge.com/members/{member_slug}/projects"
                if not out.get("author_name"):
                    out["author_name"] = member_slug

    return out


def build_project_catalog(
    session,
    *,
    projects: Sequence[dict[str, Any]],
    timeout: int,
    retries: int,
    curseforge_api_key: str = "",
) -> list[dict[str, str]]:
    catalog: list[dict[str, str]] = []

    for project in projects:
        project_name = str(project.get("name") or "").strip()
        if not project_name:
            continue

        entry: dict[str, str] = {"project_name": project_name}
        icon_url = ""

        modrinth_cfg = project.get("modrinth") or {}
        if isinstance(modrinth_cfg, dict):
            modrinth_id = str(modrinth_cfg.get("id") or "").strip()
            if modrinth_id:
                mr_meta = fetch_modrinth_project_metadata(
                    session,
                    project_id_or_slug=modrinth_id,
                    timeout=timeout,
                    retries=retries,
                )
                modrinth_slug = mr_meta.get("slug", modrinth_id)
                entry["modrinth_url"] = f"https://modrinth.com/mod/{modrinth_slug}"
                if mr_meta.get("author_name"):
                    entry["modrinth_author_name"] = mr_meta["author_name"]
                    entry["author_name"] = mr_meta["author_name"]
                if mr_meta.get("author_url"):
                    entry["modrinth_author_url"] = mr_meta["author_url"]
                icon_url = mr_meta.get("icon_url", "")

        curseforge_cfg = project.get("curseforge") or {}
        if isinstance(curseforge_cfg, dict):
            curseforge_slug = str(curseforge_cfg.get("slug") or "").strip()
            if curseforge_slug:
                entry["curseforge_url"] = f"https://www.curseforge.com/minecraft/mc-mods/{curseforge_slug}"

        if entry.get("curseforge_url"):
            cf_meta: dict[str, str] = {}
            if curseforge_api_key and isinstance(curseforge_cfg, dict):
                curseforge_slug = str(curseforge_cfg.get("slug") or "").strip()
                if curseforge_slug:
                    cf_meta = fetch_curseforge_project_metadata_by_api(
                        session,
                        project_slug=curseforge_slug,
                        api_key=curseforge_api_key,
                        timeout=timeout,
                        retries=retries,
                    )
            if not cf_meta:
                cf_meta = fetch_curseforge_project_metadata(
                    session,
                    project_url=entry["curseforge_url"],
                    timeout=timeout,
                    retries=retries,
                )
            if cf_meta.get("author_name"):
                entry["curseforge_author_name"] = cf_meta["author_name"]
                if not entry.get("author_name"):
                    entry["author_name"] = cf_meta["author_name"]
            if cf_meta.get("author_url"):
                entry["curseforge_author_url"] = cf_meta["author_url"]
            if not icon_url:
                icon_url = cf_meta.get("icon_url", "")

        if icon_url:
            entry["icon_url"] = icon_url

        catalog.append(entry)

    return catalog


# ============================================================================
# REPORT QUERIES
# ============================================================================

def compute_item_report_for_date(conn: sqlite3.Connection, snapshot_date: str) -> list[dict[str, Any]]:
    return load_daily_item_rows(conn, snapshot_date)

def load_latest_item_total_rows(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    cur = conn.cursor()
    cur.execute("""
        SELECT
            s.snapshot_date,
            s.platform,
            s.project_name,
            s.project_platform_id,
            s.item_id,
            s.item_name,
            s.version_label,
            s.mod_version,
            s.loader,
            s.game_versions,
            s.total_downloads
        FROM snapshots s
        WHERE s.snapshot_date = (
            SELECT MAX(s2.snapshot_date)
            FROM snapshots s2
            WHERE s2.platform = s.platform
              AND s2.item_id = s.item_id
        )
        ORDER BY s.project_name, s.platform, s.item_name
    """)

    rows = []
    for r in cur.fetchall():
        total = safe_int(r[10], 0)
        rows.append({
            "snapshot_date": r[0],
            "platform": r[1],
            "project_name": r[2],
            "project_platform_id": r[3],
            "item_id": r[4],
            "item_name": r[5],
            "version_label": r[6],
            "mod_version": r[7],
            "loader": r[8],
            "game_versions": r[9],
            "total_downloads": total,
            "loader_group": canonical_loader_group(r[8]),
        })
    return rows


def load_all_daily_item_rows(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    return load_daily_item_rows(conn)


def load_daily_item_rows(
    conn: sqlite3.Connection, snapshot_date: Optional[str] = None
) -> list[dict[str, Any]]:
    cur = conn.cursor()
    first_snapshot_date = cur.execute("SELECT MIN(snapshot_date) FROM snapshots").fetchone()[0]
    cur.execute("""
        SELECT
            s.snapshot_date,
            s.platform,
            s.project_name,
            s.project_platform_id,
            s.item_id,
            s.item_name,
            s.version_label,
            s.mod_version,
            s.loader,
            s.game_versions,
            s.total_downloads,
            (
                SELECT s2.total_downloads
                FROM snapshots s2
                WHERE s2.platform = s.platform
                  AND s2.item_id = s.item_id
                  AND s2.snapshot_date < s.snapshot_date
                ORDER BY s2.snapshot_date DESC
                LIMIT 1
            ) AS previous_total,
            CASE WHEN s.platform = 'curseforge' THEN (
                SELECT MAX(s2.snapshot_date)
                FROM snapshots s2
                WHERE s2.project_name = s.project_name
                  AND s2.platform = s.platform
                  AND s2.snapshot_date < s.snapshot_date
            ) END AS previous_project_date,
            date(s.snapshot_date, '-1 day') AS yesterday
        FROM snapshots s
        WHERE """ + ("s.snapshot_date = ?" if snapshot_date is not None else "1") + """
        ORDER BY s.snapshot_date, s.project_name, s.platform, s.item_name
    """, (snapshot_date,) if snapshot_date is not None else ())

    rows = []
    for r in cur.fetchall():
        prev = r[11]
        total = safe_int(r[10], 0)
        prev_total = safe_int(prev, 0)
        previous_project_date = r[12]
        after_gap = previous_project_date is not None and previous_project_date < r[13]
        change = total - prev_total
        daily = None if r[0] == first_snapshot_date or after_gap else change
        rows.append({
            "snapshot_date": r[0],
            "platform": r[1],
            "project_name": r[2],
            "project_platform_id": r[3],
            "item_id": r[4],
            "item_name": r[5],
            "version_label": r[6],
            "mod_version": r[7],
            "loader": r[8],
            "game_versions": r[9],
            "total_downloads": total,
            "previous_total": prev_total,
            "daily_downloads": daily,
            "gap_previous_snapshot_date": previous_project_date if after_gap else None,
            "gap_downloads": change if after_gap else None,
            "loader_group": canonical_loader_group(r[8]),
        })
    return rows


def summarize_curseforge_gaps(item_rows: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    totals: dict[tuple[str, str, str], int] = defaultdict(int)
    for row in item_rows:
        previous_date = row["gap_previous_snapshot_date"]
        if previous_date is not None:
            totals[(row["project_name"], previous_date, row["snapshot_date"])] += row["gap_downloads"]

    return [
        {
            "project_name": project,
            "previous_snapshot_date": previous_date,
            "recovery_date": recovery_date,
            "gap_downloads": change,
        }
        for (project, previous_date, recovery_date), change in sorted(totals.items())
    ]


def aggregate_daily_project_totals(item_rows: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    grouped: dict[tuple[str, str, str], int] = defaultdict(int)
    for row in item_rows:
        daily = row["daily_downloads"]
        if daily is None:
            continue
        key = (row["snapshot_date"], row["project_name"], row["platform"])
        grouped[key] += safe_int(daily, 0)

    records = []
    for (snapshot_date, project_name, platform), total in sorted(grouped.items()):
        records.append({
            "snapshot_date": snapshot_date,
            "project_name": project_name,
            "platform": platform,
            "daily_downloads": total,
        })
    return records


def aggregate_daily_loader_totals(item_rows: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    grouped: dict[tuple[str, str, str, str], int] = defaultdict(int)
    for row in item_rows:
        daily = row["daily_downloads"]
        if daily is None:
            continue
        key = (
            row["snapshot_date"],
            row["project_name"],
            row["platform"],
            row["loader_group"],
        )
        grouped[key] += safe_int(daily, 0)

    records = []
    for (snapshot_date, project_name, platform, loader_group), total in sorted(grouped.items()):
        records.append({
            "snapshot_date": snapshot_date,
            "project_name": project_name,
            "platform": platform,
            "loader_group": loader_group,
            "daily_downloads": total,
        })
    return records


def aggregate_daily_mc_version_totals(item_rows: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    grouped: dict[tuple[str, str, str, str], int] = defaultdict(int)
    for row in item_rows:
        daily = row["daily_downloads"]
        if daily is None:
            continue
        mc_version = row_primary_mc_version(row)
        key = (row["snapshot_date"], row["project_name"], row["platform"], mc_version)
        grouped[key] += safe_int(daily, 0)

    records = []
    for (snapshot_date, project_name, platform, mc_version), total in sorted(grouped.items()):
        records.append({
            "snapshot_date": snapshot_date,
            "project_name": project_name,
            "platform": platform,
            "mc_version": mc_version,
            "daily_downloads": total,
        })
    return records


def aggregate_daily_mod_version_totals(item_rows: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    grouped: dict[tuple[str, str, str, str], int] = defaultdict(int)
    for row in item_rows:
        daily = row["daily_downloads"]
        if daily is None:
            continue
        key = (row["snapshot_date"], row["project_name"], row["platform"], row.get("mod_version", "unknown") or "unknown")
        grouped[key] += safe_int(daily, 0)

    records = []
    for (snapshot_date, project_name, platform, mod_version), total in sorted(grouped.items()):
        records.append({
            "snapshot_date": snapshot_date,
            "project_name": project_name,
            "platform": platform,
            "mod_version": mod_version,
            "daily_downloads": total,
        })
    return records


def add_rolling_average(
    records: Sequence[dict[str, Any]],
    *,
    group_keys: Sequence[str],
    value_key: str,
    output_key: str,
    window_days: int,
) -> list[dict[str, Any]]:
    grouped: dict[tuple, list[dict[str, Any]]] = defaultdict(list)
    for rec in records:
        key = tuple(rec[k] for k in group_keys)
        grouped[key].append(dict(rec))

    out: list[dict[str, Any]] = []
    for _, group in grouped.items():
        group.sort(key=lambda x: x["snapshot_date"])
        history: list[float] = []
        for rec in group:
            val = float(rec.get(value_key, 0) or 0)
            trailing = history[-window_days:]
            rec[output_key] = None if not trailing else sum(trailing) / len(trailing)
            history.append(val)
            out.append(rec)

    out.sort(key=lambda x: tuple(x[k] for k in group_keys) + (x["snapshot_date"],))
    return out


def detect_spikes(
    records: Sequence[dict[str, Any]],
    *,
    value_key: str,
    baseline_key: str,
    min_multiplier: float,
    min_absolute_increase: int,
) -> list[dict[str, Any]]:
    spikes: list[dict[str, Any]] = []
    for rec in records:
        value = rec.get(value_key)
        baseline = rec.get(baseline_key)
        if value is None or baseline in (None, 0):
            continue

        value_f = float(value)
        baseline_f = float(baseline)
        if value_f >= baseline_f * min_multiplier and (value_f - baseline_f) >= min_absolute_increase:
            spike = dict(rec)
            spike["spike_multiplier"] = value_f / baseline_f if baseline_f else None
            spike["spike_absolute_increase"] = value_f - baseline_f
            spikes.append(spike)

    spikes.sort(key=lambda x: (x["snapshot_date"], x.get("spike_multiplier", 0)), reverse=True)
    return spikes


def upsert_spikes(conn: sqlite3.Connection, spikes: Sequence[dict[str, Any]]) -> None:
    if not spikes:
        return

    detected_at = et_now_timestamp()
    rows: list[tuple[Any, ...]] = []
    for spike in spikes:
        rows.append((
            str(spike.get("snapshot_date", "")),
            str(spike.get("project_name", "")),
            str(spike.get("platform", "")),
            safe_int(spike.get("daily_downloads"), 0),
            spike.get("rolling_avg_7d"),
            str(spike.get("release_tags", "") or ""),
            spike.get("spike_multiplier"),
            spike.get("spike_absolute_increase"),
            detected_at,
        ))

    with conn:
        conn.executemany("""
            INSERT INTO spikes (
                snapshot_date, project_name, platform, daily_downloads, rolling_avg_7d,
                release_tags, spike_multiplier, spike_absolute_increase, detected_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(snapshot_date, project_name, platform) DO UPDATE SET
                daily_downloads = excluded.daily_downloads,
                rolling_avg_7d = excluded.rolling_avg_7d,
                release_tags = excluded.release_tags,
                spike_multiplier = excluded.spike_multiplier,
                spike_absolute_increase = excluded.spike_absolute_increase,
                detected_at = excluded.detected_at
        """, rows)


def load_persisted_spikes(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    cur = conn.cursor()
    cur.execute("""
        SELECT
            snapshot_date, project_name, platform, daily_downloads, rolling_avg_7d,
            release_tags, spike_multiplier, spike_absolute_increase, detected_at
        FROM spikes
        ORDER BY snapshot_date DESC, spike_multiplier DESC, project_name, platform
    """)
    return [
        {
            "snapshot_date": r[0],
            "project_name": r[1],
            "platform": r[2],
            "daily_downloads": r[3],
            "rolling_avg_7d": r[4],
            "release_tags": r[5],
            "spike_multiplier": r[6],
            "spike_absolute_increase": r[7],
            "detected_at": r[8],
        }
        for r in cur.fetchall()
    ]


def load_release_tags(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    cur = conn.cursor()
    cur.execute("""
        SELECT release_date, project_name, tag, notes
        FROM release_tags
        ORDER BY release_date, project_name, tag
    """)
    return [
        {
            "release_date": r[0],
            "project_name": r[1],
            "tag": r[2],
            "notes": r[3],
        }
        for r in cur.fetchall()
    ]


def normalized_release_project_key(project_name: Any) -> str:
    key = str(project_name or "").strip().lower()
    while True:
        stripped = re.sub(r"\s*\([^)]*\)\s*$", "", key).strip()
        if stripped == key:
            return key
        key = stripped


def attach_release_tags_to_records(
    records: Sequence[dict[str, Any]],
    tags: Sequence[dict[str, Any]],
) -> list[dict[str, Any]]:
    tag_map: dict[tuple[str, str], list[str]] = defaultdict(list)
    for tag in tags:
        release_date = str(tag["release_date"]).strip()
        exact_key = str(tag["project_name"]).strip().lower()
        base_key = normalized_release_project_key(tag["project_name"])
        tag_map[(release_date, exact_key)].append(tag["tag"])
        if base_key and base_key != exact_key:
            tag_map[(release_date, base_key)].append(tag["tag"])

    out = []
    for rec in records:
        key = (rec["snapshot_date"], normalized_release_project_key(rec["project_name"]))
        rec2 = dict(rec)
        rec2["release_tags"] = ",".join(dict.fromkeys(tag_map.get(key, [])))
        out.append(rec2)
    return out


def summarize_latest_loader_breakdown(item_rows_today: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    grouped: dict[str, int] = defaultdict(int)
    for row in item_rows_today:
        daily = row["daily_downloads"]
        if daily is None:
            continue
        key = row["loader_group"]
        grouped[key] += safe_int(daily, 0)

    out = []
    for loader_group, total in sorted(grouped.items()):
        out.append({
            "loader_group": loader_group,
            "daily_downloads": total,
        })
    return out


def summarize_latest_mc_breakdown(item_rows_today: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    grouped: dict[str, int] = defaultdict(int)
    for row in item_rows_today:
        daily = row["daily_downloads"]
        if daily is None:
            continue
        key = row_primary_mc_version(row)
        grouped[key] += safe_int(daily, 0)

    out = []
    for mc_version, total in sorted(grouped.items()):
        out.append({
            "mc_version": mc_version,
            "daily_downloads": total,
        })
    return out


def summarize_latest_platform_breakdown(item_rows_today: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    grouped: dict[str, int] = defaultdict(int)
    for row in item_rows_today:
        daily = row["daily_downloads"]
        if daily is None:
            continue
        key = row["platform"]
        grouped[key] += safe_int(daily, 0)

    out = []
    for platform, total in sorted(grouped.items()):
        out.append({
            "platform": platform,
            "daily_downloads": total,
        })
    return out


def summarize_latest_platform_totals(item_rows_today: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    grouped: dict[str, int] = defaultdict(int)
    for row in item_rows_today:
        key = row["platform"]
        grouped[key] += safe_int(row["total_downloads"], 0)

    out = []
    for platform, total in sorted(grouped.items()):
        out.append({
            "platform": platform,
            "total_downloads": total,
        })
    return out


def summarize_latest_loader_totals(item_rows_today: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    grouped: dict[str, int] = defaultdict(int)
    for row in item_rows_today:
        key = row["loader_group"]
        grouped[key] += safe_int(row["total_downloads"], 0)

    out = []
    for loader_group, total in sorted(grouped.items()):
        out.append({
            "loader_group": loader_group,
            "total_downloads": total,
        })
    return out


def summarize_latest_mc_totals(item_rows_today: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    grouped: dict[str, int] = defaultdict(int)
    for row in item_rows_today:
        key = row_primary_mc_version(row)
        grouped[key] += safe_int(row["total_downloads"], 0)

    out = []
    for mc_version, total in sorted(grouped.items(), key=lambda kv: kv[1], reverse=True):
        out.append({
            "mc_version": mc_version,
            "total_downloads": total,
        })
    return out


def summarize_latest_mod_totals(item_rows_today: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    grouped: dict[str, int] = defaultdict(int)
    for row in item_rows_today:
        key = row.get("mod_version", "unknown") or "unknown"
        grouped[key] += safe_int(row["total_downloads"], 0)

    out = []
    for mod_version, total in sorted(grouped.items(), key=lambda kv: kv[1], reverse=True):
        out.append({
            "mod_version": mod_version,
            "total_downloads": total,
        })
    return out


def summarize_latest_mod_breakdown(item_rows_today: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    grouped: dict[str, int] = defaultdict(int)
    for row in item_rows_today:
        daily = row["daily_downloads"]
        if daily is None:
            continue
        key = row.get("mod_version", "unknown") or "unknown"
        grouped[key] += safe_int(daily, 0)

    out = []
    for mod_version, total in sorted(grouped.items()):
        out.append({
            "mod_version": mod_version,
            "daily_downloads": total,
        })
    return out


# ============================================================================
# EXPORTS
# ============================================================================

def write_csv(path: Path, rows: Sequence[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    rows = list(rows)
    if not rows:
        path.write_text("", encoding="utf-8")
        return

    fieldnames: list[str] = []
    for row in rows:
        for key in row.keys():
            if key not in fieldnames:
                fieldnames.append(key)

    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")


def upsert_project_catalog(conn: sqlite3.Connection, catalog: Sequence[dict[str, str]]) -> None:
    rows: list[tuple[str, str, str]] = []
    updated_at = et_now_timestamp()
    for entry in catalog:
        project_name = str(entry.get("project_name", "")).strip()
        if not project_name:
            continue
        rows.append((project_name, json.dumps(dict(entry), ensure_ascii=False), updated_at))

    if not rows:
        return

    with conn:
        conn.executemany("""
            INSERT INTO project_catalog (project_name, catalog_json, updated_at)
            VALUES (?, ?, ?)
            ON CONFLICT(project_name) DO UPDATE SET
                catalog_json = excluded.catalog_json,
                updated_at = excluded.updated_at
        """, rows)


def load_project_catalog(conn: sqlite3.Connection) -> list[dict[str, str]]:
    cur = conn.cursor()
    cur.execute("""
        SELECT catalog_json
        FROM project_catalog
        ORDER BY project_name
    """)
    rows: list[dict[str, str]] = []
    for (catalog_json,) in cur.fetchall():
        try:
            entry = json.loads(str(catalog_json))
        except json.JSONDecodeError:
            continue
        if isinstance(entry, dict):
            rows.append({str(k): str(v) for k, v in entry.items() if v is not None})
    return rows


def load_existing_summary_project_catalog(output_dir: Path) -> list[dict[str, str]]:
    summary_path = output_dir / "summary.json"
    if not summary_path.exists():
        return []
    try:
        payload = json.loads(summary_path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return []
    raw_catalog = payload.get("project_catalog") if isinstance(payload, dict) else None
    if not isinstance(raw_catalog, list):
        return []
    rows: list[dict[str, str]] = []
    for entry in raw_catalog:
        if isinstance(entry, dict):
            rows.append({str(k): str(v) for k, v in entry.items() if v is not None})
    return rows


def merge_project_catalogs(*catalogs: Sequence[dict[str, str]]) -> list[dict[str, str]]:
    merged_by_key: dict[str, dict[str, str]] = {}
    order: list[str] = []

    for catalog in catalogs:
        for entry in catalog:
            project_name = str(entry.get("project_name", "")).strip()
            if not project_name:
                continue
            key = project_name.lower()
            if key not in merged_by_key:
                merged_by_key[key] = {"project_name": project_name}
                order.append(key)
            merged = merged_by_key[key]
            for field, value in entry.items():
                value_text = str(value).strip()
                if value_text:
                    merged[str(field)] = value_text

    return [merged_by_key[key] for key in order]


def copy_static_dashboard_assets(output_dir: Path) -> None:
    source_dir = Path(__file__).resolve().parent / "docs"
    for filename in ("index.html", "chart.html"):
        source = source_dir / filename
        if not source.exists():
            continue
        target = output_dir / filename
        if source.resolve() == target.resolve():
            continue
        target.write_text(source.read_text(encoding="utf-8"), encoding="utf-8")


# ============================================================================
# CHARTS
# ============================================================================

CHART_SERIES_COLORS = [
    "#0072B2",
    "#D62728",
    "#CC79A7",
    "#E69F00",
    "#56B4E9",
    "#F0E442",
    "#332288",
    "#AA4499",
    "#000000",
]


def chart_series_color(label: str, index: int) -> str:
    if str(label).strip().lower() == "total":
        return "#000000"
    return CHART_SERIES_COLORS[index % len(CHART_SERIES_COLORS)]


def plot_line_chart(
    records: Sequence[dict[str, Any]],
    *,
    x_key: str,
    y_key: str,
    series_key: str,
    title: str,
    output_path: Path,
    dpi: int,
    release_markers: Optional[dict[str, list[str]]] = None,
    moving_average_window_days: int = 7,
    curseforge_gaps: Sequence[dict[str, Any]] = (),
) -> bool:
    if not records:
        return False

    def moving_average(values: Sequence[float], window_days: int) -> list[Optional[float]]:
        averages: list[Optional[float]] = []
        window: list[float] = []
        running_total = 0.0
        for value in values:
            window.append(value)
            running_total += value
            if len(window) > window_days:
                running_total -= window.pop(0)
            averages.append(running_total / window_days if len(window) == window_days else None)
        return averages

    series_map: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for rec in records:
        series_map[str(rec[series_key])].append(rec)

    def parse_chart_date(value: Any) -> Optional[dt.date]:
        try:
            return dt.date.fromisoformat(str(value))
        except ValueError:
            return None

    use_date_axis = all(parse_chart_date(rec.get(x_key)) is not None for rec in records)

    plt.figure(figsize=(11, 6), dpi=dpi)
    for series_index, (label, series) in enumerate(sorted(series_map.items())):
        series = sorted(
            series,
            key=lambda r: parse_chart_date(r.get(x_key)) if use_date_axis else str(r.get(x_key, "")),
        )
        xs = [
            parse_chart_date(r.get(x_key)) if use_date_axis else r[x_key]
            for r in series
        ]
        ys = [max(0, r.get(y_key, 0) or 0) for r in series]
        line_xs, line_ys = xs, ys
        if use_date_axis and label.lower() == "curseforge":
            line_xs, line_ys = [], []
            for index, (x, y) in enumerate(zip(xs, ys)):
                if index and (x - xs[index - 1]).days > 1:
                    line_xs.append(xs[index - 1] + dt.timedelta(days=1))
                    line_ys.append(float("nan"))
                line_xs.append(x)
                line_ys.append(y)
        (line,) = plt.plot(line_xs, line_ys, marker="o", label=label, color=chart_series_color(label, series_index))
        if moving_average_window_days > 1 and ys:
            avg_ys = moving_average([float(y) for y in ys], moving_average_window_days)
            avg_by_x = dict(zip(xs, avg_ys))
            avg_values = [avg_by_x.get(x) for x in line_xs]
            plt.plot(
                line_xs,
                avg_values,
                color=line.get_color(),
                linestyle="--",
                linewidth=2,
                alpha=0.85,
                label=f"{label} {moving_average_window_days}-day avg",
            )

    plt.ylim(0, max(plt.ylim()[1], 1))
    if release_markers:
        x_values = sorted(
            {str(r.get(x_key, "")) for r in records if str(r.get(x_key, ""))},
            key=lambda x: parse_chart_date(x) if use_date_axis else x,
        )
        has_any_markers = any(release_markers.get(x) for x in x_values)
        if has_any_markers:
            y_min, y_max = plt.ylim()
            y_span = max(y_max - y_min, 1.0)
            label_y = y_max - y_span * 0.02
            for x in x_values:
                labels = [lbl for lbl in release_markers.get(x, []) if str(lbl).strip()]
                labels = list(dict.fromkeys(labels))
                if not labels:
                    continue
                marker_x = parse_chart_date(x) if use_date_axis else x
                plt.axvline(x=marker_x, color="#b91c1c", linestyle="--", linewidth=1, alpha=0.4)
                label_text = " | ".join(labels[:2])
                if len(labels) > 2:
                    label_text += f" (+{len(labels) - 2})"
                plt.text(
                    marker_x,
                    label_y,
                    label_text,
                    rotation=90,
                    va="top",
                    ha="center",
                    fontsize=8,
                    color="#7f1d1d",
                    clip_on=True,
                )

    if use_date_axis:
        shade_curseforge_gaps(curseforge_gaps)
    plt.title(title)
    plt.xlabel("Date")
    plt.ylabel(y_key.replace("_", " ").title())
    if use_date_axis:
        ax = plt.gca()
        ax.xaxis.set_major_locator(mdates.AutoDateLocator())
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y-%m-%d"))
    plt.xticks(rotation=45, ha="right")
    if len(series_map) <= 12:
        legend_cols = 2 if len(series_map) > 4 else 1
        plt.legend(fontsize=8, ncol=legend_cols)
    plt.tight_layout()
    output_path.parent.mkdir(parents=True, exist_ok=True)
    plt.savefig(output_path)
    plt.close()
    return True


def plot_bar_chart(
    records: Sequence[dict[str, Any]],
    *,
    x_key: str,
    y_key: str,
    title: str,
    output_path: Path,
    dpi: int,
    release_markers: Optional[dict[str, list[str]]] = None,
) -> bool:
    if not records:
        return False

    rows = sorted(records, key=lambda r: r[x_key])
    xs = [r[x_key] for r in rows]
    ys = [max(0, safe_int(r.get(y_key, 0), 0)) for r in rows]

    plt.figure(figsize=(11, 6), dpi=dpi)
    plt.bar(xs, ys, color=CHART_SERIES_COLORS[0])
    plt.ylim(0, max(plt.ylim()[1], 1))
    if release_markers:
        has_any_markers = any(release_markers.get(str(x)) for x in xs)
        if has_any_markers:
            y_min, y_max = plt.ylim()
            y_span = max(y_max - y_min, 1.0)
            label_y = y_max - y_span * 0.02
            for x in xs:
                labels = [lbl for lbl in release_markers.get(str(x), []) if str(lbl).strip()]
                labels = list(dict.fromkeys(labels))
                if not labels:
                    continue
                plt.axvline(x=x, color="#b91c1c", linestyle="--", linewidth=1, alpha=0.4)
                label_text = " | ".join(labels[:2])
                if len(labels) > 2:
                    label_text += f" (+{len(labels) - 2})"
                plt.text(
                    x,
                    label_y,
                    label_text,
                    rotation=90,
                    va="top",
                    ha="center",
                    fontsize=8,
                    color="#7f1d1d",
                    clip_on=True,
                )
    plt.title(title)
    plt.xlabel("Date")
    plt.ylabel(y_key.replace("_", " ").title())
    plt.xticks(rotation=45, ha="right")
    plt.tight_layout()
    output_path.parent.mkdir(parents=True, exist_ok=True)
    plt.savefig(output_path)
    plt.close()
    return True


def plot_stacked_bar_chart(
    records: Sequence[dict[str, Any]],
    *,
    x_key: str,
    y_key: str,
    series_key: str,
    title: str,
    output_path: Path,
    dpi: int,
    release_markers: Optional[dict[str, list[str]]] = None,
    curseforge_gaps: Sequence[dict[str, Any]] = (),
) -> bool:
    if not records:
        return False

    x_values = sorted({str(r.get(x_key, "")) for r in records if str(r.get(x_key, ""))})
    def parse_chart_date(value: Any) -> Optional[dt.date]:
        try:
            return dt.date.fromisoformat(str(value))
        except ValueError:
            return None

    use_date_axis = all(parse_chart_date(x) is not None for x in x_values)
    x_plot_values = [parse_chart_date(x) if use_date_axis else x for x in x_values]
    series_values: list[str] = []
    for rec in records:
        series = str(rec.get(series_key, "")).strip()
        if series and series not in series_values:
            series_values.append(series)
    if not x_values or not series_values:
        return False

    values: dict[tuple[str, str], int] = defaultdict(int)
    for rec in records:
        x = str(rec.get(x_key, "")).strip()
        series = str(rec.get(series_key, "")).strip()
        if not x or not series:
            continue
        values[(x, series)] += safe_int(rec.get(y_key, 0), 0)

    plt.figure(figsize=(11, 6), dpi=dpi)
    bottoms = [0] * len(x_values)
    for series_index, series in enumerate(series_values):
        ys = [max(0, values.get((x, series), 0)) for x in x_values]
        plt.bar(x_plot_values, ys, bottom=bottoms, label=series, color=chart_series_color(series, series_index))
        bottoms = [bottom + y for bottom, y in zip(bottoms, ys)]

    plt.ylim(0, max(plt.ylim()[1], 1))
    if release_markers:
        has_any_markers = any(release_markers.get(str(x)) for x in x_values)
        if has_any_markers:
            y_min, y_max = plt.ylim()
            y_span = max(y_max - y_min, 1.0)
            label_y = y_max - y_span * 0.02
            for x in x_values:
                labels = [lbl for lbl in release_markers.get(str(x), []) if str(lbl).strip()]
                labels = list(dict.fromkeys(labels))
                if not labels:
                    continue
                marker_x = parse_chart_date(x) if use_date_axis else x
                plt.axvline(x=marker_x, color="#b91c1c", linestyle="--", linewidth=1, alpha=0.4)
                label_text = " | ".join(labels[:2])
                if len(labels) > 2:
                    label_text += f" (+{len(labels) - 2})"
                plt.text(
                    marker_x,
                    label_y,
                    label_text,
                    rotation=90,
                    va="top",
                    ha="center",
                    fontsize=8,
                    color="#7f1d1d",
                    clip_on=True,
                )

    if use_date_axis:
        shade_curseforge_gaps(curseforge_gaps)
    plt.title(title)
    plt.xlabel("Date")
    plt.ylabel(y_key.replace("_", " ").title())
    if use_date_axis:
        ax = plt.gca()
        ax.xaxis.set_major_locator(mdates.AutoDateLocator())
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y-%m-%d"))
    plt.xticks(rotation=45, ha="right")
    if len(series_values) <= 12:
        legend_cols = 2 if len(series_values) > 4 else 1
        plt.legend(fontsize=8, ncol=legend_cols)
    plt.tight_layout()
    output_path.parent.mkdir(parents=True, exist_ok=True)
    plt.savefig(output_path)
    plt.close()
    return True


def shade_curseforge_gaps(gaps: Sequence[dict[str, Any]]) -> None:
    ranges = sorted(
        (
            mdates.date2num(dt.date.fromisoformat(gap["previous_snapshot_date"])) + 0.5,
            mdates.date2num(dt.date.fromisoformat(gap["recovery_date"])) + 0.5,
        )
        for gap in gaps
    )
    merged: list[tuple[float, float]] = []
    for start, end in ranges:
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(end, merged[-1][1]))
        else:
            merged.append((start, end))
    for index, (start, end) in enumerate(merged):
        plt.axvspan(
            start, end, color="#f59e0b", alpha=0.18,
            label="Partial data (CurseForge gap)" if index == 0 else None,
        )


def build_charts(
    output_dir: Path,
    daily_project_records: Sequence[dict[str, Any]],
    daily_loader_records: Sequence[dict[str, Any]],
    daily_mc_records: Sequence[dict[str, Any]],
    daily_mod_records: Sequence[dict[str, Any]],
    configured_project_names: Sequence[str],
    release_tags: Sequence[dict[str, Any]],
    dpi: int,
    curseforge_gaps: Sequence[dict[str, Any]] = (),
) -> list[Path]:
    chart_paths: list[Path] = []

    def slugify_project_name(name: str) -> str:
        slug = re.sub(r"[^a-z0-9]+", "-", str(name).strip().lower())
        slug = re.sub(r"-{2,}", "-", slug).strip("-")
        return slug or "project"

    def add_chart(
        records: Sequence[dict[str, Any]],
        *,
        x_key: str,
        y_key: str,
        series_key: str,
        title: str,
        path: Path,
        project_name: Optional[str] = None,
    ) -> None:
        if plot_line_chart(
            records,
            x_key=x_key,
            y_key=y_key,
            series_key=series_key,
            title=title,
            output_path=path,
            dpi=dpi,
            release_markers=release_markers_for_project(project_name),
            curseforge_gaps=[
                gap for gap in curseforge_gaps
                if project_name is None or gap["project_name"].strip().lower() == project_name
            ],
        ):
            chart_paths.append(path)

    def release_markers_for_project(project_name: Optional[str] = None) -> dict[str, list[str]]:
        project_key = normalized_release_project_key(project_name)
        markers: dict[str, list[str]] = defaultdict(list)
        for tag in release_tags:
            release_date = str(tag.get("release_date", "")).strip()
            raw_project = str(tag.get("project_name", "")).strip()
            tag_text = str(tag.get("tag", "")).strip()
            if not release_date or not tag_text:
                continue
            tag_project_key = raw_project.lower()
            if project_key:
                if tag_project_key != project_key and normalized_release_project_key(raw_project) != project_key:
                    continue
                label = tag_text
            else:
                label = f"{raw_project}:{tag_text}" if raw_project else tag_text
            markers[release_date].append(label)
        return markers

    def cumulative_records(
        records: Sequence[dict[str, Any]],
        *,
        x_key: str,
        y_key: str,
        out_key: str,
    ) -> list[dict[str, Any]]:
        running = 0
        out: list[dict[str, Any]] = []
        for rec in sorted(records, key=lambda r: r[x_key]):
            running += safe_int(rec.get(y_key, 0), 0)
            out.append({
                x_key: rec[x_key],
                out_key: running,
            })
        return out

    project_display_by_key: dict[str, str] = {}
    project_order: list[str] = []

    def register_project_display(value: Any) -> None:
        display = str(value or "").strip()
        if not display:
            return
        key = display.lower()
        if key in project_display_by_key:
            return
        project_display_by_key[key] = display
        project_order.append(key)

    for name in configured_project_names:
        register_project_display(name)
    for rec in daily_project_records:
        register_project_display(rec.get("project_name"))
    for gap in curseforge_gaps:
        register_project_display(gap["project_name"])

    def display_project_name(value: Any) -> str:
        display = str(value or "").strip()
        if not display:
            return "unknown"
        return project_display_by_key.get(display.lower(), display)

    project_series = [project_display_by_key[key] for key in project_order]
    all_dates = sorted({
        str(rec.get("snapshot_date", "")).strip()
        for rec in daily_project_records
        if str(rec.get("snapshot_date", "")).strip()
    })
    by_project_daily_map: dict[tuple[str, str], int] = defaultdict(int)
    for rec in daily_project_records:
        snapshot_date = str(rec.get("snapshot_date", "")).strip()
        if not snapshot_date:
            continue
        project_name = display_project_name(rec.get("project_name"))
        by_project_daily_map[(snapshot_date, project_name)] += safe_int(rec["daily_downloads"], 0)

    by_total: list[dict[str, Any]] = []
    if all_dates and project_series:
        started_projects = {project_name: False for project_name in project_series}
        total_started = False
        for snapshot_date in all_dates:
            total_daily_downloads = 0
            for project_name in project_series:
                daily_downloads = by_project_daily_map.get((snapshot_date, project_name), 0)
                total_daily_downloads += daily_downloads
                if daily_downloads > 0:
                    started_projects[project_name] = True
                if not started_projects[project_name]:
                    continue
                by_total.append({
                    "snapshot_date": snapshot_date,
                    "daily_downloads": daily_downloads,
                    "series": project_name,
                })
            if total_daily_downloads > 0:
                total_started = True
            if total_started:
                by_total.append({
                    "snapshot_date": snapshot_date,
                    "daily_downloads": total_daily_downloads,
                    "series": "Total",
                })

    add_chart(
        by_total,
        x_key="snapshot_date",
        y_key="daily_downloads",
        series_key="series",
        title="Total Daily Downloads",
        path=output_dir / "charts" / "total_daily_downloads.png",
        project_name=None,
    )

    by_total_cumulative: list[dict[str, Any]] = []
    running_by_project = {project_name: 0 for project_name in project_series}
    gap_downloads: dict[tuple[str, str], int] = defaultdict(int)
    for gap in curseforge_gaps:
        project = display_project_name(gap["project_name"])
        gap_downloads[(gap["recovery_date"], project)] += gap["gap_downloads"]
    cumulative_dates = sorted(set(all_dates) | {date for date, _ in gap_downloads})
    for snapshot_date in cumulative_dates:
        for project_name in project_series:
            running_by_project[project_name] += by_project_daily_map.get((snapshot_date, project_name), 0)
            running_by_project[project_name] += gap_downloads.get((snapshot_date, project_name), 0)
            by_total_cumulative.append({
                "snapshot_date": snapshot_date,
                "cumulative_downloads": running_by_project[project_name],
                "series": project_name,
            })
    if plot_stacked_bar_chart(
        [
            rec
            for rec in by_total
            if str(rec.get("series", "")).strip().lower() != "total"
        ],
        x_key="snapshot_date",
        y_key="daily_downloads",
        series_key="series",
        title="Daily Downloads by Project (Stacked)",
        output_path=output_dir / "charts" / "total_daily_downloads_stacked_bar.png",
        dpi=dpi,
        release_markers=release_markers_for_project(None),
        curseforge_gaps=curseforge_gaps,
    ):
        chart_paths.append(output_dir / "charts" / "total_daily_downloads_stacked_bar.png")

    if plot_stacked_bar_chart(
        by_total_cumulative,
        x_key="snapshot_date",
        y_key="cumulative_downloads",
        series_key="series",
        title="Total Downloads by Project (Cumulative)",
        output_path=output_dir / "charts" / "total_daily_downloads_bar.png",
        dpi=dpi,
        release_markers=release_markers_for_project(None),
    ):
        chart_paths.append(output_dir / "charts" / "total_daily_downloads_bar.png")

    by_platform_map: dict[tuple[str, str], int] = defaultdict(int)
    for rec in daily_project_records:
        key = (rec["snapshot_date"], rec["platform"])
        by_platform_map[key] += safe_int(rec["daily_downloads"], 0)

    by_platform: list[dict[str, Any]] = []
    for (snapshot_date, platform), daily_downloads in sorted(by_platform_map.items()):
        by_platform.append({
            "snapshot_date": snapshot_date,
            "platform": platform,
            "daily_downloads": daily_downloads,
            "series": platform,
        })

    path = output_dir / "charts" / "downloads_by_platform.png"
    add_chart(
        by_platform,
        x_key="snapshot_date",
        y_key="daily_downloads",
        series_key="series",
        title="Daily Downloads by Platform",
        path=path,
        project_name=None,
    )

    by_loader_map: dict[tuple[str, str], int] = defaultdict(int)
    for rec in daily_loader_records:
        key = (rec["snapshot_date"], rec["loader_group"])
        by_loader_map[key] += safe_int(rec["daily_downloads"], 0)

    by_loader: list[dict[str, Any]] = []
    for (snapshot_date, loader_group), daily_downloads in sorted(by_loader_map.items()):
        by_loader.append({
            "snapshot_date": snapshot_date,
            "loader_group": loader_group,
            "daily_downloads": daily_downloads,
            "series": loader_group,
        })

    path = output_dir / "charts" / "downloads_by_loader.png"
    add_chart(
        by_loader,
        x_key="snapshot_date",
        y_key="daily_downloads",
        series_key="series",
        title="Daily Downloads by Loader",
        path=path,
        project_name=None,
    )

    by_mc_map: dict[tuple[str, str], int] = defaultdict(int)
    for rec in daily_mc_records:
        key = (rec["snapshot_date"], mc_chart_bucket(str(rec["mc_version"])))
        by_mc_map[key] += safe_int(rec["daily_downloads"], 0)

    by_mc: list[dict[str, Any]] = []
    for (snapshot_date, mc_version), daily_downloads in sorted(by_mc_map.items()):
        by_mc.append({
            "snapshot_date": snapshot_date,
            "mc_version": mc_version,
            "daily_downloads": daily_downloads,
            "series": mc_version,
        })

    version_totals: dict[str, int] = defaultdict(int)
    for rec in by_mc:
        version_totals[rec["series"]] += safe_int(rec["daily_downloads"], 0)

    top_series = set(sorted(version_totals, key=version_totals.get, reverse=True)[:8])
    by_mc = [rec for rec in by_mc if rec["series"] in top_series]

    path = output_dir / "charts" / "downloads_by_mc_version_top8.png"
    add_chart(
        by_mc,
        x_key="snapshot_date",
        y_key="daily_downloads",
        series_key="series",
        title="Daily Downloads by Minecraft Version (Top 8)",
        path=path,
        project_name=None,
    )

    by_mod_map: dict[tuple[str, str], int] = defaultdict(int)
    for rec in daily_mod_records:
        key = (rec["snapshot_date"], rec["mod_version"])
        by_mod_map[key] += safe_int(rec["daily_downloads"], 0)

    by_mod: list[dict[str, Any]] = []
    for (snapshot_date, mod_version), daily_downloads in sorted(by_mod_map.items()):
        by_mod.append({
            "snapshot_date": snapshot_date,
            "mod_version": mod_version,
            "daily_downloads": daily_downloads,
            "series": mod_version,
        })

    mod_totals: dict[str, int] = defaultdict(int)
    for rec in by_mod:
        mod_totals[rec["series"]] += safe_int(rec["daily_downloads"], 0)

    top_mod_series = set(sorted(mod_totals, key=mod_totals.get, reverse=True)[:8])
    by_mod = [rec for rec in by_mod if rec["series"] in top_mod_series]

    path = output_dir / "charts" / "downloads_by_mod_version_top8.png"
    add_chart(
        by_mod,
        x_key="snapshot_date",
        y_key="daily_downloads",
        series_key="series",
        title="Daily Downloads by Mod Version (Top 8)",
        path=path,
        project_name=None,
    )

    project_keys = sorted({
        str(rec.get("project_name", "")).strip().lower()
        for rec in daily_project_records
        if str(rec.get("project_name", "")).strip()
    } | {
        str(name).strip().lower()
        for name in configured_project_names
        if str(name).strip()
    })
    projects_root = output_dir / "charts" / "projects"
    expected_slugs = {slugify_project_name(name) for name in project_keys}
    if projects_root.exists():
        for child in projects_root.iterdir():
            if child.is_dir() and child.name not in expected_slugs:
                shutil.rmtree(child, ignore_errors=True)

    for project_name in project_keys:
        project_slug = slugify_project_name(project_name)
        project_dir = projects_root / project_slug
        project_dir.mkdir(parents=True, exist_ok=True)

        project_total_map: dict[str, int] = defaultdict(int)
        for rec in daily_project_records:
            if str(rec.get("project_name", "")).strip().lower() != project_name:
                continue
            project_total_map[rec["snapshot_date"]] += safe_int(rec["daily_downloads"], 0)

        project_total_rows: list[dict[str, Any]] = []
        for snapshot_date, daily_downloads in sorted(project_total_map.items()):
            project_total_rows.append({
                "snapshot_date": snapshot_date,
                "daily_downloads": daily_downloads,
                "series": project_name,
            })
        add_chart(
            project_total_rows,
            x_key="snapshot_date",
            y_key="daily_downloads",
            series_key="series",
            title=f"{project_name}: Total Daily Downloads",
            path=project_dir / "total_daily_downloads.png",
            project_name=project_name,
        )
        project_cumulative_inputs = dict(project_total_map)
        for (date, project), change in gap_downloads.items():
            if project.strip().lower() == project_name:
                project_cumulative_inputs[date] = project_cumulative_inputs.get(date, 0) + change
        project_total_cumulative = cumulative_records(
            [
                {"snapshot_date": date, "daily_downloads": change}
                for date, change in project_cumulative_inputs.items()
            ],
            x_key="snapshot_date",
            y_key="daily_downloads",
            out_key="cumulative_downloads",
        )
        if plot_bar_chart(
            project_total_cumulative,
            x_key="snapshot_date",
            y_key="cumulative_downloads",
            title=f"{project_name}: Total Downloads (Cumulative by Day)",
            output_path=project_dir / "total_daily_downloads_bar.png",
            dpi=dpi,
            release_markers=release_markers_for_project(project_name),
        ):
            chart_paths.append(project_dir / "total_daily_downloads_bar.png")

        project_platform_map: dict[tuple[str, str], int] = defaultdict(int)
        for rec in daily_project_records:
            if str(rec.get("project_name", "")).strip().lower() != project_name:
                continue
            key = (rec["snapshot_date"], rec["platform"])
            project_platform_map[key] += safe_int(rec["daily_downloads"], 0)

        project_platform_rows: list[dict[str, Any]] = []
        for (snapshot_date, platform), daily_downloads in sorted(project_platform_map.items()):
            project_platform_rows.append({
                "snapshot_date": snapshot_date,
                "platform": platform,
                "daily_downloads": daily_downloads,
                "series": platform,
            })
        add_chart(
            project_platform_rows,
            x_key="snapshot_date",
            y_key="daily_downloads",
            series_key="series",
            title=f"{project_name}: Daily Downloads by Platform",
            path=project_dir / "downloads_by_platform.png",
            project_name=project_name,
        )

        project_loader_map: dict[tuple[str, str], int] = defaultdict(int)
        for rec in daily_loader_records:
            if str(rec.get("project_name", "")).strip().lower() != project_name:
                continue
            key = (rec["snapshot_date"], rec["loader_group"])
            project_loader_map[key] += safe_int(rec["daily_downloads"], 0)

        project_loader_rows: list[dict[str, Any]] = []
        for (snapshot_date, loader_group), daily_downloads in sorted(project_loader_map.items()):
            project_loader_rows.append({
                "snapshot_date": snapshot_date,
                "loader_group": loader_group,
                "daily_downloads": daily_downloads,
                "series": loader_group,
            })
        add_chart(
            project_loader_rows,
            x_key="snapshot_date",
            y_key="daily_downloads",
            series_key="series",
            title=f"{project_name}: Daily Downloads by Loader",
            path=project_dir / "downloads_by_loader.png",
            project_name=project_name,
        )

        project_mc_map: dict[tuple[str, str], int] = defaultdict(int)
        for rec in daily_mc_records:
            if str(rec.get("project_name", "")).strip().lower() != project_name:
                continue
            key = (rec["snapshot_date"], mc_chart_bucket(str(rec["mc_version"])))
            project_mc_map[key] += safe_int(rec["daily_downloads"], 0)

        project_mc_rows: list[dict[str, Any]] = []
        for (snapshot_date, mc_version), daily_downloads in sorted(project_mc_map.items()):
            project_mc_rows.append({
                "snapshot_date": snapshot_date,
                "mc_version": mc_version,
                "daily_downloads": daily_downloads,
                "series": mc_version,
            })
        project_mc_totals: dict[str, int] = defaultdict(int)
        for rec in project_mc_rows:
            project_mc_totals[rec["series"]] += safe_int(rec["daily_downloads"], 0)
        project_mc_top = set(sorted(project_mc_totals, key=project_mc_totals.get, reverse=True)[:8])
        project_mc_rows = [rec for rec in project_mc_rows if rec["series"] in project_mc_top]
        add_chart(
            project_mc_rows,
            x_key="snapshot_date",
            y_key="daily_downloads",
            series_key="series",
            title=f"{project_name}: Daily Downloads by Minecraft Version (Top 8)",
            path=project_dir / "downloads_by_mc_version_top8.png",
            project_name=project_name,
        )

        project_mod_map: dict[tuple[str, str], int] = defaultdict(int)
        for rec in daily_mod_records:
            if str(rec.get("project_name", "")).strip().lower() != project_name:
                continue
            key = (rec["snapshot_date"], rec["mod_version"])
            project_mod_map[key] += safe_int(rec["daily_downloads"], 0)

        project_mod_rows: list[dict[str, Any]] = []
        for (snapshot_date, mod_version), daily_downloads in sorted(project_mod_map.items()):
            project_mod_rows.append({
                "snapshot_date": snapshot_date,
                "mod_version": mod_version,
                "daily_downloads": daily_downloads,
                "series": mod_version,
            })
        project_mod_totals: dict[str, int] = defaultdict(int)
        for rec in project_mod_rows:
            project_mod_totals[rec["series"]] += safe_int(rec["daily_downloads"], 0)
        project_mod_top = set(sorted(project_mod_totals, key=project_mod_totals.get, reverse=True)[:8])
        project_mod_rows = [rec for rec in project_mod_rows if rec["series"] in project_mod_top]
        add_chart(
            project_mod_rows,
            x_key="snapshot_date",
            y_key="daily_downloads",
            series_key="series",
            title=f"{project_name}: Daily Downloads by Mod Version (Top 8)",
            path=project_dir / "downloads_by_mod_version_top8.png",
            project_name=project_name,
        )

    return chart_paths


# ============================================================================
# CONSOLE OUTPUT
# ============================================================================

def print_header(title: str) -> None:
    print()
    print(title)
    print("-" * len(title))


def print_today_item_report(item_rows_today: Sequence[dict[str, Any]], snapshot_date: str) -> None:
    print_header(f"{snapshot_date} item-level report")
    if not item_rows_today:
        print("No rows found.")
        return

    for row in item_rows_today:
        daily = row["daily_downloads"]
        daily_str = "n/a" if daily is None else str(daily)
        print(
            f"{row['project_name']:<16} "
            f"{row['platform']:<11} "
            f"{row['loader_group']:<9} "
            f"{row['item_name'][:48]:<48} "
            f"total={row['total_downloads']:<8} "
            f"daily={daily_str}"
        )


def print_simple_table(title: str, rows: Sequence[dict[str, Any]], columns: Sequence[str], sort_key: Optional[str] = None, max_rows: Optional[int] = None) -> None:
    print_header(title)
    rows = list(rows)
    if sort_key:
        rows.sort(key=lambda r: r.get(sort_key, 0), reverse=True)
    if max_rows is not None:
        rows = rows[:max_rows]

    if not rows:
        print("No data.")
        return

    widths = {col: max(len(col), max(len(str(r.get(col, ""))) for r in rows)) for col in columns}
    print("  ".join(col.ljust(widths[col]) for col in columns))
    print("  ".join("-" * widths[col] for col in columns))
    for r in rows:
        print("  ".join(str(r.get(col, "")).ljust(widths[col]) for col in columns))


def project_names_for_console_tables(
    projects: Sequence[dict[str, Any]],
    item_rows_today: Sequence[dict[str, Any]],
) -> list[str]:
    names: list[str] = []

    def add_name(value: Any) -> None:
        name = str(value or "").strip()
        if name and name not in names:
            names.append(name)

    for project in projects:
        add_name(project.get("name") if isinstance(project, dict) else project)
    for row in item_rows_today:
        add_name(row.get("project_name"))

    return names


def build_daily_project_breakdown_rows(
    item_rows_today: Sequence[dict[str, Any]],
    *,
    label_column: str,
    label_for_row: Callable[[dict[str, Any]], Any],
    project_names: Sequence[str],
    value_key: str = "daily_downloads",
) -> list[dict[str, Any]]:
    rows_by_label: dict[str, dict[str, Any]] = {}

    for item_row in item_rows_today:
        value = item_row.get(value_key)
        if value is None:
            continue

        project_name = str(item_row.get("project_name") or "").strip()
        if not project_name:
            continue

        label = str(label_for_row(item_row) or "unknown").strip() or "unknown"
        out = rows_by_label.setdefault(
            label,
            {label_column: label, "_total": 0, **{name: 0 for name in project_names}},
        )
        if project_name not in out:
            out[project_name] = 0

        row_value = safe_int(value, 0)
        out[project_name] += row_value
        out["_total"] += row_value

    return list(rows_by_label.values())


def delta_suffix(delta: int) -> str:
    if delta > 0:
        return f"(+{delta})"
    return f"({delta})"


def add_breakdown_cell_deltas(
    display_rows: Sequence[dict[str, Any]],
    current_value_rows: Sequence[dict[str, Any]],
    previous_value_rows: Sequence[dict[str, Any]],
    *,
    label_column: str,
    project_names: Sequence[str],
) -> list[dict[str, Any]]:
    previous_values: dict[tuple[str, str], int] = {}
    for row in previous_value_rows:
        label = str(row.get(label_column) or "").strip()
        if not label:
            continue
        for project_name in project_names:
            previous_values[(label, project_name)] = safe_int(row.get(project_name), 0)

    current_values: dict[tuple[str, str], int] = {}
    for row in current_value_rows:
        label = str(row.get(label_column) or "").strip()
        if not label:
            continue
        for project_name in project_names:
            current_values[(label, project_name)] = safe_int(row.get(project_name), 0)

    out: list[dict[str, Any]] = []
    for row in display_rows:
        label = str(row.get(label_column) or "").strip()
        row_with_deltas = dict(row)
        for project_name in project_names:
            display_value = safe_int(row.get(project_name), 0)
            current_value = current_values.get((label, project_name), 0)
            previous_value = previous_values.get((label, project_name), 0)
            delta = current_value - previous_value
            row_with_deltas[project_name] = f"{display_value} {delta_suffix(delta)}"
        out.append(row_with_deltas)
    return out


def print_daily_project_breakdown_table(
    title: str,
    item_rows_today: Sequence[dict[str, Any]],
    *,
    label_column: str,
    label_for_row: Callable[[dict[str, Any]], Any],
    project_names: Sequence[str],
    max_rows: Optional[int] = None,
    previous_item_rows: Optional[Sequence[dict[str, Any]]] = None,
) -> None:
    rows = build_daily_project_breakdown_rows(
        item_rows_today,
        label_column=label_column,
        label_for_row=label_for_row,
        project_names=project_names,
    )
    if previous_item_rows is not None:
        current_value_rows = build_daily_project_breakdown_rows(
            item_rows_today,
            label_column=label_column,
            label_for_row=label_for_row,
            project_names=project_names,
            value_key="total_downloads",
        )
        previous_value_rows = build_daily_project_breakdown_rows(
            previous_item_rows,
            label_column=label_column,
            label_for_row=label_for_row,
            project_names=project_names,
            value_key="total_downloads",
        )
        rows = add_breakdown_cell_deltas(
            rows,
            current_value_rows,
            previous_value_rows,
            label_column=label_column,
            project_names=project_names,
        )
    print_simple_table(
        title,
        rows,
        columns=(label_column, *project_names),
        sort_key="_total",
        max_rows=max_rows,
    )


# ============================================================================
# MAIN ANALYTICS PIPELINE
# ============================================================================

def create_session():
    session = cloudscraper.create_scraper(
        browser={
            "browser": "chrome",
            "platform": "windows",
            "mobile": False,
        }
    )
    session.headers.update({
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/124.0.0.0 Safari/537.36"
        ),
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": "https://www.curseforge.com/",
    })
    return session


def run_fetch(conn: sqlite3.Connection, config: dict[str, Any]) -> list[SnapshotRow]:
    projects = config["projects"]
    enable_modrinth = bool(config.get("enable_modrinth", True))
    enable_curseforge = bool(config.get("enable_curseforge", True))
    curseforge_api_key = curseforge_api_key_from_config(config)
    curseforge_browser_fallback = config_bool(config, "curseforge_browser_fallback", True)
    curseforge_browser_headless = config_bool(config, "curseforge_browser_headless", True)
    curseforge_browser_timeout = int(config.get("curseforge_browser_timeout_seconds", 60))
    curseforge_browser_user_data_dir = str(
        config.get("curseforge_browser_user_data_dir")
        or "tracker_output/curseforge_browser_profile"
    )
    timeout = int(config.get("http_timeout_seconds", 30))
    retries = int(config.get("http_retries", 4))
    snapshot_date = snapshot_date_for_run(config)

    session = create_session()
    rows: list[SnapshotRow] = []
    project_catalog: list[dict[str, str]] = []

    try:
        project_catalog = build_project_catalog(
            session,
            projects=projects,
            curseforge_api_key=curseforge_api_key,
            timeout=timeout,
            retries=retries,
        )

        for project in projects:
            project_name = str(project["name"])

            if enable_modrinth and project.get("modrinth"):
                modrinth_id = str(project["modrinth"]["id"])
                rows.extend(fetch_modrinth_versions(
                    session,
                    project_name=project_name,
                    project_id_or_slug=modrinth_id,
                    snapshot_date=snapshot_date,
                    timeout=timeout,
                    retries=retries,
                ))

            if enable_curseforge and project.get("curseforge"):
                cf = project["curseforge"]
                curseforge_slug = str(cf["slug"])
                curseforge_rows: Optional[list[SnapshotRow]] = None
                if curseforge_api_key:
                    curseforge_rows = fetch_curseforge_files_by_api(
                        session,
                        project_name=project_name,
                        project_slug=curseforge_slug,
                        api_key=curseforge_api_key,
                        snapshot_date=snapshot_date,
                        timeout=timeout,
                        retries=retries,
                    )
                if not curseforge_rows:
                    curseforge_rows = fetch_curseforge_files_by_scrape(
                        session,
                        project_name=project_name,
                        project_slug=curseforge_slug,
                        base_url=str(cf["base_url"]),
                        snapshot_date=snapshot_date,
                        timeout=timeout,
                        retries=retries,
                        browser_fallback=curseforge_browser_fallback,
                        browser_timeout=curseforge_browser_timeout,
                        browser_user_data_dir=curseforge_browser_user_data_dir,
                        browser_headless=curseforge_browser_headless,
                    )
                rows.extend(curseforge_rows)
    finally:
        session.close()

    config["_project_catalog"] = project_catalog
    upsert_project_catalog(conn, project_catalog)
    config["_snapshot_date"] = snapshot_date
    fetch_counts: dict[tuple[str, str], int] = defaultdict(int)
    for row in rows:
        fetch_counts[(row.project_name, row.platform)] += 1
    config["_fetch_counts"] = [
        {
            "project_name": project["name"],
            "platform": platform,
            "rows_fetched": fetch_counts[(project["name"], platform)],
        }
        for project in projects
        for platform, enabled in (("modrinth", enable_modrinth), ("curseforge", enable_curseforge))
        if enabled and project.get(platform)
    ]
    upsert_snapshots(conn, rows)
    return rows


def build_analytics(conn: sqlite3.Connection, config: dict[str, Any]) -> dict[str, Any]:
    output_dir = ensure_dir(config.get("output_dir", "tracker_output"))
    today = str(config.get("_snapshot_date") or snapshot_date_for_run(config))

    item_rows_today = compute_item_report_for_date(conn, today)
    item_rows_all = load_all_daily_item_rows(conn)
    curseforge_gaps = summarize_curseforge_gaps(item_rows_all)

    daily_project = aggregate_daily_project_totals(item_rows_all)
    daily_project = add_rolling_average(
        daily_project,
        group_keys=("project_name", "platform"),
        value_key="daily_downloads",
        output_key="rolling_avg_7d",
        window_days=int(config.get("spike_window_days", 7)),
    )

    daily_loader = aggregate_daily_loader_totals(item_rows_all)
    daily_loader = add_rolling_average(
        daily_loader,
        group_keys=("project_name", "platform", "loader_group"),
        value_key="daily_downloads",
        output_key="rolling_avg_7d",
        window_days=int(config.get("spike_window_days", 7)),
    )

    daily_mc = aggregate_daily_mc_version_totals(item_rows_all)
    daily_mc = add_rolling_average(
        daily_mc,
        group_keys=("project_name", "platform", "mc_version"),
        value_key="daily_downloads",
        output_key="rolling_avg_7d",
        window_days=int(config.get("spike_window_days", 7)),
    )
    daily_mod = aggregate_daily_mod_version_totals(item_rows_all)
    daily_mod = add_rolling_average(
        daily_mod,
        group_keys=("project_name", "platform", "mod_version"),
        value_key="daily_downloads",
        output_key="rolling_avg_7d",
        window_days=int(config.get("spike_window_days", 7)),
    )

    tags = load_release_tags(conn)
    daily_project = attach_release_tags_to_records(daily_project, tags)

    spikes = detect_spikes(
        daily_project,
        value_key="daily_downloads",
        baseline_key="rolling_avg_7d",
        min_multiplier=float(config.get("spike_min_multiplier", 2.0)),
        min_absolute_increase=int(config.get("spike_min_absolute_increase", 10)),
    )
    with conn:
        conn.executemany(
            "DELETE FROM spikes WHERE platform = 'curseforge' AND project_name = ? AND snapshot_date = ?",
            [(gap["project_name"], gap["recovery_date"]) for gap in curseforge_gaps],
        )
        upsert_spikes(conn, spikes)
    persisted_spikes = load_persisted_spikes(conn)

    latest_loader_breakdown = summarize_latest_loader_breakdown(item_rows_today)
    latest_mc_breakdown = summarize_latest_mc_breakdown(item_rows_today)
    latest_platform_breakdown = summarize_latest_platform_breakdown(item_rows_today)
    latest_platform_totals = summarize_latest_platform_totals(item_rows_today)
    latest_loader_totals = summarize_latest_loader_totals(item_rows_today)
    latest_mc_totals = summarize_latest_mc_totals(item_rows_today)
    latest_mod_totals = summarize_latest_mod_totals(item_rows_today)
    latest_mod_breakdown = summarize_latest_mod_breakdown(item_rows_today)

    write_csv(output_dir / "item_rows_today.csv", item_rows_today)
    write_csv(output_dir / "item_rows_all.csv", item_rows_all)
    write_csv(output_dir / "daily_project_totals.csv", daily_project)
    write_csv(output_dir / "daily_loader_totals.csv", daily_loader)
    write_csv(output_dir / "daily_mc_version_totals.csv", daily_mc)
    write_csv(output_dir / "daily_mod_version_totals.csv", daily_mod)
    write_csv(output_dir / "spikes.csv", persisted_spikes)
    write_csv(output_dir / "latest_platform_breakdown.csv", latest_platform_breakdown)
    write_csv(output_dir / "latest_loader_breakdown.csv", latest_loader_breakdown)
    write_csv(output_dir / "latest_mc_breakdown.csv", latest_mc_breakdown)
    write_csv(output_dir / "latest_mod_breakdown.csv", latest_mod_breakdown)
    write_csv(output_dir / "latest_platform_totals.csv", latest_platform_totals)
    write_csv(output_dir / "latest_loader_totals.csv", latest_loader_totals)
    write_csv(output_dir / "latest_mc_totals.csv", latest_mc_totals)
    write_csv(output_dir / "latest_mod_totals.csv", latest_mod_totals)

    config_catalog = config.get("_project_catalog", [])
    if not isinstance(config_catalog, list):
        config_catalog = []
    project_catalog = merge_project_catalogs(
        load_existing_summary_project_catalog(output_dir),
        load_project_catalog(conn),
        config_catalog,
    )
    upsert_project_catalog(conn, project_catalog)

    summary_payload = {
        "generated_et_date": today,
        "generated_est_date": today,
        "snapshot_date": today,
        "projects": [p["name"] for p in config["projects"]],
        "project_catalog": project_catalog,
        "today_item_rows_count": len(item_rows_today),
        "fetch_counts": config.get("_fetch_counts"),
        "spike_count": len(persisted_spikes),
        "curseforge_gaps": curseforge_gaps,
        "latest_platform_totals": latest_platform_totals,
        "latest_loader_totals": latest_loader_totals,
        "latest_mc_totals": latest_mc_totals,
        "latest_mod_totals": latest_mod_totals,
        "latest_platform_breakdown": latest_platform_breakdown,
        "latest_loader_breakdown": latest_loader_breakdown,
        "latest_mc_breakdown": latest_mc_breakdown,
        "latest_mod_breakdown": latest_mod_breakdown,
        "release_tags": tags,
    }
    write_json(output_dir / "summary.json", summary_payload)

    chart_paths = build_charts(
        output_dir=output_dir,
        daily_project_records=daily_project,
        daily_loader_records=daily_loader,
        daily_mc_records=daily_mc,
        daily_mod_records=daily_mod,
        configured_project_names=[str(p.get("name", "")) for p in config.get("projects", [])],
        release_tags=tags,
        dpi=int(config.get("chart_dpi", 140)),
        curseforge_gaps=curseforge_gaps,
    )
    copy_static_dashboard_assets(output_dir)

    return {
        "today": today,
        "item_rows_today": item_rows_today,
        "item_rows_all": item_rows_all,
        "daily_project": daily_project,
        "daily_loader": daily_loader,
        "daily_mc": daily_mc,
        "daily_mod": daily_mod,
        "spikes": persisted_spikes,
        "latest_platform_totals": latest_platform_totals,
        "latest_loader_totals": latest_loader_totals,
        "latest_mc_totals": latest_mc_totals,
        "latest_mod_totals": latest_mod_totals,
        "latest_platform_breakdown": latest_platform_breakdown,
        "latest_loader_breakdown": latest_loader_breakdown,
        "latest_mc_breakdown": latest_mc_breakdown,
        "latest_mod_breakdown": latest_mod_breakdown,
        "project_catalog": project_catalog,
        "release_tags": tags,
        "output_dir": str(output_dir),
        "chart_paths": [str(p) for p in chart_paths],
    }


def main() -> int:
    args = parse_args()
    config = load_config()
    if args.snapshot_day_offset_days is not None:
        config["snapshot_day_offset_days"] = int(args.snapshot_day_offset_days)
    db_path = str(config.get("db_path", "mod_downloads.sqlite3"))
    conn = sqlite3.connect(db_path)

    try:
        create_db(conn)
        sync_release_tags(conn, config.get("release_tags", []))
        previous_item_rows = (
            load_latest_item_total_rows(conn)
            if args.platform_updates_only
            else None
        )
        run_fetch(conn, config)
        analytics = build_analytics(conn, config)

        if config.get("verbose_console", True) or args.platform_updates_only:
            project_columns = project_names_for_console_tables(
                config.get("projects", []),
                analytics["item_rows_today"],
            )

            print_daily_project_breakdown_table(
                "Today daily platform breakdown",
                analytics["item_rows_today"],
                label_column="platform",
                label_for_row=lambda row: row.get("platform"),
                project_names=project_columns,
                previous_item_rows=previous_item_rows,
            )

            if not args.platform_updates_only:
                print_daily_project_breakdown_table(
                    "Today daily loader breakdown",
                    analytics["item_rows_today"],
                    label_column="loader_group",
                    label_for_row=lambda row: row.get("loader_group"),
                    project_names=project_columns,
                )

                print_daily_project_breakdown_table(
                    "Today daily Minecraft version breakdown",
                    analytics["item_rows_today"],
                    label_column="mc_version",
                    label_for_row=row_primary_mc_version,
                    project_names=project_columns,
                    max_rows=15,
                )
                print_daily_project_breakdown_table(
                    "Today daily mod version breakdown",
                    analytics["item_rows_today"],
                    label_column="mod_version",
                    label_for_row=lambda row: row.get("mod_version", "unknown") or "unknown",
                    project_names=project_columns,
                    max_rows=15,
                )

        return 0

    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    finally:
        conn.close()


if __name__ == "__main__":
    raise SystemExit(main())
