from __future__ import annotations

import json
import sqlite3
from datetime import datetime
from pathlib import Path

from .game import Level


def connect(path: Path) -> sqlite3.Connection:
    db = sqlite3.connect(path)
    db.execute('PRAGMA journal_mode=DELETE')
    db.execute('''CREATE TABLE IF NOT EXISTS levels (
        level_id INTEGER PRIMARY KEY, published TEXT NOT NULL, author TEXT NOT NULL,
        title TEXT NOT NULL, entries TEXT NOT NULL, checked_at TEXT NOT NULL)''')
    db.execute('CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL)')
    db.execute("CREATE INDEX IF NOT EXISTS pending_levels ON levels(level_id) WHERE checked_at='' ")
    db.commit()
    return db


def get_meta(db, key, default=None):
    row = db.execute('SELECT value FROM metadata WHERE key=?', (key,)).fetchone()
    return json.loads(row[0]) if row else default


def set_meta(db, key, value):
    db.execute('INSERT OR REPLACE INTO metadata VALUES (?, ?)', (key, json.dumps(value)))


def replace_levels(db, levels: list[Level], boards: dict[int, list], now: datetime):
    # The entire successful batch replaces its earlier rows. Counts are recomputed
    # from these rows; an updated level can never be added to the totals twice.
    with db:
        db.executemany('INSERT OR REPLACE INTO levels VALUES (?, ?, ?, ?, ?, ?)', [
            (level.id, level.published, level.author, level.title,
             json.dumps(boards[level.id], ensure_ascii=False, separators=(',', ':')),
             now.isoformat(timespec='seconds')) for level in levels])


def register_levels(db, levels: list[Level]) -> int:
    """Record confirmed published IDs without fetching or clearing their boards."""
    rows = {level.id: level for level in levels}
    cursor = db.executemany('INSERT OR IGNORE INTO levels VALUES (?, ?, ?, ?, ?, ?)',
        [(level.id, level.published, level.author, level.title, '[]', '') for level in rows.values()])
    return cursor.rowcount


def full_windows(now: datetime) -> list[list]:
    windows = []
    start = datetime(2013, 1, 1)
    end = now.replace(microsecond=0)
    from datetime import timedelta
    end += timedelta(days=1)
    while start < end:
        next_month = (start.replace(day=28) + timedelta(days=4)).replace(day=1)
        stop = min(next_month, end)
        windows.append([start.isoformat(sep=' '), stop.isoformat(sep=' '), 0])
        start = stop
    return windows
