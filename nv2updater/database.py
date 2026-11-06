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
    db.execute('''CREATE TABLE IF NOT EXISTS failures (
        level_id INTEGER PRIMARY KEY, last_error TEXT NOT NULL,
        last_attempt_at TEXT NOT NULL, attempts INTEGER NOT NULL)''')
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
        db.executemany('DELETE FROM failures WHERE level_id=?', ((level.id,) for level in levels))


def record_failure(db, level_id, error, now):
    stamp = now.isoformat(timespec='seconds')
    db.execute('INSERT OR IGNORE INTO levels VALUES (?, ?, ?, ?, ?, ?)', (level_id, '', '', '', '[]', ''))
    # Mark this attempt finished for the full scan, preserving any older board.
    # The separate failure record ensures it is retried on the next daily pull.
    db.execute('UPDATE levels SET checked_at=? WHERE level_id=?', (stamp, level_id))
    db.execute('''INSERT INTO failures VALUES (?, ?, ?, 1)
        ON CONFLICT(level_id) DO UPDATE SET last_error=excluded.last_error,
        last_attempt_at=excluded.last_attempt_at, attempts=failures.attempts+1''',
        (level_id, str(error)[:300], stamp))
    print(f'Skipping level {level_id:06d} after retries; recorded privately for the next update.', flush=True)


def register_levels(db, levels: list[Level]) -> int:
    """Record confirmed published IDs without fetching or clearing their boards."""
    rows = {level.id: level for level in levels}
    cursor = db.executemany('INSERT OR IGNORE INTO levels VALUES (?, ?, ?, ?, ?, ?)',
        [(level.id, level.published, level.author, level.title, '[]', '') for level in rows.values()])
    return cursor.rowcount
