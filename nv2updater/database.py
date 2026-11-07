from __future__ import annotations

import json
import sqlite3
from datetime import datetime
from pathlib import Path

from .game import Level
from .rules import excluded_user_level


def connect(path: Path) -> sqlite3.Connection:
    db = sqlite3.connect(path)
    db.execute('PRAGMA journal_mode=DELETE')
    db.execute('''CREATE TABLE IF NOT EXISTS levels (
        level_id INTEGER PRIMARY KEY, published TEXT NOT NULL, author TEXT NOT NULL,
        title TEXT NOT NULL, entries TEXT NOT NULL, checked_at TEXT NOT NULL)''')
    db.execute('CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL)')
    # Only an ID is retained for excluded levels; their boards and metadata
    # are removed and cannot be restored by a later refresh or retry.
    db.execute('CREATE TABLE IF NOT EXISTS excluded_levels (level_id INTEGER PRIMARY KEY CHECK(level_id>=1000))')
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


def excluded_ids(db):
    return {row[0] for row in db.execute('SELECT level_id FROM excluded_levels')}


def exclude_levels(db, level_ids):
    ids = [(i,) for i in set(level_ids) if i >= 1000]
    db.executemany('INSERT OR IGNORE INTO excluded_levels VALUES (?)', ids)
    db.executemany('DELETE FROM levels WHERE level_id=?', ids)
    db.executemany('DELETE FROM failures WHERE level_id=?', ids)


def purge_excluded_levels(*databases):
    """Migrate saved snapshots and share ID-only exclusions between candidates."""
    databases = [db for db in databases if db is not None]
    banned = set().union(*(excluded_ids(db) for db in databases))
    for db in databases:
        for level_id, raw in db.execute('SELECT level_id, entries FROM levels WHERE level_id>=1000'):
            if excluded_user_level(level_id, json.loads(raw)):
                banned.add(level_id)
    changed = []
    for db in databases:
        before = db.total_changes
        exclude_levels(db, banned)
        changed.append(db.total_changes != before)
    return changed


def replace_levels(db, levels: list[Level], boards: dict[int, list], now: datetime):
    # The entire successful batch replaces its earlier rows. Counts are recomputed
    # from these rows; an updated level can never be added to the totals twice.
    with db:
        banned = excluded_ids(db) | {level.id for level in levels if excluded_user_level(level.id, boards[level.id])}
        exclude_levels(db, banned)
        db.executemany('INSERT OR REPLACE INTO levels VALUES (?, ?, ?, ?, ?, ?)', [
            (level.id, level.published, level.author, level.title,
             json.dumps(boards[level.id], ensure_ascii=False, separators=(',', ':')),
             now.isoformat(timespec='seconds')) for level in levels if level.id not in banned])
        db.executemany('DELETE FROM failures WHERE level_id=?', ((level.id,) for level in levels))


def record_failure(db, level_id, error, now):
    if db.execute('SELECT 1 FROM excluded_levels WHERE level_id=?', (level_id,)).fetchone():
        return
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
    banned = excluded_ids(db)
    rows = {level.id: level for level in levels if level.id not in banned}
    cursor = db.executemany('INSERT OR IGNORE INTO levels VALUES (?, ?, ?, ?, ?, ?)',
        [(level.id, level.published, level.author, level.title, '[]', '') for level in rows.values()])
    return cursor.rowcount
