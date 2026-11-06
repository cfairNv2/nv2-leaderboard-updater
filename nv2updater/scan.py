from __future__ import annotations

import json
import math
import time
from datetime import datetime, timezone

from .database import get_meta, replace_levels, set_meta
from .game import Level


FIRST_UL = 1000
MAX_ID = 999999
STRATEGY = 'consecutive-ids-v1'


def utc_now():
    return datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)


def highest_board_id(db):
    row = db.execute("SELECT MAX(level_id) FROM levels WHERE level_id>=1000 AND checked_at<>'' AND entries<>'[]'").fetchone()
    return row[0]


def working_upper_bound(*databases):
    highest = max((db.execute('SELECT COALESCE(MAX(level_id), 0) FROM levels WHERE level_id>=1000').fetchone()[0]
                   for db in databases if db is not None), default=0)
    if not FIRST_UL <= highest <= MAX_ID:
        raise RuntimeError('No valid saved user-level upper bound is available.')
    return highest


class Progress:
    def __init__(self, label, total, completed=0):
        self.label, self.total, self.completed = label, total, completed
        self.started = time.monotonic()
        self.fetched = self.lines = 0
        self.next_line = completed + 1000

    def advance(self, level_id):
        self.completed += 1
        self.fetched += 1
        if self.completed < self.next_line and self.completed != self.total:
            return
        self.lines += 1
        rate = self.fetched / max(time.monotonic() - self.started, 0.001)
        message = (f'{self.label}: {self.completed}/{self.total} IDs checked; '
                   f'latest completed ID {level_id:06d}; {rate:.1f} IDs/second.')
        if self.lines % 10 == 0 or self.completed == self.total:
            seconds = math.ceil((self.total - self.completed) / rate)
            hours, remainder = divmod(seconds, 3600)
            minutes, seconds = divmod(remainder, 60)
            message += f' Estimated time remaining: {hours}h {minutes}m {seconds}s.'
        print(message, flush=True)
        self.next_line = self.completed + 1000


def refresh_daily(db, game, now):
    highest = highest_board_id(db)
    if highest is None:
        raise RuntimeError('No saved user-level board is available to anchor the daily range.')
    start, end = max(FIRST_UL, highest - 999), min(MAX_ID, highest + 100)
    ids = [*range(1, 601), *range(start, end + 1)]
    print(f'Daily range: {start:06d}-{end:06d}, anchored at highest board ID {highest:06d}; '
          'also refreshing all 600 Metanet boards.')
    values = {}
    progress = Progress('Daily progress', len(ids))
    for level_id, entries in game.iter_boards(ids):
        values[level_id] = entries
        progress.advance(level_id)
    if set(values) != set(ids):
        raise RuntimeError('Daily download did not return every requested ID.')
    if any(not values[level_id] for level_id in range(1, 601)):
        raise RuntimeError('A campaign board is unexpectedly empty; previous data was preserved.')
    # Fetch the whole daily batch before replacing any previous scores.
    levels = [Level(i, '', 'Metanet' if i <= 600 else '', '') for i in ids]
    replace_levels(db, levels, values, now)
    print(f'Daily refresh saved: 600 Metanet boards and {end - start + 1} consecutive user-level IDs; '
          f'highest ID with a board is now {highest_board_id(db):06d}.')


def prepare_full(db, upper, *, reuse_existing=False):
    if get_meta(db, 'scan_strategy') == STRATEGY:
        return
    if not FIRST_UL <= upper <= MAX_ID:
        raise RuntimeError('Full scan upper bound is outside the six-digit ID range.')
    if not reuse_existing and db.execute('SELECT 1 FROM levels WHERE level_id>=1000 LIMIT 1').fetchone():
        raise RuntimeError('A normal full scan must start with a fresh database.')
    # For the one-time migration, INSERT OR IGNORE preserves checked boards from
    # this in-progress scan. New monthly scans always use a new empty database.
    for start in range(FIRST_UL, upper + 1, 10000):
        db.executemany('INSERT OR IGNORE INTO levels VALUES (?, ?, ?, ?, ?, ?)',
            ((i, '', '', '', '[]', '') for i in range(start, min(upper + 1, start + 10000))))
    set_meta(db, 'scan_strategy', STRATEGY)
    set_meta(db, 'upper_bound', upper)
    set_meta(db, 'phase', 'boards')
    db.commit()
    checked = db.execute("SELECT COUNT(*) FROM levels WHERE level_id BETWEEN 1000 AND ? AND checked_at<>''", (upper,)).fetchone()[0]
    print(f'Consecutive scan ready: 001000-{upper:06d}; {checked} previously checked IDs retained; '
          f'{upper - FIRST_UL + 1 - checked} IDs pending.')


def validate_full(db):
    upper = get_meta(db, 'upper_bound')
    if get_meta(db, 'scan_strategy') != STRATEGY or not isinstance(upper, int):
        raise RuntimeError('Full scan has no consecutive-ID range.')
    count, checked = db.execute("SELECT COUNT(*), SUM(checked_at<>'') FROM levels WHERE level_id BETWEEN 1000 AND ?", (upper,)).fetchone()
    if count != upper - FIRST_UL + 1 or checked != count:
        raise RuntimeError('Full scan has missing or unfinished IDs; active data was preserved.')


def extend_full(db, upper):
    """Extend an unfinished scan without clearing any completed boards."""
    current = get_meta(db, 'upper_bound')
    if get_meta(db, 'scan_strategy') != STRATEGY or not isinstance(current, int):
        raise RuntimeError('Only a prepared consecutive scan can be extended.')
    if not FIRST_UL <= upper <= MAX_ID:
        raise RuntimeError('Full scan upper bound is outside the six-digit ID range.')
    if upper <= current:
        return
    db.executemany('INSERT OR IGNORE INTO levels VALUES (?, ?, ?, ?, ?, ?)',
        ((i, '', '', '', '[]', '') for i in range(current + 1, upper + 1)))
    set_meta(db, 'upper_bound', upper)
    set_meta(db, 'phase', 'boards')
    db.commit()
    print(f'This scan upper bound extended from {current:06d} to {upper:06d}; saved boards preserved.')


def advance_full(db, game, deadline, checkpoint, checkpoint_seconds=300):
    if get_meta(db, 'scan_strategy') != STRATEGY:
        raise RuntimeError('Full scan must be prepared for consecutive IDs first.')
    upper = get_meta(db, 'upper_bound')
    total = upper - FIRST_UL + 1
    pending = db.execute("SELECT COUNT(*) FROM levels WHERE level_id BETWEEN 1000 AND ? AND checked_at=''", (upper,)).fetchone()[0]
    print(f'Full scan: 001000-{upper:06d}; {total - pending} checked IDs saved, {pending} pending.')
    progress = Progress('Full progress', total, total - pending)
    last_checkpoint = time.monotonic()
    while time.monotonic() < deadline:
        ids = [row[0] for row in db.execute("SELECT level_id FROM levels WHERE level_id BETWEEN 1000 AND ? AND checked_at='' ORDER BY level_id LIMIT 1000", (upper,))]
        if not ids:
            validate_full(db)
            set_meta(db, 'phase', 'complete')
            db.commit()
            return True
        batch_count = 0
        for level_id, entries in game.iter_boards(ids, stop_at=deadline):
            if level_id not in ids:
                raise RuntimeError('Downloader returned an unexpected level ID.')
            db.execute('UPDATE levels SET entries=?, checked_at=? WHERE level_id=?',
                (json.dumps(entries, ensure_ascii=False, separators=(',', ':')),
                 utc_now().isoformat(timespec='seconds'), level_id))
            batch_count += 1
            progress.advance(level_id)
            if progress.fetched % 100 == 0:
                db.commit()
            if time.monotonic() - last_checkpoint >= checkpoint_seconds:
                db.commit()
                checkpoint()
                last_checkpoint = time.monotonic()
        db.commit()
        if not batch_count:
            return False
    return False
