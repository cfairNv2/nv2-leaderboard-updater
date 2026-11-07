from __future__ import annotations

import json
import math
import time
from datetime import datetime, timezone

from .database import exclude_levels, excluded_ids, get_meta, record_failure, replace_levels, set_meta
from .game import GameError, Level
from .rules import excluded_user_level


FIRST_UL = 1000
MAX_ID = 999999
STRATEGY = 'consecutive-ids-v1'


def utc_now():
    return datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)


def highest_board_id(db):
    # An excluded ID still proves that a published board exists there. Keep
    # discovery moving forward without retaining that board's contents.
    row = db.execute("""SELECT MAX(level_id) FROM (
        SELECT level_id FROM levels WHERE level_id>=1000 AND checked_at<>'' AND entries<>'[]'
        UNION ALL SELECT level_id FROM excluded_levels)""").fetchone()
    return row[0]


def working_upper_bound(*databases):
    highest = max((db.execute('''SELECT COALESCE(MAX(level_id), 0) FROM (
        SELECT level_id FROM levels WHERE level_id>=1000
        UNION ALL SELECT level_id FROM excluded_levels)''').fetchone()[0]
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
    banned = excluded_ids(db)
    retries = {row[0] for row in db.execute('SELECT level_id FROM failures')}
    ids += sorted(retries - set(ids))
    ids = [i for i in ids if i not in banned]
    print(f'Daily range: {start:06d}-{end:06d}, anchored at highest board ID {highest:06d}; '
          f'also refreshing all 600 Metanet boards; {len(banned & set(range(start, end + 1)))} excluded IDs skipped.')
    values = {}
    progress = Progress('Daily progress', len(ids))
    consecutive_failures = 0
    for level_id, entries in game.iter_boards(ids, allow_errors=True):
        if level_id <= 600 and not isinstance(entries, GameError) and not entries:
            entries = GameError('Campaign board was unexpectedly empty.')
        values[level_id] = entries
        progress.advance(level_id)
        consecutive_failures = consecutive_failures + 1 if isinstance(entries, GameError) else 0
        if consecutive_failures >= 20:
            raise GameError('20 consecutive requests failed; preserving data until the game server recovers.')
    if set(values) != set(ids):
        raise RuntimeError('Daily download did not return every requested ID.')
    failed = {i: result for i, result in values.items() if isinstance(result, GameError)}
    for level_id in failed:
        if level_id <= 600:
            previous = db.execute('SELECT entries FROM levels WHERE level_id=?', (level_id,)).fetchone()
            if not previous or not json.loads(previous[0]):
                raise RuntimeError('An initial campaign board is unavailable and has no saved replacement.')
    # Successful results replace old boards; failed requests retain their cached
    # boards and are retried daily regardless of the normal recent-ID window.
    levels = [Level(i, '', 'Metanet' if i <= 600 else '', '') for i in ids if i not in failed]
    replace_levels(db, levels, values, now)
    for level_id, error in failed.items():
        record_failure(db, level_id, error, now)
    db.commit()
    print(f'Daily refresh saved: 600 Metanet boards and {end - start + 1} consecutive user-level IDs; '
          f'{len(retries)} previously failed IDs retried; {len(failed)} IDs deferred; '
          f'highest ID with a board is now {highest_board_id(db):06d}.')


def prepare_full(db, upper, *, reuse_existing=False, previous=None):
    if get_meta(db, 'scan_strategy') == STRATEGY:
        return
    if not FIRST_UL <= upper <= MAX_ID:
        raise RuntimeError('Full scan upper bound is outside the six-digit ID range.')
    if not reuse_existing and db.execute('SELECT 1 FROM levels WHERE level_id>=1000 LIMIT 1').fetchone():
        raise RuntimeError('A normal full scan must start with a fresh database.')
    if previous is not None:
        exclude_levels(db, excluded_ids(previous))
        cursor = previous.execute('SELECT * FROM levels WHERE level_id BETWEEN 1000 AND ?', (upper,))
        while rows := cursor.fetchmany(10000):
            db.executemany('INSERT INTO levels VALUES (?, ?, ?, ?, ?, ?)',
                           (tuple(row[:5]) + ('',) for row in rows))
        # Retain campaign boards as fallbacks for the daily pull at completion.
        db.executemany('INSERT OR IGNORE INTO levels VALUES (?, ?, ?, ?, ?, ?)',
                       previous.execute('SELECT * FROM levels WHERE level_id BETWEEN 1 AND 600'))
    # For the one-time migration, INSERT OR IGNORE preserves checked boards from
    # this in-progress scan. New monthly scans always use a new empty database.
    banned = excluded_ids(db)
    for start in range(FIRST_UL, upper + 1, 10000):
        db.executemany('INSERT OR IGNORE INTO levels VALUES (?, ?, ?, ?, ?, ?)',
            ((i, '', '', '', '[]', '') for i in range(start, min(upper + 1, start + 10000)) if i not in banned))
    set_meta(db, 'scan_strategy', STRATEGY)
    set_meta(db, 'upper_bound', upper)
    set_meta(db, 'phase', 'boards')
    db.commit()
    checked = db.execute("SELECT COUNT(*) FROM levels WHERE level_id BETWEEN 1000 AND ? AND checked_at<>''", (upper,)).fetchone()[0]
    checked += sum(FIRST_UL <= i <= upper for i in banned)
    print(f'Consecutive scan ready: 001000-{upper:06d}; {checked} previously checked IDs retained; '
          f'{upper - FIRST_UL + 1 - checked} IDs pending.')


def validate_full(db):
    upper = get_meta(db, 'upper_bound')
    if get_meta(db, 'scan_strategy') != STRATEGY or not isinstance(upper, int):
        raise RuntimeError('Full scan has no consecutive-ID range.')
    count, checked = db.execute('''SELECT COUNT(*), SUM(checked) FROM (
        SELECT level_id, checked_at<>'' AS checked FROM levels WHERE level_id BETWEEN 1000 AND ?
        UNION ALL SELECT level_id, 1 FROM excluded_levels WHERE level_id BETWEEN 1000 AND ?)''', (upper, upper)).fetchone()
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
    banned = excluded_ids(db)
    db.executemany('INSERT OR IGNORE INTO levels VALUES (?, ?, ?, ?, ?, ?)',
        ((i, '', '', '', '[]', '') for i in range(current + 1, upper + 1) if i not in banned))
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
    consecutive_failures = 0
    while time.monotonic() < deadline:
        ids = [row[0] for row in db.execute("SELECT level_id FROM levels WHERE level_id BETWEEN 1000 AND ? AND checked_at='' ORDER BY level_id LIMIT 1000", (upper,))]
        if not ids:
            validate_full(db)
            set_meta(db, 'phase', 'complete')
            db.commit()
            failed = db.execute('SELECT COUNT(*) FROM failures').fetchone()[0]
            print(f'Full scan finished; {failed} failed IDs recorded for the next daily update.')
            return True
        batch_count = 0
        for level_id, entries in game.iter_boards(ids, stop_at=deadline, allow_errors=True):
            if level_id not in ids:
                raise RuntimeError('Downloader returned an unexpected level ID.')
            if isinstance(entries, GameError):
                record_failure(db, level_id, entries, utc_now())
                consecutive_failures += 1
            else:
                if excluded_user_level(level_id, entries):
                    exclude_levels(db, [level_id])
                else:
                    db.execute('UPDATE levels SET entries=?, checked_at=? WHERE level_id=?',
                        (json.dumps(entries, ensure_ascii=False, separators=(',', ':')),
                         utc_now().isoformat(timespec='seconds'), level_id))
                db.execute('DELETE FROM failures WHERE level_id=?', (level_id,))
                consecutive_failures = 0
            batch_count += 1
            progress.advance(level_id)
            if consecutive_failures >= 20:
                raise GameError('20 consecutive requests failed; scan saved until the game server recovers.')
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
