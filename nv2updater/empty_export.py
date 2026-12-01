from __future__ import annotations

import csv
import re
from pathlib import Path

from .game import Game, GameError, GamePause


def level_data_exists(text: str) -> bool:
    """Validate the import-data response used by Scrape3, not title search."""
    value = text.strip()
    if value == '%#00#':
        return False
    parts = value.split('#')
    if len(parts) != 3 or not parts[0].startswith('%') or parts[2] != '':
        raise GameError('Invalid level-data response; publication could not be verified.')
    # A real map includes the full 31x23 tile grid, followed by object data.
    if len(parts[1]) < 31 * 23 * 2 or len(parts[1]) % 2 or not re.fullmatch('[0-9a-fA-F]+', parts[1]):
        raise GameError('Incomplete level data; publication could not be verified.')
    return True


class PublishedLevelVerifier(Game):
    def exists(self, level_id):
        for attempt in range(4):
            response = self._get('https://tools.droni.es/scripts/getdata.php', params={'l':str(level_id)})
            if response.status_code != 200:
                raise GameError(f'Level-data lookup failed: HTTP {response.status_code}.')
            try:
                return level_data_exists(response.text)
            except GameError:
                if attempt == 3:
                    raise
                self._backoff(response, attempt)

    def iter_empty_published(self, ids):
        def verify(level_id):
            # Do not include a level completed since the saved snapshot. Only
            # real maps need this additional leaderboard request.
            try:
                return self.exists(level_id) and not self.board(level_id)
            except GamePause:
                raise
            except GameError as error:
                return error
        yield from self._parallel(ids, verify, limit=self.workers)


def empty_level_candidates(db):
    if db.execute("SELECT 1 FROM levels WHERE level_id>=1000 AND checked_at='' LIMIT 1").fetchone():
        raise RuntimeError('The saved baseline contains unfinished user levels; wait for the full update to finish.')
    tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    filters = [
        f'NOT EXISTS (SELECT 1 FROM {table} WHERE level_id = levels.level_id)'
        for table in ('excluded_levels', 'failures') if table in tables
    ]
    query = "SELECT level_id FROM levels WHERE level_id>=1000 AND checked_at<>'' AND entries='[]'"
    if filters:
        query += ' AND ' + ' AND '.join(filters)
    return [row[0] for row in db.execute(query + ' ORDER BY level_id')]


def verify_empty_candidates(candidates, verifier):
    candidate_ids = set(candidates)
    print(f'Checking publication for {len(candidates):,} saved empty-board candidates.', flush=True)
    matches, checked = [], set()
    unverified = 0
    for level_id, result in verifier.iter_empty_published(candidates):
        if level_id not in candidate_ids or level_id in checked:
            raise RuntimeError('Unexpected or duplicate publication-check result.')
        checked.add(level_id)
        if isinstance(result, GameError):
            unverified += 1
            if unverified <= 5:
                print(f'Could not verify level {level_id}: {result}', flush=True)
        elif result is True:
            matches.append(level_id)
        if len(checked) % 1000 == 0 or len(checked) == len(candidates):
            print(f'Publication checks: {len(checked)}/{len(candidates)}; confirmed empty published levels: '
                  f'{len(matches)}; unverified: {unverified}.', flush=True)
    if len(checked) != len(candidates):
        raise RuntimeError('Publication checks did not finish; refusing to export a partial list.')
    if candidates and unverified == len(candidates):
        raise RuntimeError('Every candidate failed live verification. Retry when the endpoints recover.')
    return matches, unverified


def write_empty_csv(matches, output: Path):
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open('w', encoding='utf-8-sig', newline='') as stream:
        writer = csv.writer(stream, lineterminator='\n')
        writer.writerow(['Level'])
        writer.writerows((i,) for i in sorted(matches))


def export_empty_csv(db, output: Path, verifier) -> int:
    matches, unverified = verify_empty_candidates(empty_level_candidates(db), verifier)
    if unverified:
        print(f'::warning::{unverified:,} candidate levels could not be verified after retries and were omitted.')
    write_empty_csv(matches, output)
    return len(matches)
