from __future__ import annotations

import argparse
import json
import os
import shutil
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from .database import connect, full_windows, get_meta, register_levels, replace_levels, set_meta
from .export import export_site
from .game import Game, Level, OffsetLimit, split_window
from .publish import Publisher
from .storage import Storage


def utc_now():
    return datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)


def local_date(now):
    return now.replace(tzinfo=timezone.utc).astimezone(ZoneInfo('America/Chicago')).date().isoformat()


def refresh_daily(db, game, now, since=None):
    recent = game.recent(now)
    if len(recent) != 1000:
        raise RuntimeError('Newest-level discovery did not return 1000 published levels.')
    targets = {level.id: level for level in recent}
    if since:
        # New levels published during a missed run or long full scan must not be
        # omitted merely because more than 1000 were published in the interval.
        start = datetime.fromisoformat(since) - timedelta(days=2)
        for level in game.window(start, now + timedelta(days=1)).values():
            if not db.execute('SELECT 1 FROM levels WHERE level_id=?', (level.id,)).fetchone():
                targets[level.id] = level
    campaign = [Level(i, '', 'Metanet', '') for i in range(1, 601)]
    levels = campaign + list(targets.values())
    values = game.boards([level.id for level in levels])
    if any(not values[level.id] for level in campaign):
        raise RuntimeError('A campaign board is unexpectedly empty; previous data was preserved.')
    replace_levels(db, levels, values, now)
    print(f'Daily refresh: 600 Metanet levels and {len(targets)} published user levels.')


def advance_full(db, game, deadline, checkpoint, checkpoint_seconds=300):
    windows = get_meta(db, 'windows')
    if not isinstance(windows, list):
        raise RuntimeError('Full scan has no saved catalog cursor.')
    last_checkpoint = time.monotonic()
    count = db.execute('SELECT COUNT(*) FROM levels WHERE level_id>=1000').fetchone()[0]
    next_progress = ((count // 1000) + 1) * 1000

    def save_if_due(force=False):
        nonlocal last_checkpoint
        if force or time.monotonic() - last_checkpoint >= checkpoint_seconds:
            db.commit()
            checkpoint()
            last_checkpoint = time.monotonic()

    # Discover IDs separately so ten-row catalog pages cannot starve the board
    # workers. Old checkpoints already contain checked rows; keep those intact.
    while windows and time.monotonic() < deadline:
        start, end, offset = windows[0]
        a, b = datetime.fromisoformat(start), datetime.fromisoformat(end)
        width = 1 if offset == 0 else game.catalog_workers
        offsets = [offset + i * game.PAGE_SIZE for i in range(width)]
        results = game.pages(a, b, offsets)
        # Network completions can be out of order; advance only a contiguous
        # prefix. A speculative error beyond the actual last page is irrelevant.
        for position in offsets:
            result = results[position]
            if isinstance(result, OffsetLimit):
                left_start, left_end, right_start, right_end = split_window(a, b)
                windows[:1] = [[left_start.isoformat(sep=' '), left_end.isoformat(sep=' '), 0],
                               [right_start.isoformat(sep=' '), right_end.isoformat(sep=' '), 0]]
                break
            page, more = result
            count += register_levels(db, page)
            if more:
                windows[0][2] = position + game.PAGE_SIZE
            else:
                windows.pop(0)
                break
        set_meta(db, 'windows', windows)
        db.commit()
        if count >= next_progress:
            print(f'Catalog progress: {count} published levels registered; {len(windows)} date windows remaining.')
            next_progress = ((count // 1000) + 1) * 1000
        save_if_due()
    if windows:
        return False
    if get_meta(db, 'phase') not in ('boards', 'complete'):
        set_meta(db, 'phase', 'boards')
        save_if_due(force=True)
    pending_sql = "SELECT level_id FROM levels WHERE level_id>=1000 AND checked_at='' ORDER BY level_id LIMIT 1000"
    pending = db.execute("SELECT COUNT(*) FROM levels WHERE level_id>=1000 AND checked_at='' ").fetchone()[0]
    completed = count - pending
    print(f'Catalog complete: {count} published levels; {completed} boards already saved, {pending} pending.')
    started, fetched = time.monotonic(), 0
    next_progress = ((completed // 1000) + 1) * 1000
    while time.monotonic() < deadline:
        ids = [row[0] for row in db.execute(pending_sql)]
        if not ids:
            set_meta(db, 'phase', 'complete')
            db.commit()
            return True
        batch_count = 0
        for level_id, entries in game.iter_boards(ids, stop_at=deadline):
            db.execute('UPDATE levels SET entries=?, checked_at=? WHERE level_id=?',
                (json.dumps(entries, ensure_ascii=False, separators=(',', ':')),
                 utc_now().isoformat(timespec='seconds'), level_id))
            completed += 1
            fetched += 1
            batch_count += 1
            if fetched % 100 == 0:
                db.commit()
            if completed >= next_progress:
                rate = fetched / max(time.monotonic() - started, 0.001)
                print(f'Board progress: {completed}/{count} saved; {rate:.1f} levels/second this run.')
                next_progress = ((completed // 1000) + 1) * 1000
            save_if_due()
        db.commit()
        if not batch_count:
            return False
    return False


def benchmark_network(game, now, sample_size=240):
    """Measure real cloud throughput without changing private or public data."""
    levels = game.recent(now, count=sample_size)
    if len(levels) != sample_size:
        raise RuntimeError('Benchmark discovery did not return enough published levels.')
    ids = [level.id for level in levels]
    baseline = Game(requests_per_second=8, workers=8, catalog_workers=8)
    try:
        start = time.monotonic()
        for offset in range(0, len(ids), 10):
            baseline.boards(ids[offset:offset + 10])
        baseline_seconds = time.monotonic() - start
    finally:
        baseline.close()
    before = dict(game.stats)
    start = time.monotonic()
    game.boards(ids)
    parallel_seconds = time.monotonic() - start
    print('BENCHMARK_RESULT ' + json.dumps({
        'sampleLevels': len(ids), 'baselineSeconds': round(baseline_seconds, 2),
        'parallelSeconds': round(parallel_seconds, 2),
        'speedup': round(baseline_seconds / parallel_seconds, 2),
        'parallelLevelsPerSecond': round(len(ids) / parallel_seconds, 2),
        'workers': game.workers, 'requestCap': round(1 / game.interval),
        'parallelRetries': game.stats['retries'] - before['retries'],
        'parallelRateLimits': game.stats['rateLimits'] - before['rateLimits']}))


def required(name):
    value = os.environ.get(name, '').strip()
    if not value:
        raise RuntimeError(f'Missing Actions configuration: {name}.')
    return value


def run(mode, max_minutes):
    if os.environ.get('GITHUB_ACTIONS') != 'true':
        raise RuntimeError('Run this updater in its private GitHub Actions repository. Live data is not stored on your computer.')
    import boto3
    from botocore.config import Config
    import requests
    from urllib.parse import urlparse
    private_repo = required('GITHUB_REPOSITORY')
    if private_repo != 'cfairNv2/nv2-leaderboard-updater':
        raise RuntimeError('Unexpected updater repository.')
    response = requests.get('https://api.github.com/repos/' + private_repo,
        headers={'Authorization': 'Bearer ' + required('UPDATER_REPO_TOKEN'), 'Accept': 'application/vnd.github+json'}, timeout=30)
    if not response.ok or response.json().get('private') is not True:
        raise RuntimeError('Refusing to run outside a verified private repository.')
    endpoint = required('R2_ENDPOINT')
    parsed_endpoint = urlparse(endpoint)
    if parsed_endpoint.scheme != 'https' or not (parsed_endpoint.hostname or '').endswith('.r2.cloudflarestorage.com'):
        raise RuntimeError('R2_ENDPOINT must be the HTTPS Cloudflare R2 S3 endpoint.')
    s3 = boto3.client('s3', endpoint_url=endpoint, region_name='auto',
        config=Config(request_checksum_calculation='when_required', response_checksum_validation='when_required'),
        aws_access_key_id=required('R2_ACCESS_KEY_ID'), aws_secret_access_key=required('R2_SECRET_ACCESS_KEY'))
    store = Storage(s3, required('R2_BUCKET'))
    s3.head_bucket(Bucket=store.bucket)
    publisher = Publisher(required('SITE_REPOSITORY'), os.environ.get('SITE_PUBLISH_TOKEN', ''),
                          app_id=os.environ.get('SITE_APP_ID', ''), private_key=os.environ.get('SITE_APP_PRIVATE_KEY', ''))
    publisher.preflight()
    game = Game(float(os.environ.get('MAX_REQUESTS_PER_SECOND', '50')),
                workers=int(os.environ.get('NETWORK_WORKERS', '50')),
                catalog_workers=int(os.environ.get('CATALOG_WORKERS', '20')))
    print(f'Network settings: {game.workers} leaderboard workers, {game.catalog_workers} catalog workers, '
          f'{1 / game.interval:g} requests/second shared cap.')
    if mode == 'benchmark':
        try:
            benchmark_network(game, utc_now())
        finally:
            game.close()
        return
    if mode == 'preflight':
        latest = game.recent(utc_now(), count=10)
        if not latest:
            raise RuntimeError('Published-level discovery is empty.')
        game.board(1)
        game.board(latest[0].id)
        print('Preflight passed: private repository, private storage access, site access, catalog, and leaderboard decoding.')
        game.close()
        return

    now = utc_now()
    manifest = store.manifest()
    state = dict(manifest['state'])
    today = local_date(now)
    month = today[:7]
    daily_due = state.get('last_daily_date') != today or mode == 'daily'
    full_due = state.get('last_full_month') != month or mode == 'full'
    if mode == 'daily':
        full_due = False
        if not manifest.get('active'):
            raise RuntimeError('The initial full baseline must finish before daily-only updates can run.')
    if not daily_due and not full_due and not manifest.get('full'):
        print('The daily update already succeeded; no full refresh is due.')
        game.close()
        return
    if state.get('last_snapshot_cleanup_month') != month:
        store.cleanup_orphans(manifest)
        state['last_snapshot_cleanup_month'] = month

    deadline = time.monotonic() + max_minutes * 60 - 900
    with tempfile.TemporaryDirectory(prefix='nv2-cloud-') as directory:
        root = Path(directory)
        active_path, full_path = root / 'active.sqlite', root / 'full.sqlite'
        store.download(manifest.get('active'), active_path)
        store.download(manifest.get('full'), full_path)
        active = connect(active_path) if active_path.exists() else None
        full = connect(full_path) if full_path.exists() else None

        def save(*, active_changed=False, full_changed=False, clear_full=False):
            nonlocal manifest
            if active:
                active.commit()
            if full:
                full.commit()
            manifest = store.save(manifest, state, active=active_path, full=full_path,
                                  active_changed=active_changed, full_changed=full_changed, clear_full=clear_full)
            print('Private cloud checkpoint saved.')

        def publish():
            counts = export_site(active, root / 'output', utc_now(), elite_slots=10)
            sha = publisher.publish(root / 'output')
            state['last_daily_date'] = local_date(utc_now())
            state['last_published_commit'] = sha
            save()
            print('Published static data and verified Pages deployment:', json.dumps(counts))

        try:
            if active and daily_due:
                refresh_daily(active, game, now, state.get('last_discovery_at'))
                state['last_discovery_at'] = now.isoformat()
                save(active_changed=True)
                publish()
            if full is None and (full_due or active is None):
                full = connect(full_path)
                set_meta(full, 'windows', full_windows(now))
                set_meta(full, 'started_at', now.isoformat())
                full.commit()
                save(full_changed=True)
                print('A new complete user-level refresh has started.')
            if full and mode != 'daily':
                complete = advance_full(full, game, deadline, lambda: save(full_changed=True))
                save(full_changed=True)
                if not complete:
                    print('Full refresh checkpointed; the next scheduled run will continue it.')
                    return
                count = full.execute('SELECT COUNT(*) FROM levels WHERE level_id>=1000').fetchone()[0]
                old_count = active.execute('SELECT COUNT(*) FROM levels WHERE level_id>=1000').fetchone()[0] if active else 0
                if count < 100000 or (old_count and count < old_count * 0.98):
                    raise RuntimeError('Full refresh failed the completeness check. The active baseline was preserved.')
                refresh_daily(full, game, utc_now(), get_meta(full, 'started_at'))
                set_meta(full, 'baseline_complete', True)
                full.commit()
                # Validate the complete candidate before switching the durable
                # active baseline. Failed validation leaves the old one intact.
                export_site(full, root / 'candidate-validation', utc_now(), elite_slots=10)
                if active:
                    active.close()
                full.close()
                full = None
                os.replace(full_path, active_path)
                active = connect(active_path)
                state['last_full_month'] = local_date(utc_now())[:7]
                state['last_full_completed_at'] = utc_now().isoformat()
                state['last_discovery_at'] = utc_now().isoformat()
                save(active_changed=True, clear_full=True)
                publish()
        except Exception:
            # Catalog progress and successfully decoded boards survive unrelated
            # failures. Pending markers ensure unfinished boards are retried.
            if full:
                save(full_changed=True)
            raise
        finally:
            if active:
                active.close()
            if full:
                full.close()
            game.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--mode', choices=['auto', 'daily', 'full', 'preflight', 'benchmark'], default='auto')
    parser.add_argument('--max-minutes', type=int, default=270)
    args = parser.parse_args()
    if not 20 <= args.max_minutes <= 300:
        parser.error('--max-minutes must be between 20 and 300.')
    run(args.mode, args.max_minutes)
