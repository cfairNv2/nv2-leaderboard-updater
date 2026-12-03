from __future__ import annotations

import argparse
import json
import os
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from .database import connect, excluded_ids, get_meta, purge_excluded_levels, set_meta
from .export import export_site
from .game import Game
from .scan import advance_full, extend_full, highest_board_id, prepare_full, refresh_daily, validate_full, working_upper_bound
from .publish import Publisher
from .storage import Storage


def utc_now():
    return datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)


def local_date(now):
    return now.replace(tzinfo=timezone.utc).astimezone(ZoneInfo('America/Chicago')).date().isoformat()


def full_refresh_due(state, now, mode):
    # A scheduled first-of-month event runs in full mode. Auto may catch up on
    # that same date, but must not start a new monthly scan on a later day.
    return mode == 'full' or (mode == 'auto' and now.day == 1
        and state.get('last_full_month') != now.strftime('%Y-%m'))


def required(name):
    value = os.environ.get(name, '').strip()
    if not value:
        raise RuntimeError(f'Missing Actions configuration: {name}.')
    return value


def run(mode, max_minutes):
    if os.environ.get('GITHUB_ACTIONS') != 'true':
        raise RuntimeError('Run this updater in GitHub Actions for cfairNv2/nv2-leaderboard-updater.')
    requested_upper = os.environ.get('FULL_UPPER_BOUND', '').strip()
    upper_override = int(requested_upper) if requested_upper else None
    if upper_override is not None and (mode != 'full' or not 1000 <= upper_override <= 999999):
        raise RuntimeError('An optional upper bound requires full mode and a six-digit user-level ID.')
    import boto3
    from botocore.config import Config
    import requests
    from urllib.parse import urlparse
    repo = required('GITHUB_REPOSITORY')
    if repo != 'cfairNv2/nv2-leaderboard-updater':
        raise RuntimeError('Unexpected updater repository.')
    response = requests.get('https://api.github.com/repos/' + repo,
        headers={'Authorization': 'Bearer ' + required('UPDATER_REPO_TOKEN'), 'Accept': 'application/vnd.github+json'}, timeout=30)
    if not response.ok:
        raise RuntimeError('Could not verify the updater repository with GitHub.')
    repository = response.json()
    if repository.get('id') != 1447703214:
        raise RuntimeError('Unexpected updater repository.')
    repository_is_private = repository.get('private') is True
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
                workers=int(os.environ.get('NETWORK_WORKERS', '50')))
    if mode == 'publish':
        print('Rebuilding static files from the saved cloud snapshot; no game-server requests.')
    else:
        print(f'Network settings: {game.workers} leaderboard workers, '
              f'{1 / game.interval:g} requests/second shared cap; consecutive IDs, no catalog search.')
    if mode == 'preflight':
        try:
            game.board(1)
            game.board(1000)
            print('Preflight passed: updater repository, storage, site access, and direct leaderboard requests.')
        finally:
            game.close()
        return

    now = utc_now()
    manifest = store.manifest()
    state = dict(manifest['state'])
    today = local_date(now)
    month = now.strftime('%Y-%m')
    daily_due = state.get('last_daily_date') != today or mode == 'daily'
    full_due = full_refresh_due(state, now, mode)
    if mode == 'daily':
        full_due = False
        if not manifest.get('active'):
            raise RuntimeError('The initial full baseline must finish before daily-only updates can run.')
    if mode == 'publish' and not manifest.get('active'):
        raise RuntimeError('A complete saved baseline is required to rebuild the website.')
    if mode != 'publish' and not daily_due and not full_due and not manifest.get('full'):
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

        def publish(*, record_daily=True):
            counts = export_site(active, root / 'output', utc_now(), elite_slots=10)
            sha = publisher.publish(root / 'output')
            if record_daily:
                state['last_daily_date'] = local_date(utc_now())
            state['last_published_commit'] = sha
            save()
            print('Published static data and verified Pages deployment:', json.dumps(counts))

        try:
            snapshots = [db for db in (active, full) if db is not None]
            changed = purge_excluded_levels(*snapshots)
            if any(changed):
                save(active_changed=active in snapshots and changed[snapshots.index(active)],
                     full_changed=full in snapshots and changed[snapshots.index(full)])
                print('Excluded user-level boards removed from private snapshots; rebuilding public totals.')
            if mode == 'publish':
                publish(record_daily=False)
                return
            if active and daily_due:
                refresh_daily(active, game, now)
                state['highest_board_id'] = highest_board_id(active)
                save(active_changed=True)
                publish()
            if full is None and (full_due or active is None):
                full = connect(full_path)
                prepare_full(full, max(working_upper_bound(active), upper_override or 0), previous=active)
                set_meta(full, 'started_at', now.isoformat())
                full.commit()
                save(full_changed=True)
                print('A new complete user-level refresh has started.')
            if full and mode != 'daily':
                if get_meta(full, 'scan_strategy') is None:
                    prepare_full(full, working_upper_bound(full, active), reuse_existing=True)
                    save(full_changed=True)
                if upper_override is not None:
                    extend_full(full, upper_override)
                    save(full_changed=True)
                complete = advance_full(full, game, deadline, lambda: save(full_changed=True))
                save(full_changed=True)
                if not complete:
                    print('Full refresh checkpointed; the next scheduled run will continue it.')
                    return
                validate_full(full)
                refresh_daily(full, game, utc_now())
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
                state['last_full_month'] = utc_now().strftime('%Y-%m')
                state['last_full_completed_at'] = utc_now().isoformat()
                state['highest_board_id'] = highest_board_id(active)
                save(active_changed=True, clear_full=True)
                publish()
        except (Exception, KeyboardInterrupt):
            # Successfully decoded boards survive unrelated
            # failures. Pending markers ensure unfinished boards are retried.
            if full:
                save(full_changed=True)
            raise
        finally:
            excluded_count = None
            if repository_is_private:
                excluded_count = len(set().union(*(excluded_ids(db) for db in (active, full) if db is not None)))
            if active:
                active.close()
            if full:
                full.close()
            game.close()
            if excluded_count is not None:
                print(f'swipenet level count: {excluded_count}', flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--mode', choices=['auto', 'daily', 'full', 'preflight', 'publish'], default='auto')
    parser.add_argument('--max-minutes', type=int, default=270)
    args = parser.parse_args()
    if not 20 <= args.max_minutes <= 300:
        parser.error('--max-minutes must be between 20 and 300.')
    run(args.mode, args.max_minutes)
