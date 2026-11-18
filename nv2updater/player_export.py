from __future__ import annotations

import argparse
import csv
import json
import os
import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path
from urllib.parse import urlparse

from .rules import excluded_user_level
from .storage import Storage


def player_name(value: str) -> str:
    name = value.strip()
    if not name or len(name) > 128 or any(ord(char) < 32 for char in name):
        raise ValueError('Enter a player username between 1 and 128 characters, without control characters.')
    return name


def export_player_csv(db: sqlite3.Connection, username: str, output: Path) -> int:
    target = player_name(username).casefold()
    if db.execute("SELECT 1 FROM levels WHERE level_id>=1000 AND checked_at='' LIMIT 1").fetchone():
        raise RuntimeError('The saved baseline contains unfinished user levels; wait for the full update to finish.')
    has_exclusions = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='excluded_levels'").fetchone()
    excluded = {row[0] for row in db.execute('SELECT level_id FROM excluded_levels')} if has_exclusions else set()
    matches = []
    for level_id, raw in db.execute('SELECT level_id, entries FROM levels WHERE level_id>=1000 ORDER BY level_id'):
        if level_id in excluded:
            continue
        entries = json.loads(raw)
        if excluded_user_level(level_id, entries):
            continue
        if len(entries) > 10:
            raise RuntimeError(f'Invalid saved leaderboard for level {level_id}.')
        # Place is the row position, independent of scores and ties. If the
        # same name occurs twice, keep its best place and output the level once.
        for place, entry in enumerate(entries):
            if entry[0].strip().casefold() == target:
                matches.append((level_id, place))
                break
    matches.sort(key=lambda item: (-item[1], item[0]))
    output.parent.mkdir(parents=True, exist_ok=True)
    labels = ('0th', '1st', '2nd', '3rd', '4th', '5th', '6th', '7th', '8th', '9th')
    with output.open('w', encoding='utf-8-sig', newline='') as stream:
        writer = csv.writer(stream, lineterminator='\n')
        writer.writerow(['Level', 'Place'])
        writer.writerows((level_id, labels[place]) for level_id, place in matches)
    return len(matches)


def required(name: str) -> str:
    value = os.environ.get(name, '').strip()
    if not value:
        raise RuntimeError(f'Missing Actions configuration: {name}.')
    return value


def run(username: str, output: Path, export_type: str = 'player') -> int:
    if os.environ.get('GITHUB_ACTIONS') != 'true':
        raise RuntimeError('Run this export in the private GitHub Actions repository; the cloud database stays off your computer.')
    if export_type not in ('player', 'empty-0ths'):
        raise ValueError('Choose player or empty-0ths as the export type.')
    if export_type == 'player':
        username = player_name(username)
    repo = required('GITHUB_REPOSITORY')
    if repo != 'cfairNv2/nv2-leaderboard-updater':
        raise RuntimeError('Unexpected export repository.')
    import requests
    response = requests.get('https://api.github.com/repos/' + repo,
        headers={'Authorization': 'Bearer ' + required('UPDATER_REPO_TOKEN'), 'Accept': 'application/vnd.github+json'}, timeout=30)
    if not response.ok or response.json().get('private') is not True:
        raise RuntimeError('Refusing to export outside the verified private repository.')
    endpoint = required('R2_ENDPOINT')
    parsed = urlparse(endpoint)
    if parsed.scheme != 'https' or not (parsed.hostname or '').endswith('.r2.cloudflarestorage.com'):
        raise RuntimeError('R2_ENDPOINT must be the HTTPS Cloudflare R2 S3 endpoint.')
    import boto3
    from botocore.config import Config
    client = boto3.client('s3', endpoint_url=endpoint, region_name='auto',
        config=Config(request_checksum_calculation='when_required', response_checksum_validation='when_required'),
        aws_access_key_id=required('R2_ACCESS_KEY_ID'), aws_secret_access_key=required('R2_SECRET_ACCESS_KEY'))
    store = Storage(client, required('R2_BUCKET'))
    manifest = store.manifest()
    if not manifest.get('active'):
        raise RuntimeError('No complete active cloud snapshot is available yet.')
    print('Reading the saved active Cloudflare snapshot; no website or cloud-data updates.')
    if export_type == 'player':
        print('Username:', json.dumps(username, ensure_ascii=False))
    else:
        print('Export: verify real published levels and fresh empty leaderboards, starting from saved empty candidates.')
    print('Last daily update:', manifest['state'].get('last_daily_date', 'unknown'))
    print('Last full update:', manifest['state'].get('last_full_completed_at', 'unknown'))
    with tempfile.TemporaryDirectory(prefix='nv2-player-export-') as directory:
        snapshot = Path(directory) / 'active.sqlite'
        store.download(manifest['active'], snapshot)
        with closing(sqlite3.connect(snapshot.resolve().as_uri() + '?mode=ro', uri=True)) as db:
            if export_type == 'player':
                count = export_player_csv(db, username, output)
            else:
                from .empty_export import PublishedLevelVerifier, export_empty_csv
                verifier = PublishedLevelVerifier(requests_per_second=min(10, float(os.environ.get('MAX_REQUESTS_PER_SECOND', '10'))), workers=10)
                try:
                    count = export_empty_csv(db, output, verifier)
                finally:
                    verifier.close()
    order = '9th place to 0th place' if export_type == 'player' else 'ascending level ID'
    print(f'Exported {count} levels, sorted by {order}: {output.name}', flush=True)
    return count


def main():
    parser = argparse.ArgumentParser(description='Export user-level IDs from the private cloud baseline.')
    parser.add_argument('--export-type', choices=('player', 'empty-0ths'), default=os.environ.get('EXPORT_TYPE', 'player'))
    parser.add_argument('--username', default=os.environ.get('PLAYER_USERNAME', ''))
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    output = args.output or Path('output/empty-0th-levels.csv' if args.export_type == 'empty-0ths' else 'output/player-user-levels.csv')
    run(args.username, output, args.export_type)


if __name__ == '__main__':
    main()
