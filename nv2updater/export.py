from __future__ import annotations

import csv
import json
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from .database import excluded_ids
from .rules import excluded_user_level


def write_json(path: Path, payload):
    with path.open('w', encoding='utf-8', newline='\n') as stream:
        json.dump(payload, stream, ensure_ascii=False, separators=(',', ':'), allow_nan=False)
        stream.write('\n')


def export_site(db, output: Path, now: datetime, elite_slots: int = 10):
    if db.execute("SELECT 1 FROM levels WHERE level_id>=1000 AND checked_at='' LIMIT 1").fetchone():
        raise RuntimeError('Refusing to publish unfetched user-level boards.')
    output.mkdir(parents=True, exist_ok=True)
    profiles = {}
    level_count = 0
    banned = excluded_ids(db)
    for level_id, raw in db.execute('SELECT level_id, entries FROM levels WHERE level_id >= 1000 ORDER BY level_id'):
        entries = json.loads(raw)
        if level_id in banned or excluded_user_level(level_id, entries):
            continue
        level_count += 1
        seen = set()
        elite = len(entries) < elite_slots
        for place, (name, frames) in enumerate(entries):
            key = name.casefold()
            if key in seen:
                continue
            seen.add(key)
            player = profiles.setdefault(key, {
                'key': key, 'names': Counter(), 'zeroes': 0, 'boards': 0, 'points': 0,
                'placeTotal': 0, 'eliteLevels': 0, 'loneWolfs': 0,
                'placeCounts': [0] * 10, 'elite': [], 'wolves': []})
            player['names'][name] += 1
            player['boards'] += 1
            player['points'] += 10 - place
            player['placeTotal'] += place
            player['placeCounts'][place] += 1
            if place == 0:
                player['zeroes'] += 1
                if len(entries) == 1:
                    player['loneWolfs'] += 1
                    player['wolves'].append(level_id)
            if elite:
                player['eliteLevels'] += 1
                player['elite'].append([level_id, place, frames - entries[0][1]])

    players, details = [], {}
    for key in sorted(profiles):
        player = profiles[key]
        if player['boards'] < 10:
            continue
        variants = player.pop('names')
        player['name'] = min(variants, key=lambda name: (-variants[name], name.casefold(), name))
        player['averagePlace'] = player.pop('placeTotal') / player['boards']
        elite, wolves = player.pop('elite'), player.pop('wolves')
        if elite or wolves:
            details[key] = {'elite': elite, 'wolves': wolves}
        assert sum(player['placeCounts']) == player['boards']
        assert sum((10 - p) * n for p, n in enumerate(player['placeCounts'])) == player['points']
        players.append(player)
    if not level_count or not players:
        raise RuntimeError('Refusing to publish an empty UL baseline.')
    write_json(output / 'user_leaderboards.json', {'levels': level_count, 'players': players})
    write_json(output / 'user_level_details.json', {'players': details})

    campaign = list(db.execute('SELECT level_id, entries FROM levels WHERE level_id BETWEEN 1 AND 600 ORDER BY level_id'))
    if len(campaign) != 600:
        raise RuntimeError('Campaign refresh does not contain all 600 levels.')
    if any(not json.loads(raw) for _, raw in campaign):
        raise RuntimeError('Refusing to publish an unexpectedly empty campaign board.')
    with (output / 'metanet_leaderboards.csv').open('w', encoding='utf-8-sig', newline='') as stream:
        writer = csv.writer(stream, lineterminator='\n')
        writer.writerow(['level_id', 'rank', 'player', 'frames', 'is_0th', 'fetch_status'])
        for level_id, raw in campaign:
            entries = json.loads(raw)
            if not entries:
                writer.writerow([f'{level_id:06d}', '', '', '', 'false', 'empty'])
            for place, (name, frames) in enumerate(entries):
                writer.writerow([f'{level_id:06d}', place, name, frames, str(place == 0).lower(), 'ok'])
    local = now.replace(tzinfo=timezone.utc).astimezone(ZoneInfo('America/Chicago'))
    write_json(output / 'site_metadata.json', {'lastUpdated': local.strftime('%m/%d/%y'),
               'generatedAt': now.isoformat(timespec='seconds') + 'Z'})
    return {'levels': level_count, 'players': len(players), 'profilesWithLists': len(details)}
