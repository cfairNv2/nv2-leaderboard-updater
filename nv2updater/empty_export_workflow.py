"""Plan, check and combine independent parts of the manual empty-slot export."""
from __future__ import annotations

import argparse
import json
import math
import os
from pathlib import Path

from .empty_export import PublishedLevelVerifier, empty_level_candidates, verify_empty_candidates, write_empty_csv
from .player_export import open_active_snapshot


CANDIDATES_PER_SHARD = 5000
CANDIDATE_FILE = Path('output/empty-export-input/candidates.json')
PART_ARTIFACTS = Path('output/empty-export-parts')
FINAL_CSV = Path('output/empty-0th-levels.csv')


def plan_export(request_rate, destination):
    if not math.isfinite(request_rate) or not 1 <= request_rate <= 100:
        raise ValueError('The request rate must be between 1 and 100 per second.')
    with open_active_snapshot() as db:
        candidates = empty_level_candidates(db)
        total, occupied = db.execute("""SELECT COUNT(*),
            COUNT(CASE WHEN entries<>'[]' THEN 1 END)
            FROM levels WHERE level_id>=1000""").fetchone()
    count = len(candidates)
    indices = list(range(max(1, math.ceil(count / CANDIDATES_PER_SHARD))))
    parallelism = min(len(indices), 4, int(request_rate))
    # Pin only the filtered IDs. A daily update can replace the active snapshot
    # while checks are running, and the full database stays in the plan job.
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(json.dumps(candidates, separators=(',', ':')), encoding='utf-8')
    return {
        'total': total,
        'occupied': occupied,
        'candidates': count,
        'indices': indices,
        'parallelism': parallelism,
        'request_rate': min(10, request_rate / parallelism),
    }


def candidate_partition(candidates, plan, index):
    if index not in plan['indices'] or len(candidates) != plan['candidates']:
        raise RuntimeError('Candidate IDs do not match the export plan.')
    # Partition the ordered SQL result by position so every shard has the
    # same amount of work even if empty candidates cluster in the ID range.
    return candidates[index::len(plan['indices'])]


def export_part(plan, index, candidate_file, destination):
    candidates = candidate_partition(json.loads(candidate_file.read_text(encoding='utf-8')), plan, index)
    verifier = PublishedLevelVerifier(requests_per_second=plan['request_rate'], workers=10)
    try:
        matches, unverified = verify_empty_candidates(candidates, verifier)
    finally:
        verifier.close()
    destination.mkdir(parents=True, exist_ok=True)
    (destination / f'shard-{index}.json').write_text(json.dumps({
        'checked': len(candidates), 'matches': matches, 'unverified': unverified,
    }), encoding='utf-8')


def merge_parts(plan, source, output):
    expected = {source / f'shard-{i}.json' for i in plan['indices']}
    if set(source.glob('shard-*.json')) != expected:
        raise RuntimeError('Missing or unexpected export shards. Retry the failed jobs.')
    matches = set()
    unverified = 0
    for index in plan['indices']:
        part = json.loads((source / f'shard-{index}.json').read_text(encoding='utf-8'))
        expected_count = len(range(index, plan['candidates'], len(plan['indices'])))
        part_matches = part['matches']
        part_unverified = part['unverified']
        if (part['checked'] != expected_count or not 0 <= part_unverified <= expected_count
                or len(part_matches) + part_unverified > expected_count):
            raise RuntimeError(f'Invalid candidate counts for export shard {index}.')
        if len(part_matches) != len(set(part_matches)) or matches.intersection(part_matches):
            raise RuntimeError(f'Duplicate level IDs in export shard {index}.')
        matches.update(part_matches)
        unverified += part_unverified
    write_empty_csv(matches, output)
    return len(matches), unverified


def main():
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest='command', required=True)
    commands.add_parser('plan')
    commands.add_parser('part').add_argument('index', type=int)
    commands.add_parser('merge')
    args = parser.parse_args()
    if args.command == 'plan':
        plan = plan_export(float(os.environ.get('MAX_REQUESTS_PER_SECOND', '10')), CANDIDATE_FILE)
        plan['artifact_prefix'] = 'empty-export-' + os.environ['GITHUB_RUN_ATTEMPT']
        print(f"Saved user levels: {plan['total']:,}; occupied boards skipped: {plan['occupied']:,}; "
              f"empty candidates: {plan['candidates']:,}.", flush=True)
        with open(os.environ['GITHUB_OUTPUT'], 'a', encoding='utf-8') as stream:
            print('plan=' + json.dumps(plan, separators=(',', ':')), file=stream)
    elif args.command == 'part':
        export_part(json.loads(os.environ['EMPTY_EXPORT_PLAN']), args.index, CANDIDATE_FILE, PART_ARTIFACTS)
    else:
        plan = json.loads(os.environ['EMPTY_EXPORT_PLAN'])
        confirmed, unverified = merge_parts(plan, PART_ARTIFACTS, FINAL_CSV)
        if unverified:
            print(f'::warning::{unverified:,} candidate levels could not be verified after retries and were omitted.')
        with open(os.environ['GITHUB_STEP_SUMMARY'], 'a', encoding='utf-8') as stream:
            print(f"Skipped **{plan['occupied']:,}** saved occupied boards. Checked **{plan['candidates']:,}** "
                  f"saved empty candidates across **{len(plan['indices'])}** jobs. The CSV contains "
                  f"**{confirmed:,}** confirmed published levels with empty boards. "
                  f"**{unverified:,}** candidates could not be verified after retries and were omitted.",
                  file=stream)


if __name__ == '__main__':
    main()
