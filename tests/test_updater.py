import io
import json
import tempfile
import threading
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock, patch

from nv2updater.database import connect, get_meta, register_levels, replace_levels, set_meta
from nv2updater.export import export_site
from nv2updater.game import Game, GameError, Level, OffsetLimit, decode_board, parse_catalog
from nv2updater.publish import FILES, Publisher
from nv2updater.runner import advance_full, local_date, refresh_daily, run
from nv2updater.storage import Storage


NOW = datetime(2026, 11, 5, 12)


def fixtures():
    root = Path(__file__).resolve().parents[1] / '.test-tmp'
    root.mkdir(exist_ok=True)
    return tempfile.TemporaryDirectory(dir=root)


def encoded(entries):
    return b''.join(score.to_bytes(3, 'big') + (123456).to_bytes(4, 'little') + name.encode()
                    for name, score in entries) + b'\n'


class ProtocolTests(unittest.TestCase):
    def test_fifty_downloads_can_run_at_once(self):
        barrier = threading.Barrier(50, timeout=5)
        class ParallelGame(Game):
            def board(self, level_id):
                barrier.wait()
                return [['Synthetic', level_id]]
        game = ParallelGame()
        try:
            self.assertEqual(len(game.boards(list(range(50)))), 50)
        finally:
            game.close()

    def test_deadline_leaves_unstarted_downloads_for_later(self):
        game = Game()
        game.board = Mock()
        try:
            self.assertEqual(list(game.iter_boards(range(1000), stop_at=time.monotonic() - 1)), [])
            game.board.assert_not_called()
        finally:
            game.close()

    def test_catalog_end_precedes_speculative_offset_error(self):
        game = Game(catalog_workers=2)
        level = Level(1000, NOW.isoformat(), 'M', '')
        game.pages = Mock(side_effect=[{0: ([level], True)},
            {20: OffsetLimit(), 10: ([], False)}])
        try:
            self.assertEqual(list(game.window(NOW, NOW + timedelta(days=1))), [1000])
            self.assertEqual(game.pages.call_args.args[2], [10, 20])
        finally:
            game.close()

    def test_rate_limit_pauses_all_workers_and_honors_retry_after(self):
        game = Game()
        try:
            with patch('nv2updater.game.time.monotonic', return_value=100):
                game._backoff(Mock(status_code=429, headers={'Retry-After': '12'}), 0)
            self.assertEqual(game._cooldown_until, 112)
            self.assertEqual(game.stats['rateLimits'], 1)
            self.assertEqual(game.stats['retries'], 1)
        finally:
            game.close()

    def test_failed_batch_cancels_queued_work_and_workers_can_be_reused(self):
        class BatchGame(Game):
            def __init__(self):
                super().__init__(workers=1)
                self.called = []
            def board(self, level_id):
                self.called.append(level_id)
                if level_id == 0:
                    raise GameError('offline')
                time.sleep(0.01)
                return [['Synthetic', level_id]]
        game = BatchGame()
        try:
            with self.assertRaises(GameError):
                game.boards(list(range(10)))
            self.assertLess(len(game.called), 10)
            self.assertEqual(game.boards([99])[99], [['Synthetic', 99]])
        finally:
            game.close()

    def test_actual_protocol_terminator_and_equal_scores(self):
        self.assertEqual(decode_board(encoded([('Alpha', 5231), ('Beta', 5231)])),
                         [['Alpha', 5231], ['Beta', 5231]])
        self.assertEqual(decode_board(b'\n'), [])

    def test_error_and_truncated_responses_are_not_empty_boards(self):
        for data in [b'<xml><error>bad</error></xml>\n', b'\x00\x00\x20\n', encoded([('Alpha', 4)])[:-1]]:
            with self.subTest(data=data), self.assertRaises(GameError):
                decode_board(data)

    def test_catalog_accepts_unescaped_title_and_excludes_unpublished(self):
        def row(id, author):
            return f'<row><level_id>{id}</level_id><username>{author}</username><timestamp>2026-11-05 00:00:00</timestamp><level_name>A & B</level_name></row>'
        rows, more = parse_catalog('<xml>' + row(1001, 'Maker') + row(1002, 'UNPUBLISHED') + '<end>More</end></xml>')
        self.assertEqual([x.id for x in rows], [1001])
        self.assertEqual(rows[0].title, 'A & B')
        self.assertTrue(more)
        with self.assertRaises(OffsetLimit):
            parse_catalog('<xml><error>Offset too large</error></xml>')
        with self.assertRaises(GameError):
            parse_catalog('<xml><row>truncated')

    def test_offset_limit_splits_date_windows_without_losing_ids(self):
        class Catalog(Game):
            def page(self, start, end, offset):
                if end - start > timedelta(seconds=4):
                    raise OffsetLimit()
                return [Level(1000 + start.second, start.isoformat(), 'Maker', '')], False
        game = Catalog()
        try:
            rows = game.window(NOW, NOW + timedelta(seconds=8))
            self.assertEqual(set(rows), {1000, 1004})
        finally:
            game.close()

    def test_recent_uses_publication_order_not_consecutive_ids(self):
        class Catalog(Game):
            def window(self, start, end):
                return {9000: Level(9000, '2026-11-01 00:00:00', 'M', ''),
                        3000: Level(3000, '2026-11-04 00:00:00', 'M', '')}
        self.assertEqual(Catalog().recent(NOW, count=1)[0].id, 3000)


class DatabaseTests(unittest.TestCase):
    def setUp(self):
        self.temp = fixtures()
        self.root = Path(self.temp.name)
        self.db = connect(self.root / 'synthetic.sqlite')

    def tearDown(self):
        self.db.close()
        self.temp.cleanup()

    def campaign(self):
        levels = [Level(i, '', 'Metanet', '') for i in range(1, 601)]
        replace_levels(self.db, levels, {x.id: [['Campaign', 5231]] for x in levels}, NOW)

    def test_metrics_ignore_score_ties_and_filter_every_public_ul_output(self):
        self.campaign()
        levels = [Level(i, NOW.isoformat(), 'M', '') for i in range(1000, 1010)]
        replace_levels(self.db, levels, {x.id: [['Alpha', 5231], ['Beta', 5231]] for x in levels}, NOW)
        replace_levels(self.db, [Level(9999, NOW.isoformat(), 'M', '')], {9999: [['Small', 8000]]}, NOW)
        export_site(self.db, self.root / 'output', NOW)
        profiles = json.loads((self.root / 'output/user_leaderboards.json').read_text())['players']
        a, b = profiles
        self.assertEqual((a['key'], a['zeroes'], a['points'], a['averagePlace']), ('alpha', 10, 100, 0))
        self.assertEqual((b['key'], b['zeroes'], b['points'], b['averagePlace']), ('beta', 0, 90, 1))
        self.assertEqual(b['placeCounts'], [0, 10] + [0] * 8)
        details = json.loads((self.root / 'output/user_level_details.json').read_text())['players']
        self.assertNotIn('small', details)
        self.assertEqual(set(details), {'alpha', 'beta'})
        self.assertEqual(details['beta']['elite'][0], [1000, 1, 0])

    def test_replacement_removes_previous_contributions_and_nine_slots_are_elite(self):
        self.campaign()
        levels = [Level(i, NOW.isoformat(), 'M', '') for i in range(1000, 1010)]
        nine = [['Alpha', 9000]] + [[f'Other{p}', 9000 - p] for p in range(1, 9)]
        replace_levels(self.db, levels, {x.id: nine for x in levels}, NOW)
        replace_levels(self.db, [levels[0]], {1000: [['Beta', 9100]]}, NOW)
        stable = [Level(i, NOW.isoformat(), 'M', '') for i in range(1100, 1110)]
        replace_levels(self.db, stable, {x.id: [['Stable', 10000]] for x in stable}, NOW)
        export_site(self.db, self.root / 'output', NOW)
        # Alpha now has 9 boards and is completely omitted, not counted 11 times.
        self.assertEqual([x['key'] for x in json.loads((self.root / 'output/user_leaderboards.json').read_text())['players']], ['stable'])

    def test_nine_entry_boards_are_elite_but_ten_entry_boards_are_not(self):
        self.campaign()
        levels = [Level(i, NOW.isoformat(), 'M', '') for i in range(1000, 1010)]
        boards = {x.id: [['Alpha', 9000]] + [[f'Other{p}', 9000 - p] for p in range(1, 9)] for x in levels}
        boards[1009].append(['Tenth', 8980])
        replace_levels(self.db, levels, boards, NOW)
        export_site(self.db, self.root / 'output', NOW)
        players = json.loads((self.root / 'output/user_leaderboards.json').read_text())['players']
        self.assertEqual(next(x for x in players if x['key'] == 'alpha')['eliteLevels'], 9)

    def test_daily_network_failure_preserves_previous_level(self):
        original = Level(1000, NOW.isoformat(), 'M', '')
        replace_levels(self.db, [original], {1000: [['Old', 10]]}, NOW)
        game = Mock()
        game.recent.return_value = [Level(i, NOW.isoformat(), 'M', '') for i in range(1000, 2000)]
        game.boards.side_effect = GameError('offline')
        with self.assertRaises(GameError):
            refresh_daily(self.db, game, NOW)
        self.assertEqual(json.loads(self.db.execute('SELECT entries FROM levels').fetchone()[0]), [['Old', 10]])

    def test_empty_campaign_response_does_not_erase_previous_data(self):
        replace_levels(self.db, [Level(1, '', 'Metanet', '')], {1: [['Old', 10]]}, NOW)
        game = Mock()
        game.recent.return_value = [Level(i, NOW.isoformat(), 'M', '') for i in range(1000, 2000)]
        game.boards.return_value = {i: [] for i in [*range(1, 601), *range(1000, 2000)]}
        with self.assertRaises(RuntimeError):
            refresh_daily(self.db, game, NOW)
        self.assertEqual(json.loads(self.db.execute('SELECT entries FROM levels WHERE level_id=1').fetchone()[0]), [['Old', 10]])

    def test_candidate_export_rejects_empty_campaign(self):
        self.campaign()
        levels = [Level(i, NOW.isoformat(), 'M', '') for i in range(1000, 1010)]
        replace_levels(self.db, levels, {x.id: [['Alpha', 10]] for x in levels}, NOW)
        replace_levels(self.db, [Level(1, '', 'Metanet', '')], {1: []}, NOW)
        with self.assertRaises(RuntimeError):
            export_site(self.db, self.root / 'output', NOW)

    def test_full_scan_does_not_advance_failed_catalog_batch(self):
        windows = [[NOW.isoformat(sep=' '), (NOW + timedelta(days=1)).isoformat(sep=' '), 0]]
        set_meta(self.db, 'windows', windows)
        self.db.commit()
        game = Mock()
        game.PAGE_SIZE = 10
        game.pages.side_effect = GameError('offline')
        with self.assertRaises(GameError):
            advance_full(self.db, game, time.monotonic() + 10, Mock())
        self.assertEqual(get_meta(self.db, 'windows'), windows)
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM levels').fetchone()[0], 0)

    def test_full_scan_resumes_saved_cursor_and_deduplicates_overlap(self):
        set_meta(self.db, 'windows', [[NOW.isoformat(sep=' '), (NOW + timedelta(days=1)).isoformat(sep=' '), 10]])
        self.db.commit()
        game = Mock()
        game.PAGE_SIZE = 10
        game.catalog_workers = 2
        level = Level(1000, NOW.isoformat(), 'M', '')
        game.pages.return_value = {10: ([level, level], False), 20: OffsetLimit()}
        game.iter_boards.return_value = iter([(1000, [['Alpha', 100]])])
        self.assertTrue(advance_full(self.db, game, time.monotonic() + 10, Mock()))
        self.assertEqual(game.pages.call_args.args[2], [10, 20])
        self.assertEqual(get_meta(self.db, 'windows'), [])
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM levels').fetchone()[0], 1)

    def test_download_failure_keeps_successes_and_resumes_only_pending(self):
        set_meta(self.db, 'windows', [])
        levels = [Level(i, NOW.isoformat(), 'M', '') for i in range(1000, 1003)]
        register_levels(self.db, levels)
        # An empty but successfully fetched board must not be confused with a
        # catalog ID whose board has not been downloaded yet.
        def partial(ids, **kwargs):
            yield 1000, []
            raise GameError('offline')
        game = Mock()
        game.iter_boards.side_effect = partial
        with self.assertRaises(GameError):
            advance_full(self.db, game, time.monotonic() + 10, Mock())
        self.db.commit()
        self.assertTrue(self.db.execute('SELECT checked_at FROM levels WHERE level_id=1000').fetchone()[0])
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM levels WHERE checked_at='' ").fetchone()[0], 2)
        game.iter_boards.side_effect = lambda ids, **kwargs: iter((i, [['Alpha', 100]]) for i in ids)
        self.assertTrue(advance_full(self.db, game, time.monotonic() + 10, Mock()))
        self.assertEqual(game.iter_boards.call_args.args[0], [1001, 1002])
        self.assertEqual(get_meta(self.db, 'phase'), 'complete')

    def test_old_checkpoint_boards_survive_registration(self):
        level = Level(1000, NOW.isoformat(), 'M', '')
        replace_levels(self.db, [level], {1000: [['Original', 42]]}, NOW)
        self.assertEqual(register_levels(self.db, [level, level]), 0)
        self.assertEqual(json.loads(self.db.execute('SELECT entries FROM levels').fetchone()[0]), [['Original', 42]])
        set_meta(self.db, 'windows', [])
        game = Mock()
        self.assertTrue(advance_full(self.db, game, time.monotonic() + 10, Mock()))
        game.iter_boards.assert_not_called()

    def test_expired_deadline_preserves_pending_status(self):
        set_meta(self.db, 'windows', [])
        register_levels(self.db, [Level(1000, NOW.isoformat(), 'M', '')])
        game = Mock()
        self.assertFalse(advance_full(self.db, game, time.monotonic() - 1, Mock()))
        self.assertNotEqual(get_meta(self.db, 'phase'), 'complete')
        game.iter_boards.assert_not_called()

    def test_pending_registry_rows_cannot_be_published(self):
        self.campaign()
        register_levels(self.db, [Level(1000, NOW.isoformat(), 'M', '')])
        with self.assertRaisesRegex(RuntimeError, 'unfetched'):
            export_site(self.db, self.root / 'output', NOW)


class FakeS3:
    def __init__(self):
        self.objects = {}
    def upload_file(self, filename, bucket, key):
        self.objects[key] = Path(filename).read_bytes()
    def download_file(self, bucket, key, filename):
        Path(filename).write_bytes(self.objects[key])
    def put_object(self, Bucket, Key, Body, **kwargs):
        self.objects[Key] = Body
    def get_object(self, Bucket, Key):
        return {'Body': io.BytesIO(self.objects[Key])}
    def delete_object(self, Bucket, Key):
        del self.objects[Key]


class StorageAndPublicationTests(unittest.TestCase):
    def test_orphan_cleanup_preserves_active_and_recovery_snapshots(self):
        old = datetime.now(timezone.utc) - timedelta(days=30)
        recent = datetime.now(timezone.utc)
        s3 = Mock()
        s3.get_paginator.return_value.paginate.return_value = [{'Contents': [
            {'Key': 'active', 'LastModified': old}, {'Key': 'recovery', 'LastModified': old},
            {'Key': 'orphan', 'LastModified': old}, {'Key': 'in-flight', 'LastModified': recent}]}]
        Storage(s3, 'private').cleanup_orphans({'active': {'key': 'active'},
            'history': [{'full': {'key': 'recovery'}}]})
        s3.delete_object.assert_called_once_with(Bucket='private', Key='orphan')

    def test_snapshot_roundtrip_checksum_and_bounded_retention(self):
        with fixtures() as directory:
            root = Path(directory)
            source = root / 'synthetic.sqlite'
            fake = FakeS3()
            store = Storage(fake, 'private')
            manifest = {'schema': 1, 'history': [], 'state': {}, 'active': None, 'full': None}
            for n in range(6):
                source.write_bytes(b'synthetic fixture ' + bytes([n]))
                manifest = store.save(manifest, {}, active=source, active_changed=True)
            self.assertEqual(len(manifest['history']), 3)
            self.assertEqual(len(fake.objects), 5)  # Four recovery files plus current manifest.
            destination = root / 'restored.sqlite'
            store.download(manifest['active'], destination)
            self.assertEqual(destination.read_bytes(), source.read_bytes())
            fake.objects[manifest['active']['key']] = b'tampered'
            with self.assertRaises(RuntimeError):
                store.download(manifest['active'], destination)

    def test_only_allowlisted_static_files_can_be_published(self):
        with fixtures() as directory:
            root = Path(directory)
            for name in FILES:
                (root / name).write_text('synthetic public output', encoding='utf-8')
            (root / 'private-key.txt').write_text('synthetic private fixture')
            publisher = Publisher('cfairNv2/nv2-metanet-records', 'synthetic-token')
            def api(method, path, **kwargs):
                if path == '/git/ref/heads/main': return {'object': {'sha': 'parent'}}
                if path.startswith('/git/commits/'): return {'tree': {'sha': 'old-tree'}}
                return {'sha': 'new-sha'}
            publisher.api = Mock(side_effect=api)
            publisher.session.patch = Mock(return_value=Mock(ok=True))
            publisher.wait_for_deployment = Mock()
            publisher.publish(root)
            tree = next(c.kwargs['json']['tree'] for c in publisher.api.call_args_list if c.args[1] == '/git/trees')
            self.assertEqual({x['path'] for x in tree}, {'site/' + name for name in FILES})
            with self.assertRaises(RuntimeError):
                Publisher('someone/another-repository', 'synthetic-token')

    def test_live_data_command_refuses_to_run_on_laptop(self):
        with patch.dict('os.environ', {'GITHUB_ACTIONS': 'false'}), self.assertRaises(RuntimeError):
            run('auto', 270)

    def test_daily_calendar_uses_chicago_date(self):
        self.assertEqual(local_date(datetime(2026, 11, 6, 2)), '2026-11-05')


if __name__ == '__main__':
    unittest.main()
