import io
from contextlib import redirect_stdout
import json
import shutil
import tempfile
import threading
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock, patch

from nv2updater.database import connect, excluded_ids, get_meta, purge_excluded_levels, record_failure, register_levels, replace_levels, set_meta
from nv2updater.export import export_site
from nv2updater.game import Game, GameError, Level, decode_board
from nv2updater.publish import FILES, Publisher
from nv2updater.runner import full_refresh_due, local_date, run
from nv2updater.scan import Progress, advance_full, extend_full, highest_board_id, prepare_full, refresh_daily, validate_full, working_upper_bound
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
    def test_tolerant_download_continues_after_an_individual_error(self):
        game = Game(workers=2)
        def fetch(level_id):
            if level_id == 1000:
                raise GameError('unavailable')
            return [['Synthetic', 42]]
        game.board = fetch
        try:
            results = dict(game.iter_boards([1000, 1001], allow_errors=True))
            self.assertIsInstance(results[1000], GameError)
            self.assertEqual(results[1001], [['Synthetic', 42]])
        finally:
            game.close()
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

    def test_binary_score_bytes_are_not_mistaken_for_markup(self):
        # The live failing board began 0b 3c da: bytes.lstrip() removed 0b,
        # leaving '<' and incorrectly identifying an error document.
        for frames in [0x0b3cda, 0x0b7bda, 0x3c0001, 0x7b0001]:
            with self.subTest(frames=frames):
                self.assertEqual(decode_board(encoded([('Synthetic', frames)])), [['Synthetic', frames]])

    def test_error_and_truncated_responses_are_not_empty_boards(self):
        for data in [b'<xml><error>bad</error></xml>\n', b'\x00\x00\x20\n', encoded([('Alpha', 4)])[:-1]]:
            with self.subTest(data=data), self.assertRaises(GameError):
                decode_board(data)

    def test_transient_error_document_retries_without_counting_empty(self):
        game = Game(workers=1)
        game._get = Mock(side_effect=[Mock(status_code=200, content=b'<html>temporary error</html>\n'),
                                      Mock(status_code=200, content=encoded([('Alpha', 42)]))])
        try:
            with patch('nv2updater.game.time.sleep'):
                self.assertEqual(game.board(1000), [['Alpha', 42]])
            self.assertEqual(game._get.call_count, 2)
            self.assertEqual(game.stats['retries'], 1)
        finally:
            game.close()

    def test_persistent_error_document_names_the_pending_level(self):
        game = Game(workers=1)
        game._get = Mock(return_value=Mock(status_code=200, content=b'<html>temporary error</html>\n'))
        try:
            with patch('nv2updater.game.time.sleep'), self.assertRaisesRegex(GameError, 'level 12345'):
                game.board(12345)
            self.assertEqual(game._get.call_count, 4)
        finally:
            game.close()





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

    def test_excluded_name_anywhere_discards_whole_ul_and_preserves_metanet(self):
        for place in (0, 4, 9):
            level_id = 1000 + place
            entries = [[f'Other{i}', 100 - i] for i in range(10)]
            entries[place][0] = ' sWiPeNeT '
            replace_levels(self.db, [Level(level_id, '', 'Author', 'Title')], {level_id: entries}, NOW)
            self.assertIsNone(self.db.execute('SELECT * FROM levels WHERE level_id=?', (level_id,)).fetchone())
            self.assertIn(level_id, excluded_ids(self.db))
        replace_levels(self.db, [Level(1, '', 'Metanet', ''), Level(1050, '', '', '')],
                       {1: [['swipenet', 100]], 1050: [['swipenet2', 100]]}, NOW)
        self.assertEqual(self.db.execute('SELECT level_id FROM levels ORDER BY level_id').fetchall(), [(1,), (1050,)])

    def test_excluded_board_cannot_return_through_replacement_registry_or_retry(self):
        level = Level(1000, '', '', '')
        record_failure(self.db, 1000, GameError('old failure'), NOW)
        replace_levels(self.db, [level], {1000: [['Other', 20], ['swipenet', 10]]}, NOW)
        replace_levels(self.db, [level], {1000: [['Other', 30]]}, NOW)
        register_levels(self.db, [level])
        record_failure(self.db, 1000, GameError('later failure'), NOW)
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM levels').fetchone()[0], 0)
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM failures').fetchone()[0], 0)
        self.assertEqual(excluded_ids(self.db), {1000})

    def test_legacy_cleanup_removes_every_players_contributions_and_shares_exclusions(self):
        self.campaign()
        good = [Level(i, '', '', '') for i in range(1100, 1110)]
        replace_levels(self.db, good, {x.id: [['Stable', 100]] for x in good}, NOW)
        # Simulate boards in an older cloud snapshot written before this rule.
        for i in range(1000, 1010):
            self.db.execute('INSERT INTO levels VALUES (?, ?, ?, ?, ?, ?)',
                (i, '', 'Old author', 'Old title', json.dumps([['Removed', 100], ['SWIPENET', 90]]), NOW.isoformat()))
        export_site(self.db, self.root / 'guard-output', NOW)
        guarded = json.loads((self.root / 'guard-output/user_leaderboards.json').read_text())
        self.assertEqual([p['key'] for p in guarded['players']], ['stable'])
        other = connect(self.root / 'candidate.sqlite')
        try:
            replace_levels(other, [Level(1000, '', '', '')], {1000: [['Old fallback', 1]]}, NOW)
            self.assertEqual(purge_excluded_levels(self.db, other), [True, True])
            self.assertEqual(excluded_ids(self.db), set(range(1000, 1010)))
            self.assertEqual(excluded_ids(other), excluded_ids(self.db))
            self.assertEqual(other.execute('SELECT COUNT(*) FROM levels').fetchone()[0], 0)
            self.assertEqual(purge_excluded_levels(self.db, other), [False, False])
            export_site(self.db, self.root / 'output', NOW)
            payload = json.loads((self.root / 'output/user_leaderboards.json').read_text())
            self.assertEqual(payload['levels'], 10)
            self.assertEqual(payload['players'][0]['boards'], 10)
            self.assertEqual(self.db.execute('SELECT COUNT(*) FROM levels WHERE level_id<1000').fetchone()[0], 600)
        finally:
            other.close()

    def test_full_scan_completes_with_exclusions_and_next_scan_skips_their_boards(self):
        prepare_full(self.db, 1002)
        game = Mock()
        game.iter_boards.side_effect = lambda ids, **kwargs: iter(
            (i, [['Allowed', 100], ['swipenet', 90]] if i == 1001 else [['Allowed', 100]]) for i in ids)
        self.assertTrue(advance_full(self.db, game, time.monotonic() + 10, Mock()))
        validate_full(self.db)
        self.assertIsNone(self.db.execute('SELECT * FROM levels WHERE level_id=1001').fetchone())
        other = connect(self.root / 'next-month.sqlite')
        try:
            prepare_full(other, 1002, previous=self.db)
            game.iter_boards.reset_mock()
            self.assertTrue(advance_full(other, game, time.monotonic() + 10, Mock()))
            self.assertEqual(game.iter_boards.call_args.args[0], [1000, 1002])
            validate_full(other)
            self.assertEqual(excluded_ids(other), {1001})
        finally:
            other.close()

    def test_daily_discovery_keeps_moving_past_highest_excluded_id(self):
        self.campaign()
        replace_levels(self.db, [Level(4000, '', '', '')], {4000: [['swipenet', 100]]}, NOW)
        self.assertEqual(highest_board_id(self.db), 4000)
        self.assertEqual(working_upper_bound(self.db), 4000)
        game = Mock()
        game.iter_boards.side_effect = lambda ids, **kwargs: iter((i, [['Other', 100]]) for i in ids)
        refresh_daily(self.db, game, NOW)
        requested = game.iter_boards.call_args.args[0]
        self.assertIn(4100, requested)
        self.assertNotIn(4000, requested)
        self.assertEqual(highest_board_id(self.db), 4100)
        self.assertIsNone(self.db.execute('SELECT * FROM levels WHERE level_id=4000').fetchone())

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
        game.iter_boards.side_effect = GameError('offline')
        with self.assertRaises(GameError):
            refresh_daily(self.db, game, NOW)
        self.assertEqual(json.loads(self.db.execute('SELECT entries FROM levels').fetchone()[0]), [['Old', 10]])

    def test_empty_campaign_response_does_not_erase_previous_data(self):
        replace_levels(self.db, [Level(1, '', 'Metanet', '')], {1: [['Old', 10]]}, NOW)
        game = Mock()
        replace_levels(self.db, [Level(1000, '', '', '')], {1000: [['Old', 10]]}, NOW)
        game.iter_boards.side_effect = lambda ids, **kwargs: iter((i, []) for i in ids)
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



    def test_download_failure_keeps_successes_and_resumes_only_pending(self):
        levels = [Level(i, NOW.isoformat(), 'M', '') for i in range(1000, 1003)]
        prepare_full(self.db, 1002)
        # An empty but successfully fetched board must not be confused with a
        # level ID whose board has not been downloaded yet.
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


    def test_expired_deadline_preserves_pending_status(self):
        prepare_full(self.db, 1000)
        game = Mock()
        self.assertFalse(advance_full(self.db, game, time.monotonic() - 1, Mock()))
        self.assertNotEqual(get_meta(self.db, 'phase'), 'complete')
        game.iter_boards.assert_not_called()

    def test_pending_registry_rows_cannot_be_published(self):
        self.campaign()
        register_levels(self.db, [Level(1000, NOW.isoformat(), 'M', '')])
        with self.assertRaisesRegex(RuntimeError, 'unfetched'):
            export_site(self.db, self.root / 'output', NOW)

    def test_daily_queries_exact_range_and_rechecks_empty_boards(self):
        replace_levels(self.db, [Level(i, '', '', '') for i in [2500, 3000, 4000]],
            {2500: [], 3000: [['Alpha', 100]], 4000: []}, NOW)
        game = Mock()
        def boards(ids, **kwargs):
            for i in ids:
                yield i, [['New', 200]] if i <= 600 or i in (2500, 3100) else []
        game.iter_boards.side_effect = boards
        refresh_daily(self.db, game, NOW)
        requested = game.iter_boards.call_args.args[0]
        self.assertEqual(requested, [*range(1, 601), *range(2001, 3101)])
        self.assertEqual(highest_board_id(self.db), 3100)
        self.assertEqual(json.loads(self.db.execute('SELECT entries FROM levels WHERE level_id=2500').fetchone()[0]), [['New', 200]])

    def test_conversion_fills_gaps_and_only_reuses_checked_rows_once(self):
        replace_levels(self.db, [Level(1001, '', '', '')], {1001: [['Saved', 10]]}, NOW)
        register_levels(self.db, [Level(1003, '', '', '')])
        prepare_full(self.db, working_upper_bound(self.db), reuse_existing=True)
        game = Mock()
        game.iter_boards.side_effect = lambda ids, **kwargs: iter((i, []) for i in ids)
        self.assertTrue(advance_full(self.db, game, time.monotonic() + 10, Mock()))
        self.assertEqual(game.iter_boards.call_args.args[0], [1000, 1002, 1003])
        validate_full(self.db)
        # A normal next-month scan starts empty and must request all four IDs.
        other = connect(self.root / 'next-month.sqlite')
        try:
            prepare_full(other, 1003)
            game.iter_boards.reset_mock()
            self.assertTrue(advance_full(other, game, time.monotonic() + 10, Mock()))
            self.assertEqual(game.iter_boards.call_args.args[0], [1000, 1001, 1002, 1003])
        finally:
            other.close()

    def test_missing_id_fails_completeness_even_with_no_pending_rows(self):
        prepare_full(self.db, 1001)
        self.db.execute('DELETE FROM levels WHERE level_id=1000')
        self.db.execute("UPDATE levels SET checked_at='synthetic'")
        with self.assertRaisesRegex(RuntimeError, 'missing or unfinished'):
            validate_full(self.db)

    def test_extending_run_preserves_saved_boards_and_adds_pending_ids(self):
        prepare_full(self.db, 1001)
        replace_levels(self.db, [Level(1000, '', '', '')], {1000: [['Saved', 42]]}, NOW)
        extend_full(self.db, 1003)
        self.assertEqual(get_meta(self.db, 'upper_bound'), 1003)
        self.assertEqual(json.loads(self.db.execute('SELECT entries FROM levels WHERE level_id=1000').fetchone()[0]), [['Saved', 42]])
        pending = [r[0] for r in self.db.execute("SELECT level_id FROM levels WHERE checked_at='' ORDER BY level_id")]
        self.assertEqual(pending, [1001, 1002, 1003])
        extend_full(self.db, 1002)
        self.assertEqual(get_meta(self.db, 'upper_bound'), 1003)

    def test_full_scan_skips_failed_id_and_retains_older_board(self):
        replace_levels(self.db, [Level(1000, '', '', '')], {1000: [['Old', 42]]}, NOW)
        candidate = connect(self.root / 'candidate.sqlite')
        game = Mock()
        game.iter_boards.side_effect = lambda ids, **kwargs: iter(
            (i, GameError('unavailable') if i == 1000 else [['New', 50]]) for i in ids)
        try:
            prepare_full(candidate, 1002, previous=self.db)
            self.assertTrue(advance_full(candidate, game, time.monotonic() + 10, Mock()))
            self.assertEqual(game.iter_boards.call_args.args[0], [1000, 1001, 1002])
            self.assertEqual(json.loads(candidate.execute('SELECT entries FROM levels WHERE level_id=1000').fetchone()[0]), [['Old', 42]])
            self.assertEqual(candidate.execute('SELECT level_id FROM failures').fetchall(), [(1000,)])
            validate_full(candidate)
        finally:
            candidate.close()

    def test_daily_retries_old_failed_id_and_clears_record_on_success(self):
        self.campaign()
        replace_levels(self.db, [Level(i, '', '', '') for i in [1000, 3000]],
                       {1000: [['Old', 42]], 3000: [['Highest', 50]]}, NOW)
        record_failure(self.db, 1000, GameError('unavailable'), NOW)
        game = Mock()
        game.iter_boards.side_effect = lambda ids, **kwargs: iter(
            (i, GameError('unavailable') if i == 1000 else [['Synthetic', 60]]) for i in ids)
        refresh_daily(self.db, game, NOW)
        self.assertIn(1000, game.iter_boards.call_args.args[0])
        self.assertEqual(json.loads(self.db.execute('SELECT entries FROM levels WHERE level_id=1000').fetchone()[0]), [['Old', 42]])
        self.assertEqual(self.db.execute('SELECT attempts FROM failures WHERE level_id=1000').fetchone()[0], 2)
        game.iter_boards.side_effect = lambda ids, **kwargs: iter((i, [['Recovered', 70]]) for i in ids)
        refresh_daily(self.db, game, NOW)
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM failures').fetchone()[0], 0)
        self.assertEqual(json.loads(self.db.execute('SELECT entries FROM levels WHERE level_id=1000').fetchone()[0]), [['Recovered', 70]])

    def test_eta_is_reported_on_tenth_progress_line(self):
        output = io.StringIO()
        with patch('nv2updater.scan.time.monotonic', return_value=0):
            progress = Progress('Full progress', 20000)
        with patch('nv2updater.scan.time.monotonic', return_value=100), redirect_stdout(output):
            for level_id in range(10000):
                progress.advance(level_id)
        lines = output.getvalue().splitlines()
        self.assertEqual(len(lines), 10)
        self.assertNotIn('Estimated time remaining', '\n'.join(lines[:9]))
        self.assertIn('Estimated time remaining: 0h 1m 40s', lines[9])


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
    def test_publish_only_rebuilds_cloud_snapshot_without_querying_game_or_marking_daily_fetch(self):
        with fixtures() as directory:
            baseline = Path(directory) / 'synthetic.sqlite'
            db = connect(baseline)
            levels = [Level(i, '', '', '') for i in [*range(1, 601), *range(1000, 1010)]]
            replace_levels(db, levels, {x.id: [['Synthetic', 42]] for x in levels}, NOW)
            replace_levels(db, [Level(i, '', '', '') for i in (2000, 2001)],
                           {i: [['swipenet', 42]] for i in (2000, 2001)}, NOW)
            db.close()
            candidate = Path(directory) / 'candidate.sqlite'
            db = connect(candidate)
            replace_levels(db, [Level(i, '', '', '') for i in (2001, 2002)],
                           {i: [['swipenet', 42]] for i in (2001, 2002)}, NOW)
            db.close()
            manifest = {'schema':1, 'active':{'key':'synthetic'}, 'full':{'key':'candidate'},
                        'history':[], 'state':{'last_daily_date':'2026-11-01','last_snapshot_cleanup_month':'2026-11'}}
            store, publisher, game = Mock(), Mock(), Mock()
            store.manifest.return_value = manifest
            store.save.return_value = manifest
            def download(descriptor, destination):
                if descriptor:
                    shutil.copyfile(baseline if descriptor['key'] == 'synthetic' else candidate, destination)
            store.download.side_effect = download
            publisher.publish.return_value = 'verified-commit'
            env = {'GITHUB_ACTIONS':'true','GITHUB_REPOSITORY':'cfairNv2/nv2-leaderboard-updater',
                   'UPDATER_REPO_TOKEN':'synthetic','R2_ENDPOINT':'https://synthetic.r2.cloudflarestorage.com',
                   'R2_BUCKET':'synthetic','R2_ACCESS_KEY_ID':'synthetic','R2_SECRET_ACCESS_KEY':'synthetic',
                   'SITE_REPOSITORY':'cfairNv2/nv2-metanet-records','SITE_PUBLISH_TOKEN':'synthetic'}
            for private in (False, True):
                with self.subTest(private=private):
                    publisher.publish.reset_mock()
                    output = io.StringIO()
                    repository = Mock(ok=True, json=lambda: {'id': 1447703214, 'private': private})
                    with (
                        redirect_stdout(output),
                        patch.dict('os.environ', env, clear=True),
                        patch('requests.get', return_value=repository),
                        patch('boto3.client'),
                        patch('nv2updater.runner.Storage', return_value=store),
                        patch('nv2updater.runner.Publisher', return_value=publisher),
                        patch('nv2updater.runner.Game', return_value=game),
                        patch('nv2updater.runner.utc_now', return_value=NOW),
                    ):
                        run('publish', 270)
                    publisher.publish.assert_called_once()
                    game.board.assert_not_called()
                    game.iter_boards.assert_not_called()
                    self.assertEqual(store.save.call_args.args[1]['last_daily_date'], '2026-11-01')
                    self.assertEqual(store.save.call_args.args[1]['last_published_commit'], 'verified-commit')
                    lines = output.getvalue().splitlines()
                    count_line = 'swipenet level count: 3'
                    if private:
                        self.assertEqual(lines.count(count_line), 1)
                        self.assertEqual(lines[-1], count_line)
                    else:
                        self.assertFalse(any(line.startswith('swipenet level count:') for line in lines))

    def test_repository_verification_fails_before_accessing_storage(self):
        env = {'GITHUB_ACTIONS': 'true', 'GITHUB_REPOSITORY': 'cfairNv2/nv2-leaderboard-updater',
               'UPDATER_REPO_TOKEN': 'synthetic'}
        cases = [
            (Mock(ok=False), 'Could not verify the updater repository'),
            (Mock(ok=True, json=lambda: {'id': 1, 'private': True}), 'Unexpected updater repository'),
        ]
        for response, error in cases:
            with self.subTest(error=error), patch.dict('os.environ', env, clear=True), \
                    patch('requests.get', return_value=response), patch('boto3.client') as storage:
                with self.assertRaisesRegex(RuntimeError, error):
                    run('preflight', 270)
                storage.assert_not_called()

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

    def test_monthly_scan_starts_only_on_first_or_explicit_full(self):
        state = {'last_full_month': '2026-10'}
        self.assertTrue(full_refresh_due(state, datetime(2026, 11, 1, 9), 'auto'))
        self.assertFalse(full_refresh_due(state, datetime(2026, 11, 2, 9), 'auto'))
        self.assertFalse(full_refresh_due(state, datetime(2026, 11, 1, 9), 'daily'))
        self.assertFalse(full_refresh_due({'last_full_month':'2026-11'}, datetime(2026, 11, 1, 9), 'auto'))
        self.assertTrue(full_refresh_due(state, datetime(2026, 11, 6, 9), 'full'))


if __name__ == '__main__':
    unittest.main()
