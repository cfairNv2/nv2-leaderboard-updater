import csv
import hashlib
import io
import json
import shutil
import sqlite3
import tempfile
import unittest
from contextlib import closing, nullcontext, redirect_stdout
from datetime import datetime
from pathlib import Path
from unittest.mock import Mock, patch

from nv2updater.database import connect, record_failure, replace_levels
from nv2updater.empty_export import PublishedLevelVerifier, empty_level_candidates, export_empty_csv, level_data_exists
from nv2updater.empty_export_workflow import candidate_partition, merge_parts, plan_export
from nv2updater.game import GameError, GamePause, Level
from nv2updater.player_export import run
from nv2updater.storage import Storage


NOW = datetime(2026, 11, 17, 12)


class EmptyExportTests(unittest.TestCase):
    def setUp(self):
        root = Path(__file__).resolve().parents[1] / '.test-tmp'
        root.mkdir(exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=root)
        self.root = Path(self.temp.name)
        self.baseline = self.root / 'synthetic.sqlite'
        self.db = connect(self.baseline)
        self.output = self.root / 'empty-0th-levels.csv'

    def tearDown(self):
        self.db.close()
        self.temp.cleanup()

    def add(self, level_id, entries=None):
        replace_levels(self.db, [Level(level_id, '', '', '')], {level_id:entries or []}, NOW)

    def test_real_level_data_is_required_and_error_documents_are_not_empty_levels(self):
        self.assertTrue(level_data_exists('%Test#' + '00' * 713 + '#'))
        self.assertFalse(level_data_exists('%#00#'))
        for value in ('', '<html>error</html>', '%Test#0000#', '%Test#' + 'zz' * 713 + '#'):
            with self.subTest(value=value[:30]), self.assertRaises(GameError):
                level_data_exists(value)

    def test_candidates_exclude_occupied_campaign_failed_and_shadowbanned_levels(self):
        for i in (1, 600, 999, 1000, 1001):
            self.add(i)
        self.add(1002, [['Other', 100]])
        self.add(1003, [['swipenet', 100]])
        record_failure(self.db, 1004, GameError('offline'), NOW)
        self.db.commit()
        self.assertEqual(empty_level_candidates(self.db), [1000, 1001])

    def test_only_verified_levels_are_written_once_in_numeric_order_read_only(self):
        for i in (1000, 1001, 1002):
            self.add(i)
        before = hashlib.sha256(self.baseline.read_bytes()).hexdigest()
        verifier = Mock()
        verifier.iter_empty_published.return_value = iter([(1002,True),(1000,True),(1001,False)])
        with closing(sqlite3.connect(self.baseline.resolve().as_uri() + '?mode=ro', uri=True)) as db:
            self.assertEqual(export_empty_csv(db,self.output,verifier),2)
        self.assertEqual(hashlib.sha256(self.baseline.read_bytes()).hexdigest(),before)
        with self.output.open(encoding='utf-8-sig',newline='') as stream:
            self.assertEqual(list(csv.reader(stream)),[['Level'],['1000'],['1002']])

    def test_incomplete_checks_or_unknown_response_fail_without_a_partial_csv(self):
        self.add(1000)
        self.add(1001)
        for result in ([(1000,True)],[(1000,True),(1000,True)],[(999999,True)]):
            verifier = Mock()
            verifier.iter_empty_published.return_value = iter(result)
            with self.assertRaises(RuntimeError):
                export_empty_csv(self.db,self.output,verifier)
            self.assertFalse(self.output.exists())

    def test_bad_live_responses_are_omitted_without_losing_verified_levels(self):
        for level_id in range(1000, 1004):
            self.add(level_id)
        verifier = PublishedLevelVerifier(workers=1)
        verifier.exists = Mock(side_effect=[GameError('Incomplete level data'), True, True, False])
        verifier.board = Mock(side_effect=[GameError('Invalid leaderboard'), []])
        try:
            with redirect_stdout(io.StringIO()) as log:
                self.assertEqual(export_empty_csv(self.db, self.output, verifier), 1)
        finally:
            verifier.close()
        self.assertEqual(self.output.read_text(encoding='utf-8-sig'), 'Level\n1002\n')
        self.assertIn('2 candidate levels could not be verified', log.getvalue())

    def test_prolonged_pause_stops_verification(self):
        self.add(1000)
        verifier = PublishedLevelVerifier(workers=1)
        verifier.exists = Mock(side_effect=GamePause('Try again later'))
        try:
            with self.assertRaises(GamePause):
                export_empty_csv(self.db, self.output, verifier)
        finally:
            verifier.close()
        self.assertFalse(self.output.exists())

    def test_plan_skips_occupied_levels_and_merge_requires_every_partition(self):
        for level_id in (1000, 1002, 1003):
            self.add(level_id)
        self.add(1001, [['Player', 80]])
        record_failure(self.db, 1004, GameError('offline'), NOW)
        candidate_file = self.root / 'candidates.json'
        with patch('nv2updater.empty_export_workflow.open_active_snapshot', return_value=nullcontext(self.db)), \
                patch('nv2updater.empty_export_workflow.CANDIDATES_PER_SHARD', 2):
            plan = plan_export(10, candidate_file)
        candidates = json.loads(candidate_file.read_text(encoding='utf-8'))
        self.assertEqual(candidates, [1000, 1002, 1003])
        self.assertEqual((plan['total'], plan['occupied'], plan['parallelism'], plan['request_rate']),
                         (5, 1, 2, 5))
        self.assertEqual(candidate_partition(candidates, plan, 0), [1000, 1003])
        self.assertEqual(candidate_partition(candidates, plan, 1), [1002])
        with self.assertRaisesRegex(RuntimeError, 'Missing'):
            merge_parts(plan, self.root, self.output)
        for index, part in enumerate(({'checked': 2, 'matches': [1003], 'unverified': 1},
                                      {'checked': 1, 'matches': [1002], 'unverified': 0})):
            (self.root / f'shard-{index}.json').write_text(json.dumps(part), encoding='utf-8')
        self.assertEqual(merge_parts(plan, self.root, self.output), (2, 1))
        self.assertEqual(self.output.read_text(encoding='utf-8-sig'), 'Level\n1002\n1003\n')

    def test_pending_baseline_is_rejected(self):
        self.db.execute("INSERT INTO levels VALUES (1000,'','','','[]','')")
        with self.assertRaisesRegex(RuntimeError,'unfinished'):
            empty_level_candidates(self.db)

    def test_fresh_leaderboards_exclude_new_completions_and_nonexistent_ids(self):
        verifier = PublishedLevelVerifier(workers=1)
        verifier.exists = Mock(side_effect=lambda i:i!=1002)
        verifier.board = Mock(side_effect=[[],[['New finisher',100]]])
        try:
            self.assertEqual(list(verifier.iter_empty_published([1000,1001,1002])),
                             [(1000,True),(1001,False),(1002,False)])
            self.assertEqual(verifier.board.call_count,2)
        finally:
            verifier.close()

    def test_verification_retries_invalid_html_instead_of_treating_it_as_nonexistent(self):
        verifier = PublishedLevelVerifier(workers=1)
        verifier._get = Mock(return_value=Mock(status_code=200,text='<html>temporary error</html>'))
        verifier._backoff = Mock()
        try:
            with self.assertRaises(GameError):
                verifier.exists(1000)
            self.assertEqual(verifier._get.call_count,4)
            verifier._get.return_value = Mock(status_code=404)
            with self.assertRaises(GameError):
                verifier.exists(1000)
            verifier._get.return_value = Mock(status_code=200,text='%#00#')
            self.assertFalse(verifier.exists(1000))
        finally:
            verifier.close()

    def test_empty_mode_needs_no_username_and_never_writes_to_cloud(self):
        self.add(1000)
        store = Mock(spec=Storage)
        store.manifest.return_value = {'active':{'key':'active'},'state':{}}
        store.download.side_effect = lambda descriptor,destination: shutil.copyfile(self.baseline,destination)
        verifier = Mock()
        verifier.iter_empty_published.return_value = iter([(1000,True)])
        env = {'GITHUB_ACTIONS':'true','GITHUB_REPOSITORY':'cfairNv2/nv2-leaderboard-updater',
               'UPDATER_REPO_TOKEN':'synthetic','R2_ENDPOINT':'https://synthetic.r2.cloudflarestorage.com',
               'R2_BUCKET':'synthetic','R2_ACCESS_KEY_ID':'synthetic','R2_SECRET_ACCESS_KEY':'synthetic'}
        with patch.dict('os.environ',env,clear=True), patch('requests.get',return_value=Mock(ok=True,json=lambda:{'private':True})), \
                patch('boto3.client'), patch('nv2updater.player_export.Storage',return_value=store), \
                patch('nv2updater.empty_export.PublishedLevelVerifier',return_value=verifier), redirect_stdout(io.StringIO()):
            self.assertEqual(run('',self.output,'empty-0ths'),1)
        verifier.iter_empty_published.assert_called_once_with([1000])
        verifier.close.assert_called_once()
        store.save.assert_not_called()
        store.cleanup_orphans.assert_not_called()


if __name__ == '__main__':
    unittest.main()
