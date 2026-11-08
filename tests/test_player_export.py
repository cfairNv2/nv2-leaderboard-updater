import csv
import hashlib
import io
import json
import shutil
import sqlite3
import tempfile
import unittest
from contextlib import closing, redirect_stdout
from datetime import datetime
from pathlib import Path
from unittest.mock import Mock, patch

from nv2updater.database import connect, replace_levels
from nv2updater.game import Level
from nv2updater.player_export import export_player_csv, player_name, run
from nv2updater.storage import Storage


NOW = datetime(2026, 11, 8, 12)


class PlayerExportTests(unittest.TestCase):
    def setUp(self):
        root = Path(__file__).resolve().parents[1] / '.test-tmp'
        root.mkdir(exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=root)
        self.root = Path(self.temp.name)
        self.baseline = self.root / 'synthetic.sqlite'
        self.db = connect(self.baseline)
        self.output = self.root / 'output/player-user-levels.csv'

    def tearDown(self):
        self.db.close()
        self.temp.cleanup()

    def add(self, level_id, names):
        # Deliberately identical scores: only row order may define place.
        replace_levels(self.db, [Level(level_id, '', '', '')],
                       {level_id: [[name, 1234] for name in names]}, NOW)

    def rows(self):
        with self.output.open(encoding='utf-8-sig', newline='') as stream:
            return list(csv.reader(stream))

    def test_exact_two_columns_sorted_ninth_to_zeroth_with_numeric_level_order(self):
        for place in range(10):
            self.add(1000 + place, [f'Other{i}' for i in range(place)] + ['Giant Joe'])
        self.add(483924, [f'Other{i}' for i in range(9)] + ['Giant Joe'])
        self.assertEqual(export_player_csv(self.db, ' Giant Joe ', self.output), 11)
        rows = self.rows()
        self.assertEqual(rows[0], ['Level', 'Place'])
        self.assertEqual(rows[1:3], [['1009', '9th'], ['483924', '9th']])
        self.assertEqual(rows[-4:], [['1003', '3rd'], ['1002', '2nd'], ['1001', '1st'], ['1000', '0th']])
        self.assertTrue(all(len(row) == 2 for row in rows))

    def test_case_insensitive_whole_name_duplicate_level_and_no_minimum_boards(self):
        self.add(1000, ['Other', 'gIaNt JoE', 'Giant Joe'])
        self.add(1001, ['Giant Joe2', 'Not Giant Joe'])
        self.assertEqual(export_player_csv(self.db, 'GIANT JOE', self.output), 1)
        self.assertEqual(self.rows(), [['Level', 'Place'], ['1000', '1st']])

    def test_only_user_levels_and_existing_exclusions_apply(self):
        for level_id in (1, 600, 999, 1000):
            self.add(level_id, ['Giant Joe'])
        self.add(1001, ['Giant Joe', 'swipenet'])
        # A legacy board must also be excluded without modifying the snapshot.
        self.db.execute('INSERT INTO levels VALUES (?, ?, ?, ?, ?, ?)',
                        (1002, '', '', '', json.dumps([['Giant Joe', 1234], ['Swipenet', 1234]]), NOW.isoformat()))
        self.db.commit()
        self.assertEqual(export_player_csv(self.db, 'Giant Joe', self.output), 1)
        self.assertEqual(self.rows(), [['Level', 'Place'], ['1000', '0th']])
        self.assertIsNotNone(self.db.execute('SELECT * FROM levels WHERE level_id=1002').fetchone())

    def test_no_matches_still_exports_header(self):
        self.add(1000, ['Other'])
        self.assertEqual(export_player_csv(self.db, 'Giant Joe', self.output), 0)
        self.assertEqual(self.rows(), [['Level', 'Place']])

    def test_export_accepts_read_only_snapshot_without_changing_database(self):
        self.add(1000, ['Other', 'Giant Joe'])
        before = hashlib.sha256(self.baseline.read_bytes()).hexdigest()
        with closing(sqlite3.connect(self.baseline.resolve().as_uri() + '?mode=ro', uri=True)) as db:
            export_player_csv(db, 'Giant Joe', self.output)
        self.assertEqual(hashlib.sha256(self.baseline.read_bytes()).hexdigest(), before)

    def test_unfinished_baseline_and_invalid_name_are_rejected(self):
        self.db.execute("INSERT INTO levels VALUES (1000, '', '', '', '[]', '')")
        with self.assertRaisesRegex(RuntimeError, 'unfinished'):
            export_player_csv(self.db, 'Giant Joe', self.output)
        for name in ('', '   ', 'Joe\nGiant', 'x' * 129):
            with self.subTest(name=name), self.assertRaises(ValueError):
                player_name(name)

    def test_cloud_export_downloads_active_only_without_writes_or_game_queries(self):
        self.add(1000, ['Other', 'Giant Joe'])
        store, s3 = Mock(spec=Storage), Mock()
        store.manifest.return_value = {'active':{'key':'active-snapshot'}, 'full':{'key':'unfinished-candidate'},
            'state':{'last_daily_date':'2026-11-08', 'last_full_completed_at':'2026-11-05T12:00:00'}}
        store.download.side_effect = lambda descriptor, destination: shutil.copyfile(self.baseline, destination)
        env = {'GITHUB_ACTIONS':'true','GITHUB_REPOSITORY':'cfairNv2/nv2-leaderboard-updater',
               'UPDATER_REPO_TOKEN':'synthetic','R2_ENDPOINT':'https://synthetic.r2.cloudflarestorage.com',
               'R2_BUCKET':'synthetic','R2_ACCESS_KEY_ID':'synthetic','R2_SECRET_ACCESS_KEY':'synthetic'}
        with patch.dict('os.environ', env, clear=True), \
                patch('requests.get', return_value=Mock(ok=True, json=lambda:{'private':True})) as http, \
                patch('boto3.client', return_value=s3), patch('nv2updater.player_export.Storage', return_value=store), \
                patch('nv2updater.game.Game.board') as game_request, redirect_stdout(io.StringIO()):
            self.assertEqual(run('Giant Joe', self.output), 1)
        store.download.assert_called_once()
        self.assertEqual(store.download.call_args.args[0], {'key':'active-snapshot'})
        store.save.assert_not_called()
        store.cleanup_orphans.assert_not_called()
        s3.put_object.assert_not_called()
        s3.upload_file.assert_not_called()
        s3.delete_object.assert_not_called()
        game_request.assert_not_called()
        http.assert_called_once()
        self.assertEqual(http.call_args.args[0], 'https://api.github.com/repos/cfairNv2/nv2-leaderboard-updater')

    def test_live_export_refuses_to_download_cloud_data_to_laptop(self):
        with patch.dict('os.environ', {'GITHUB_ACTIONS':'false'}, clear=True), self.assertRaisesRegex(RuntimeError, 'private GitHub Actions'):
            run('Giant Joe', self.output)


if __name__ == '__main__':
    unittest.main()
