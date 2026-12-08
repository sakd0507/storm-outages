"""Offline boundary checks; generated fixtures are for tests only, never UI data."""

import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import zipfile

import numpy as np
import pandas as pd

from export_predictions import SNAPSHOT_DIRECTORIES, parse_export_args, threshold_on_validation
from logic import (
    classification_counts, data_directory, export_stamp, file_sha256,
    load_export, precision_recall_points,
)
from package_dashboard import build_package
from scaling import scale_out

ROOT = Path(__file__).resolve().parent


def write_fixture(folder):
    """Four cases exercise all confusion outcomes and recovery statuses."""
    df = pd.DataFrame({
        'pair_id': ['a', 'b', 'c', 'd'], 'EPISODE_ID': [1, 2, 3, 4],
        'group_id': ['1', '2', '3', '4'], 'county_fips': ['1001'] * 4,
        'state': ['AL'] * 4, 'county_name': ['Test county'] * 4, 'year': [2020] * 4,
        'ep_start_utc': ['2020-01-01T00:00:00Z'] * 4,
        'ep_end_utc': ['2020-01-01T01:00:00Z'] * 4, 'event_types': ['Test only'] * 4,
        'label_a': [1, 0, 1, 0], 'score': [.9, .7, .4, .1],
        'predicted_large_outage': [True, True, False, False],
        'predicted_recovery_hours': [3., 2., 8., 1.],
        'actual_recovery_hours': [4., np.nan, 6., np.nan],
        'recovery_status': ['observed', 'not_observed', 'observed', 'no_matched_outage'],
        'n_outage_events': [1, 1, 1, 0], 'peak_customers_out': [100, 20, 100, 0],
        'peak_pct_out': [.1, .02, .1, 0.],
    })
    counts = classification_counts(df)
    metrics = dict(pr_auc=.5, roc_auc=.5, **{k: counts[k] for k in ('precision', 'recall', 'f1')})
    recovery = dict(mae_hours=1.5, median_ae_hours=1.5, rmse_log=.2, r2_log=.1)
    manifest = dict(
        rows=4, threshold=.5, observed_recovery_test_rows=2,
        classification=metrics, recovery=recovery, exact_auc=dict(pr_auc=.5, roc_auc=.5),
        source_classification=metrics, source_recovery=recovery,
        source_commit='test-fixture-only', source_bucket='test-fixture-only',
        model_run='test-fixture-only', spark_version='not-used',
        exported_at='2020-01-01T00:00:00Z', preprocessing='test-only', caveats=['Test only'],
        **{k: counts[k] for k in ('tp', 'fp', 'fn', 'tn')},
    )
    df.to_parquet(folder / 'predictions.parquet', index=False)
    (folder / 'manifest.json').write_text(json.dumps(manifest), encoding='utf-8')
    return df, manifest


class ExportValidationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.folder = Path(self.temp.name)
        self.df, self.meta = write_fixture(self.folder)

    def test_valid_export_preserves_fips_and_unknown_recovery(self):
        df, _ = load_export(self.folder)
        self.assertEqual(df.county_fips.tolist(), ['01001'] * 4)
        self.assertEqual(set(df.outcome), {'Correct alert', 'False alert', 'Missed large outage', 'Correct negative'})
        self.assertTrue(df.loc[df.recovery_status.ne('observed'), 'actual_recovery_hours'].isna().all())

    def test_missing_export_files_have_actionable_error(self):
        (self.folder / 'predictions.parquet').unlink()
        with self.assertRaisesRegex(FileNotFoundError, 'predictions.parquet'):
            load_export(self.folder)

    def test_invalid_manifest_and_schema_are_rejected(self):
        (self.folder / 'manifest.json').write_text('{}', encoding='utf-8')
        with self.assertRaisesRegex(ValueError, 'Manifest'):
            load_export(self.folder)
        write_fixture(self.folder)
        self.df.drop(columns='score').to_parquet(self.folder / 'predictions.parquet')
        with self.assertRaisesRegex(ValueError, 'missing columns: score'):
            load_export(self.folder)

    def test_corrupt_checksum_is_rejected(self):
        self.meta['data_sha256'] = 'wrong'
        (self.folder / 'manifest.json').write_text(json.dumps(self.meta), encoding='utf-8')
        with self.assertRaisesRegex(ValueError, 'checksum'):
            load_export(self.folder)

    def test_incomplete_and_nonfinite_metric_sections_are_rejected(self):
        for invalid in ({}, {'pr_auc': float('nan'), 'roc_auc': .5}):
            with self.subTest(section=invalid):
                self.meta['exact_auc'] = invalid
                (self.folder / 'manifest.json').write_text(json.dumps(self.meta), encoding='utf-8')
                with self.assertRaisesRegex(ValueError, 'metric section'):
                    load_export(self.folder)

    def test_duplicate_ids_and_invalid_values_are_rejected(self):
        for column, value in [('pair_id', 'b'), ('score', np.nan), ('label_a', 2),
                              ('county_fips', 'bad'), ('recovery_status', 'invalid'),
                              ('actual_recovery_hours', np.nan), ('predicted_recovery_hours', -1.)]:
            with self.subTest(column=column):
                df = self.df.copy()
                df.loc[0, column] = value
                df.to_parquet(self.folder / 'predictions.parquet', index=False)
                with self.assertRaises(ValueError):
                    load_export(self.folder)

    def test_false_alert_flag_and_stale_metrics_are_rejected(self):
        self.df.loc[0, 'predicted_large_outage'] = False
        self.df.to_parquet(self.folder / 'predictions.parquet', index=False)
        with self.assertRaises(ValueError):
            load_export(self.folder)
        write_fixture(self.folder)
        self.meta['classification']['precision'] = .99
        (self.folder / 'manifest.json').write_text(json.dumps(self.meta), encoding='utf-8')
        with self.assertRaisesRegex(ValueError, 'metric mismatch'):
            load_export(self.folder)

    def test_unknown_endpoint_cannot_be_filled_with_zero(self):
        self.df.loc[1, 'actual_recovery_hours'] = 0.
        self.df.to_parquet(self.folder / 'predictions.parquet', index=False)
        with self.assertRaisesRegex(ValueError, 'unknown recovery'):
            load_export(self.folder)

    def test_cache_stamp_tracks_both_files(self):
        before = export_stamp(self.folder)
        path = self.folder / 'predictions.parquet'
        stat = path.stat()
        os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns + 1_000_000_000))
        after = export_stamp(self.folder)
        self.assertEqual(before[0], after[0])
        self.assertNotEqual(before[1], after[1])

    def test_environment_selects_external_export(self):
        with patch.dict(os.environ, {'STORM_DASHBOARD_DATA': str(self.folder)}):
            self.assertEqual(data_directory(), self.folder.resolve())

    def test_hosted_export_is_used_when_no_local_export_is_installed(self):
        with patch('logic.ROOT', self.folder), patch.dict(os.environ, {'STORM_DASHBOARD_DATA': ''}):
            hosted = self.folder / 'hosted_export'
            hosted.mkdir()
            write_fixture(hosted)
            self.assertEqual(data_directory(), hosted)
            local = self.folder / 'data'
            local.mkdir()
            (local / 'manifest.json').write_text('{}', encoding='utf-8')
            self.assertEqual(data_directory(), local)

    def test_explicit_data_path_does_not_silently_fall_back_to_hosted_export(self):
        with patch('logic.ROOT', self.folder), patch.dict(os.environ, {'STORM_DASHBOARD_DATA': str(self.folder / 'missing')}):
            hosted = self.folder / 'hosted_export'
            hosted.mkdir()
            write_fixture(hosted)
            self.assertEqual(data_directory(), self.folder / 'missing')


class StatisticalHelperTests(unittest.TestCase):
    def test_precision_recall_groups_tied_scores(self):
        frame = pd.DataFrame({'score': [.9, .9, .2], 'label_a': [1, 0, 1]})
        result = precision_recall_points(frame)
        self.assertEqual(len(result), 2)
        self.assertEqual(result.Recall.tolist(), [.5, 1.])
        np.testing.assert_allclose(result.Precision, [.5, 2 / 3])

    def test_no_positive_labels_produce_finite_curve(self):
        result = precision_recall_points(pd.DataFrame({'score': [.9, .2], 'label_a': [0, 0]}))
        self.assertTrue(np.isfinite(result[['Recall', 'Precision']]).all().all())

    def test_validation_cutoff_keeps_tied_scores_together(self):
        self.assertEqual(threshold_on_validation([(.9, 1), (.9, 0), (.2, 1)]), .2)

    def test_scaling_compares_identical_workloads(self):
        for _, group in scale_out().groupby('Workload'):
            self.assertEqual(group['Timing boundary'].nunique(), 1)
            self.assertEqual(group.Data.nunique(), 1)
            np.testing.assert_allclose(group.Efficiency, group.Speedup / (group.Workers / 2))


class PortabilityTests(unittest.TestCase):
    def test_missing_data_shows_setup_without_crashing(self):
        from streamlit.testing.v1 import AppTest
        with tempfile.TemporaryDirectory() as folder:
            with patch.dict(os.environ, {'STORM_DASHBOARD_DATA': folder}):
                app = AppTest.from_file(str(ROOT / 'app.py')).run()
                self.assertEqual(len(app.exception), 0)
                self.assertEqual(len(app.metric), 0)
                self.assertIn('README.md', app.info[0].value)

    def test_package_is_allowlisted_and_does_not_mutate_input(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            data = root / 'data'
            data.mkdir()
            write_fixture(data)
            (data / 'credentials.json').write_text('TEST SENTINEL', encoding='utf-8')
            before = (data / 'manifest.json').read_bytes()
            destination = root / 'demo.zip'
            count, _ = build_package(data, destination)
            self.assertEqual(count, 4)
            self.assertEqual((data / 'manifest.json').read_bytes(), before)
            with zipfile.ZipFile(destination) as archive:
                self.assertFalse(any('credentials' in name or 'VERIFICATION' in name for name in archive.namelist()))
                manifest = json.loads(archive.read('Storm_Impact_Dashboard/dashboard/data/manifest.json'))
                self.assertEqual(manifest['data_sha256'], file_sha256(data / 'predictions.parquet'))
                self.assertIsNone(archive.testzip())
            digest = file_sha256(destination)
            with self.assertRaises(FileExistsError):
                build_package(data, destination)
            self.assertEqual(file_sha256(destination), digest)

    def test_exporter_validates_paths_without_spark(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            for name in SNAPSHOT_DIRECTORIES:
                (root / 'snapshot' / name).mkdir(parents=True)
            args = ['--snapshot', str(root / 'snapshot'), '--out', str(root / 'new')]
            self.assertEqual(parse_export_args(args), (root / 'snapshot', root / 'new'))
            self.assertFalse((root / 'new').exists())
            with patch('sys.stderr'):
                with self.assertRaises(SystemExit):
                    parse_export_args(['--snapshot', str(root / 'snapshot'), '--out', str(root / 'snapshot' / 'new')])
                with self.assertRaises(SystemExit):
                    parse_export_args(['--snapshot', str(root / 'missing'), '--out', str(root / 'new')])


if __name__ == '__main__':
    unittest.main()
