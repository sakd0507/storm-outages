"""Validate real export, key interpretations, and interactive Streamlit paths.
Run from repo root: .venv-dashboard/Scripts/python -m unittest discover -s dashboard -p test_dashboard.py
"""
from pathlib import Path
import unittest
import pandas as pd
import numpy as np
from logic import load_export, classification_counts, recovery_text, default_case, data_directory
from scaling import scale_out

ROOT = Path(__file__).resolve().parent
DATA = data_directory()
HAS_EXPORT = all((DATA / name).is_file() for name in ('manifest.json', 'predictions.parquet'))


@unittest.skipUnless(HAS_EXPORT, 'Real export not installed; see dashboard/README.md.')
class DashboardDataTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.df, cls.meta = load_export(DATA)

    def test_real_population_and_metric_reproduction(self):
        d, m = self.df, self.meta
        self.assertEqual(len(d), 35052)
        self.assertEqual(int(d.label_a.sum()), 3838)
        self.assertEqual(m['model_run'], 'no_episode')
        self.assertTrue(d.county_fips.str.fullmatch(r'\d{5}').all())
        self.assertTrue(d.ep_start_utc.notna().all())
        self.assertTrue(d.event_types.str.len().gt(0).all())
        self.assertLess(d.state.eq('Unknown').mean(), .05)
        self.assertLess(d.county_name.eq(d.county_fips).mean(), .05)
        for key in ('precision', 'recall', 'f1'):
            self.assertAlmostEqual(classification_counts(d)[key], m['classification'][key], places=12)
        for key in ('pr_auc', 'roc_auc'):
            self.assertLess(abs(m['exact_auc'][key] - m['source_classification'][key]), .00006)
        observed = d.loc[d.recovery_status.eq('observed')]
        self.assertEqual(len(observed), 7593)
        error = (observed.predicted_recovery_hours - observed.actual_recovery_hours).abs()
        self.assertAlmostEqual(error.mean(), m['recovery']['mae_hours'], places=8)
        self.assertTrue(np.isfinite(d.predicted_recovery_hours).all())
        self.assertTrue(d.predicted_recovery_hours.ge(0).all())

    def test_unknown_recovery_is_never_zero_or_observed(self):
        for status in ('not_observed', 'no_matched_outage'):
            subset = self.df.loc[self.df.recovery_status.eq(status)]
            self.assertGreater(len(subset), 0)
            self.assertTrue(subset.actual_recovery_hours.isna().all())
            label, _ = recovery_text(subset.iloc[0])
            self.assertEqual(label, 'Not observed' if status == 'not_observed' else 'Not applicable')

    def test_default_is_a_real_case_with_observed_outcome(self):
        row = default_case(self.df)
        self.assertTrue(row.predicted_large_outage)
        self.assertTrue(row.actual_large_outage)
        self.assertEqual(row.recovery_status, 'observed')

    def test_scaling_comparisons_keep_same_workload(self):
        table = scale_out()
        for _, part in table.groupby('Workload'):
            self.assertEqual(part['Timing boundary'].nunique(), 1)
            self.assertEqual(part.Data.nunique(), 1)
            self.assertEqual(part.iloc[0].Workers, 2)
            self.assertAlmostEqual(part.iloc[0].Speedup, 1)
        a = table.loc[table.Workload.eq('Task A · Large-outage GBT')].iloc[-1]
        self.assertLess(a.Speedup, 1.01)  # Don't imply meaningful model scale-out.

    def test_county_csv_roundtrip_preserves_cases_and_unknown_endpoints(self):
        from io import StringIO
        seed=default_case(self.df)
        cases=self.df.loc[self.df.county_fips.eq(seed.county_fips) & self.df.year.eq(seed.year)]
        exported=pd.read_csv(StringIO(cases.drop(columns=['county_display']).to_csv(index=False)),dtype={'county_fips':str})
        self.assertEqual(exported.pair_id.tolist(),cases.pair_id.tolist())
        self.assertEqual(exported.county_fips.tolist(),cases.county_fips.tolist())
        self.assertEqual(exported.actual_recovery_hours.isna().sum(),cases.actual_recovery_hours.isna().sum())


@unittest.skipUnless(HAS_EXPORT, 'Real export not installed; see dashboard/README.md.')
class DashboardUITests(unittest.TestCase):
    def test_load_and_change_location_and_scaling_workload(self):
        from streamlit.testing.v1 import AppTest
        app = AppTest.from_file(str(ROOT / 'app.py'), default_timeout=45).run()
        self.assertEqual(len(app.exception), 0, str(app.exception))
        self.assertEqual(len(app.error), 0, str(app.error))
        self.assertGreater(len(app.metric), 12)
        # Exercise dependent filters rather than checking only the default view.
        state = next(x for x in app.selectbox if x.label == 'State')
        alternative = next(x for x in state.options if x != state.value)
        state.select(alternative).run()
        self.assertEqual(len(app.exception), 0, str(app.exception))
        scale = next(x for x in app.selectbox if x.label == 'Scale-out workload')
        scale.select('Task A · Large-outage GBT').run()
        self.assertEqual(len(app.exception), 0, str(app.exception))


if __name__ == '__main__':
    unittest.main()
