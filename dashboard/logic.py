"""Small, pure helpers shared by the dashboard and its checks."""
from pathlib import Path
import hashlib
import json
import os
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent
EXPORT_FILES = ('manifest.json', 'predictions.parquet')
REQUIRED_COLUMNS = {
    'pair_id', 'EPISODE_ID', 'group_id', 'county_fips', 'state', 'county_name',
    'year', 'ep_start_utc', 'ep_end_utc', 'event_types', 'label_a', 'score',
    'predicted_large_outage', 'predicted_recovery_hours', 'actual_recovery_hours',
    'recovery_status', 'n_outage_events', 'peak_customers_out', 'peak_pct_out',
}
REQUIRED_METADATA = {
    'rows', 'threshold', 'tp', 'fp', 'fn', 'tn', 'observed_recovery_test_rows',
    'classification', 'recovery', 'exact_auc', 'source_classification',
    'source_recovery', 'source_commit', 'source_bucket', 'model_run',
    'spark_version', 'exported_at', 'preprocessing', 'caveats',
}


def data_directory(folder=None):
    """Resolve an explicit directory, environment override, or installed export."""
    value = folder if folder is not None else os.environ.get('STORM_DASHBOARD_DATA')
    if value:
        return Path(value).expanduser().resolve()
    local = ROOT / 'data'
    hosted = ROOT / 'hosted_export'
    if any((local / name).exists() for name in EXPORT_FILES):
        return local.resolve()
    if all((hosted / name).is_file() for name in EXPORT_FILES):
        return hosted.resolve()
    return local.resolve()


def export_stamp(folder):
    """Invalidate the Streamlit cache when either export file changes."""
    folder = Path(folder)
    return tuple(
        (name, (folder / name).stat().st_mtime_ns, (folder / name).stat().st_size)
        for name in EXPORT_FILES
    )


def file_sha256(path):
    with Path(path).open('rb') as source:
        return hashlib.file_digest(source, 'sha256').hexdigest()


def load_export(folder):
    """Reject inconsistent exports; never substitute synthetic runtime data."""
    folder = data_directory(folder)
    missing = [name for name in EXPORT_FILES if not (folder / name).is_file()]
    if missing:
        raise FileNotFoundError('Missing prediction export: ' + ', '.join(missing))
    manifest = json.loads((folder / 'manifest.json').read_text(encoding='utf-8'))
    if not isinstance(manifest, dict) or REQUIRED_METADATA - manifest.keys():
        raise ValueError('Manifest is incomplete; obtain the paired export files.')
    sections = {
        'classification': {'pr_auc', 'roc_auc', 'precision', 'recall', 'f1'},
        'source_classification': {'pr_auc', 'roc_auc', 'precision', 'recall', 'f1'},
        'recovery': {'mae_hours', 'median_ae_hours', 'rmse_log', 'r2_log'},
        'source_recovery': {'mae_hours', 'median_ae_hours', 'rmse_log', 'r2_log'},
        'exact_auc': {'pr_auc', 'roc_auc'},
    }
    for name, fields in sections.items():
        section = manifest[name]
        if not isinstance(section, dict) or fields - section.keys():
            raise ValueError(f'Manifest metric section is incomplete: {name}')
        if not all(isinstance(section[key], (float, int)) and np.isfinite(section[key]) for key in fields):
            raise ValueError(f'Manifest metric section contains non-finite numbers: {name}')
    if not isinstance(manifest['caveats'], list):
        raise ValueError('Manifest caveats must be a list.')
    if 'data_sha256' in manifest:
        if file_sha256(folder / 'predictions.parquet') != manifest['data_sha256']:
            raise ValueError('Prediction file checksum does not match its manifest.')
    df = pd.read_parquet(folder / 'predictions.parquet')
    missing_columns = REQUIRED_COLUMNS - set(df.columns)
    if missing_columns:
        raise ValueError('Prediction export is missing columns: ' + ', '.join(sorted(missing_columns)))
    if df.empty or len(df) != manifest['rows'] or df.pair_id.isna().any() or df.pair_id.duplicated().any():
        raise ValueError('Prediction export has a different row count or duplicate pair IDs.')
    if df.label_a.isna().any() or not df.label_a.isin([0, 1]).all():
        raise ValueError('Observed classification labels must be zero or one.')
    if df.predicted_large_outage.isna().any() or not df.predicted_large_outage.isin([True, False]).all():
        raise ValueError('Alert flags must be boolean values.')
    df['predicted_large_outage'] = df.predicted_large_outage.astype(bool)
    threshold = float(manifest['threshold'])
    if not np.isfinite(threshold) or not 0 <= threshold <= 1:
        raise ValueError('Alert threshold must be finite and between zero and one.')
    if not pd.api.types.is_numeric_dtype(df.score) or not df.score.between(0, 1).all():
        raise ValueError('Invalid model score.')
    fips = df.county_fips.astype('string')
    if not fips.str.fullmatch(r'\d{1,5}', na=False).all():
        raise ValueError('County FIPS must contain one to five digits, with no missing values.')
    df['county_fips'] = fips.str.zfill(5)
    df['state'] = df.state.fillna('Unknown')
    df['county_name'] = df.county_name.fillna(df.county_fips)
    df['county_display'] = df.county_name + ' (' + df.county_fips + ')'
    df['ep_start_utc'] = pd.to_datetime(df.ep_start_utc, utc=True)
    df['ep_end_utc'] = pd.to_datetime(df.ep_end_utc, utc=True)
    if df.ep_start_utc.isna().any() or df.ep_end_utc.isna().any() or (df.ep_end_utc < df.ep_start_utc).any():
        raise ValueError('Storm timestamps must be recorded and ordered.')
    df['actual_large_outage'] = df.label_a.eq(1)
    df['outcome'] = np.select(
        [df.predicted_large_outage & df.actual_large_outage,
         df.predicted_large_outage & ~df.actual_large_outage,
         ~df.predicted_large_outage & df.actual_large_outage],
        ['Correct alert', 'False alert', 'Missed large outage'], default='Correct negative')
    expected = classification_counts(df)
    for name in ('tp', 'fp', 'fn', 'tn'):
        if expected[name] != manifest[name]:
            raise ValueError(f'Confusion count mismatch: {name}')
    for name in ('precision', 'recall', 'f1'):
        if not np.isclose(expected[name], manifest['classification'][name], rtol=0, atol=1e-10):
            raise ValueError(f'Classification metric mismatch: {name}')
    if not np.array_equal(df.predicted_large_outage, df.score.ge(manifest['threshold'])):
        raise ValueError('Alert flags do not match the recorded validation threshold.')
    if df.recovery_status.isna().any() or not df.recovery_status.isin({'observed', 'not_observed', 'no_matched_outage'}).all():
        raise ValueError('Unknown recovery status.')
    observed = df.recovery_status.eq('observed')
    if observed.sum() != manifest['observed_recovery_test_rows']:
        raise ValueError('Observed recovery population changed.')
    if df.loc[~observed, 'actual_recovery_hours'].notna().any():
        raise ValueError('An unknown recovery endpoint was assigned an observed duration.')
    actual = df.loc[observed, 'actual_recovery_hours']
    predicted = df.predicted_recovery_hours
    if not np.isfinite(actual).all() or not actual.ge(0).all():
        raise ValueError('Observed recovery durations must be finite and nonnegative.')
    if not np.isfinite(predicted).all() or not predicted.ge(0).all():
        raise ValueError('Predicted recovery durations must be finite and nonnegative.')
    return df, manifest


def classification_counts(df):
    y = df.label_a.eq(1)
    p = df.predicted_large_outage.astype(bool)
    tp, fp, fn, tn = (int((p & y).sum()), int((p & ~y).sum()),
                       int((~p & y).sum()), int((~p & ~y).sum()))
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    return dict(tp=tp, fp=fp, fn=fn, tn=tn, precision=precision, recall=recall,
                f1=2 * precision * recall / (precision + recall) if precision + recall else 0.0)


def precision_recall_points(df):
    # Group score ties together; display curve only, official PR-AUC is Spark's metric.
    grouped = df.groupby('score', sort=True).label_a.agg(['sum', 'count']).sort_index(ascending=False)
    tp = grouped['sum'].cumsum()
    positives = grouped['sum'].sum()
    recall = tp / positives if positives else tp * 0.0
    precision = tp / grouped['count'].cumsum()
    return pd.DataFrame({'Recall': recall, 'Precision': precision, 'Score cutoff': grouped.index})


def recovery_text(row):
    if row['recovery_status'] == 'no_matched_outage':
        return 'Not applicable', 'No matched outage in the historical record.'
    if row['recovery_status'] != 'observed':
        return 'Not observed', 'A reliable recovery endpoint was not recorded; this is not zero hours.'
    return f"{row['actual_recovery_hours']:.1f} hours", 'Observed peak-to-10% recovery measure.'


def default_case(df):
    candidates = df.loc[df.actual_large_outage & df.predicted_large_outage & df.recovery_status.eq('observed')]
    if candidates.empty:
        candidates = df
    return candidates.sort_values(['score', 'pair_id'], ascending=[False, True]).iloc[0]
