# Dashboard export format

The app reads two paired files from `dashboard/data/`, or the directory selected
with `STORM_DASHBOARD_DATA`. Both files are generated from held-out historical
predictions. Local exports are excluded from Git and distributed in the team demo ZIP.
The hosting branch explicitly bundles only a derived final-test export in
`dashboard/hosted_export/` so a hosted server can start without private bucket
access. The loader uses that snapshot when no local export is installed.

## predictions.parquet

Each row represents one held-out storm episode and county case. `pair_id` must
be unique. The loader requires these fields:

| Fields | Meaning |
| --- | --- |
| `pair_id`, `EPISODE_ID`, `group_id` | Case, NOAA episode and grouped split identifiers |
| `county_fips`, `state`, `county_name`, `year` | Location and year; FIPS retains leading zeros |
| `ep_start_utc`, `ep_end_utc`, `event_types` | UTC episode window and reported storm types |
| `label_a`, `score`, `predicted_large_outage` | Observed binary large-outage label, weighted model score and fixed-cutoff alert |
| `predicted_recovery_hours`, `actual_recovery_hours` | Conditional prediction and observed peak-to-10%-of-peak recovery duration |
| `recovery_status` | `observed`, `not_observed`, or `no_matched_outage` |
| `n_outage_events`, `peak_customers_out`, `peak_pct_out` | Context from matched outage records |

`score` is in [0, 1] but is not a calibrated probability. An alert is true when
`score >= manifest.threshold`. A large outage means peak customers out reached
at least 5% of estimated county customers. Unknown actual recovery values must
remain null, never zero. Only `observed` rows may have actual recovery hours.
All predictions must be finite and recovery durations nonnegative.

## manifest.json

The manifest records:

- Provenance: `source_commit`, `source_bucket`, `model_run`, `spark_version`,
  `exported_at`, `preprocessing`, and interpretation `caveats`.
- Population: `rows`, `observed_recovery_test_rows`, and `tp`, `fp`, `fn`, `tn`.
- The validation-selected `threshold`.
- Recomputed `classification` and `recovery` metric dictionaries.
- `exact_auc` calculated with Spark curve downsampling disabled.
- `source_classification` and `source_recovery` copied from team result tables.
- `data_sha256`, the prediction file checksum (attached to new exports/packages).

Classification dictionaries contain `pr_auc`, `roc_auc`, `precision`, `recall`
and `f1`; recovery dictionaries contain `mae_hours`, `median_ae_hours`,
`rmse_log` and `r2_log`. `exact_auc` contains `pr_auc` and `roc_auc`.

Older exports without a checksum are supported. Row counts, unique case IDs,
label/score validity, cutoff consistency, confusion counts, classification
metrics, timestamps and recovery status are checked on load. The integration
tests additionally reproduce the published metrics from the final export.

The final pinned export has 35,052 classification cases, including 3,838 large
outages, and 7,593 observed recovery endpoints. Do not replace those results
with another model or subset without generating and validating a new manifest.

## Rebuild the pinned export (optional)

The normal dashboard runtime needs no Spark, Java or GCP access. Rebuilding
predictions is a separate developer task using a local snapshot and Spark 3.5.3.
Use the same source revision and final `no_episode` models as the presentation.

Copy these directories read-only into a local snapshot, preserving this layout:

```text
snapshot/
  model_table/                                 # gold_sakshi/model_table
  storm_outage_pairs/                          # gold_sakshi/storm_outage_pairs
  county_quality/                              # silver/county_quality
  models/task_a_no_episode/gbt/
  models/task_b_no_episode/gbt/
  results/phase4/task_a_no_episode/metrics/
  results/phase4/task_b_no_episode/metrics/
```

All entries except `county_quality` come from `gs://storm-outages/gold_sakshi`;
`county_quality` comes from `gs://storm-outages/silver/county_quality`. Access
requires the team's existing bucket permissions. The exporter never downloads
data or writes to GCP. Keep credentials outside this repository.

In an environment with Spark 3.5.3, pandas and PyArrow installed, run from the
repository root (the output directory must not already exist):

```bash
python dashboard/export_predictions.py --snapshot /path/to/snapshot --out /path/to/new-export
```

The script fits preprocessing on the original training populations, scores the
saved GBTs, recovers the cutoff from validation data and checks the test metrics
against the saved result CSVs. It does not train new prediction models. It
writes `data/` and `preprocessing/` inside the new output directory. Install the
resulting two `data/` files as described in the README. No browser or cloud job
is launched by the dashboard itself.
