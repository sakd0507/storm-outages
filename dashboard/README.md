# Storm Impact dashboard

Phase 6 of the Storm-Driven Power Outages project: a Streamlit explorer of real,
held-out historical predictions from the final team GBT models. It displays
saved results; it does not forecast live storms or launch cloud jobs.

## Quick start

Use Python 3.12. Run these steps from the repository root.

1. **Install the dashboard dependencies.** On Windows, double-click
   `install_dashboard.cmd`. On macOS/Linux:

   ```bash
   python3.12 -m venv .venv-dashboard
   . .venv-dashboard/bin/activate
   python -m pip install -r dashboard/requirements.txt
   ```

2. **Supply the prediction export.** Local datasets are excluded from Git; the hosting branch includes a small
   derived export in `dashboard/hosted_export/`. If it is present, the app uses
   it automatically. Otherwise, obtain the team demo ZIP and copy its `dashboard/data/` directory into the
   cloned repository. The required layout is:

   ```text
   dashboard/
     data/
       predictions.parquet
       manifest.json
   ```

   Keep these files together from the same export. The normal dashboard needs
   only these two files, not the raw 165 million readings or Spark model folders.
   Alternatively, point to an existing export directory:

   ```powershell
   $env:STORM_DASHBOARD_DATA = "C:/path/to/export/data"
   ```

   ```bash
   export STORM_DASHBOARD_DATA=/path/to/export/data
   ```

   Relative paths resolve from the current working directory; `~` is supported.
   Do not publish credentials or change bucket permissions. Rebuilding the
   export is optional and documented in [DATA_FORMAT.md](DATA_FORMAT.md).

3. **Start the app.** On Windows, double-click `start_dashboard.cmd`. On
   macOS/Linux, with the virtual environment active:

   ```bash
   python -m streamlit run dashboard/app.py --server.address 127.0.0.1 --server.port 8501 --server.headless true --browser.gatherUsageStats false
   ```

4. Open **http://127.0.0.1:8501**. Keep the terminal open while using the app.
   Stop it with Ctrl+C. It listens only on the local computer.

After installation and data setup, the historical demo runs offline without a Spark
cluster, Java, GCP login or cloud spending. Missing or inconsistent data produces
setup guidance instead of invented predictions. If port 8501 is occupied, stop
an existing dashboard or choose another `--server.port` in the manual command.

`requirements.txt` pins the direct runtime dependencies. `requirements-lock.txt`
records the complete tested Python 3.12 Windows environment; it is a reference
for reproducing that demo environment, not a claim of testing every platform.

## Views

| View | What it shows |
| --- | --- |
| Storm explorer | State, county, year and episode filters; fixed-cutoff alerts, observed outcomes, conditional recovery estimates and a county/year CSV download |
| Model performance | Full-test PR-AUC, precision, recall, F1, confusion counts, recovery errors and results by year |
| Scaling results | Reported sample-size and worker-count comparisons with explicit timing boundaries |
| Data & method | Sources, Spark preparation, target definitions, provenance and limitations |

Explorer filters do not change headline full-test metrics. The scaling figures
are transcribed team measurements, not new jobs launched by this app. Each
configuration was measured once; small timing differences may be noise.

## Verification

Run all dashboard checks without Spark or a cloud login:

```bash
python -m unittest discover -s dashboard -p "test_dashboard*.py" -v
```

On Windows without activating the environment:

```powershell
.\.venv-dashboard\Scripts\python.exe -m unittest discover -s dashboard -p "test_dashboard*.py" -v
```

- `test_dashboard_unit.py` uses small, explicitly test-only fixtures. It checks
  invalid exports, missing-data behavior, score ties and packaging. It runs
  from a clean clone with no team data.
- `test_dashboard.py` checks the real final export and interactive filters.
  These integration tests are skipped if the export is absent. They run once
  the two export files are installed or `STORM_DASHBOARD_DATA` is set. A corrupt
  or incompatible installed export fails the tests; it is not silently skipped.

The pinned final export contains 35,052 test cases, including 3,838 large
outages and 7,593 observed recovery endpoints. Expected full-test metrics are
PR-AUC 0.3699, precision 0.3374, recall 0.5078 and recovery MAE 7.797 hours.

## Build a shareable demo ZIP

After the checks pass, run:

```bash
python dashboard/package_dashboard.py --output outputs/Storm_Impact_Dashboard.zip
```

For data in another directory, add `--data-dir /path/to/export/data`. Choose a
new output filename if a ZIP already exists. The package contains an explicit
allowlist of dashboard source files, launchers and the validated export. It
excludes virtual environments, credentials, saved models, unrelated experiments
and machine-specific verification notes. Packaging adds a checksum to the
manifest inside the ZIP without modifying the source export.

The ZIP contains real derived data and is a team handoff artifact. It stays
outside Git under the repository's existing data/output exclusion rules.

## Source and interpretation

- Team code snapshot: `sakd0507/storm-outages`, commit
  `7d69a5dd47847195e52adcc585e8cb2706886888`.
- Final models: `gold_sakshi/models/task_a_no_episode/gbt` and
  `gold_sakshi/models/task_b_no_episode/gbt` in the team bucket.
- The exporter reconstructs task-specific preprocessing on the original
  training populations, scores saved models and selects the alert cutoff on
  validation data. It does not train new prediction models.
- Spark's default AUC calculation downsamples the curve. The dashboard headline
  uses the exact calculation with downsampling disabled. Source and recomputed
  values remain separate in the manifest; rounding differences are not model
  improvements.
- Completed NOAA reports make this retrospective evaluation. Storm/outage
  matches establish association, not causation, and scores are not calibrated
  probabilities.
- Recovery means peak until recorded customers out fall to at most 10% of that
  peak. Unknown endpoints remain null and are excluded from recovery metrics.
- The split is grouped and random, not a future-year holdout. Coverage varies
  by year, 2014 covers November–December, and customer denominators use a 2022
  snapshot. Better-observed recovery cases may not represent all outages.

## Suggested 90-second demo

1. Select the default Ascension, Louisiana, August 2021 hurricane case. Explain
   that it is a held-out historical record and that its alert was correct.
2. Compare about 34 predicted recovery hours with 408 observed hours. Explain
   that weather reports do not capture grid damage, crew availability or access.
3. Open Model performance to explain precision and recall using the full test
   population, rather than judging the model from one case.
4. Open Scaling results to contrast large ETL workloads with relatively small
   GBT training tables. State that each configuration ran once.

## Files for the dashboard PR

Include `dashboard/*.py`, this README, `DATA_FORMAT.md`, both dashboard
requirements files, `.streamlit/config.toml`, the two root Windows launchers and
the relevant `.gitignore` additions. `VERIFICATION.json` and
`IMPLEMENTATION_STATUS.txt` are local receipts/notes and are ignored.

Data, models and Phase 4 experimental scripts are separate from this dashboard
contribution. Use an explicit file list when staging the PR.


## Hosted website (no local launcher)

The hosting branch contains `dashboard/hosted_export/predictions.parquet` and
its matching manifest. These are the small derived final-test predictions,
not raw outage records, model directories or credentials. The default loader
prefers an installed local export, then falls back to this bundled snapshot.
An explicit `STORM_DASHBOARD_DATA` setting always takes precedence.

Deploy this branch through Streamlit Community Cloud:

1. Connect the repository in your own account to Community Cloud.
2. Choose the hosting branch and entry point `dashboard/app.py`.
3. In Advanced settings, choose Python 3.12. Dependencies are in
   `dashboard/requirements.txt`, next to the entry point.
4. Deploy and share the generated `https://<app-name>.streamlit.app` address.

The hosted server starts the app; visitors only need the website link. Its
historical results remain fixed until a new verified export is published.
This local project does not change repository access or bucket permissions.

## Live data options

Streamlit can fetch an API and refresh part of a page on a schedule using
`st.fragment(run_every="60s")`. A suitable separate view could show current
National Weather Service alerts from `https://api.weather.gov/alerts/active`.
Use an application User-Agent, cache responses, set request timeouts and show
when a fetch fails instead of presenting old data as current. See the
[NWS API documentation](https://www.weather.gov/documentation/services-web-api)
and [Streamlit fragments](https://docs.streamlit.io/develop/api-reference/execution-flow/st.fragment).

The existing models use completed NOAA reports and retrospective labels.
Displaying current alerts does not make these models validated live outage
forecasters. Live severity/recovery predictions would require a compatible
current outage/weather feed, timestamp-safe feature generation and separate
validation. No live feed is enabled by this hosting change.
