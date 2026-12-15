# Storm-Driven Power Outages

**BIA 678 Big Data Technologies · Final project · Team D**
Amy Thomas · Neha Darawan · Sakshi Deshpande · Rashi Agarwal

When a storm hits a US county, will a large share of customers lose power, and if they do, how long until power returns? This project answers both questions with a Spark pipeline on Google Cloud Dataproc, built over 165 million county-level outage readings (EAGLE-I, 2014–2022) joined to NOAA Storm Events reports.

- **Task A (classification):** will at least 5% of a county's customers be out at the peak?
- **Task B (regression):** for outages that occur, how many hours from the peak until customers out fall to 10% of the peak?

## Results at a glance

| Measure | Result |
| --- | --- |
| Outage readings processed | 165,032,017 |
| Outage events built | 584,036 |
| Storm–county cases | 235,073 (229,553 with a reliable customer count, used for modelling) |
| Task A, final GBT, test set | PR-AUC 0.370 (baseline 0.110), ROC-AUC 0.80, precision 0.34, recall 0.51, F1 0.41 |
| Task B, final GBT, test set | Mean absolute error 7.80 h (baseline 8.35 h), median error 3.03 h |
| Scale-out, largest Spark job | 1.36× faster on 3 workers than on 2 (91% efficiency) |

## Project phases

The pipeline follows a bronze → silver → gold layout in Cloud Storage. Each phase reads the previous phase's output.

| Phase | What it does | Owner | Main code | Output |
| --- | --- | --- | --- | --- |
| 1. Ingest and bronze | Downloads raw files; converts CSV to typed Parquet | Neha | `scripts/ingest_*.sh`, `scripts/bronze.py`, `notebooks/Phase1_Bronze_on_Dataproc.ipynb` | `bronze/` |
| 2. Clean and explore | Time zones, zone-to-county mapping, customer counts, quality flags, exploration charts | Neha | `scripts/phase2_all.py`, `notebooks/Phase2_Clean_and_Explore_final.ipynb` | `silver/`, `results/phase2/` |
| 3. Gold layer | Outage events, storm–outage pairing, labels, data-quality diagnostics | Sakshi | `src/gold/` | `gold_sakshi/outage_events/`, `gold_sakshi/storm_outage_pairs/` |
| 4. Features and models | Model table, grouped random split, Task A and Task B models | Sakshi | `src/features/`, `src/models/` | `gold_sakshi/model_table/`, `gold_sakshi/models/`, `gold_sakshi/results/phase4/` |
| 5. Scaling | Scale-up (more data) and scale-out (more workers) benchmarks | Rashi (Phase 2 job), Sakshi (Phase 3 and model jobs) | `src/bench/`, plus flags on the Phase 3–4 scripts | timing tables and charts; `gold_sakshi/bench/` |
| 6. Dashboard | Streamlit explorer of the saved test predictions | Amy | `dashboard/` | `dashboard/hosted_export/` |

## Data sources

| Source | Used for | Link |
| --- | --- | --- |
| EAGLE-I outage records, 2014–2022 (ORNL) | Customers out per county every 15 minutes | [Figshare 24237376](https://figshare.com/articles/dataset/The_Environment_for_Analysis_of_Geo-Located_Energy_Information_s_Recorded_Electricity_Outages_2014-2022/24237376) · [paper](https://doi.org/10.1038/s41597-024-03095-5) |
| NOAA Storm Events, 2014–2022 | Storm type, time, location and magnitude | [NCEI CSV files](https://www.ncei.noaa.gov/pub/data/swdi/stormevents/csvfiles/) |
| NWS zone–county correlation | Mapping forecast-zone storm reports to counties | [weather.gov](https://www.weather.gov/gis/ZoneCounty) |

No data is stored in this repository. Everything lives in the team bucket `gs://storm-outages/`:

```
raw/            original downloads (Phase 1)
bronze/         typed Parquet by year (Phase 1)
silver/         cleaned outages, storms, county customer counts (Phase 2)
results/        Phase 1–2 summaries and exploration charts
gold_sakshi/    gold tables, model table, saved models, Phase 3–5 results
```

## Repository layout

```
scripts/                              Phase 1 ingest and bronze, Phase 2 job (phase2_all.py), cluster helpers
notebooks/                            Phase 1 bronze notebook, Phase 2 clean-and-explore notebook
src/gold/                             Phase 3: build_outage_events.py, pair_storms.py, check_*.py diagnostics
src/features/                         Phase 4: build_features.py (model table and grouped split)
src/models/                           Phase 4: train_task_a.py (classification), train_task_b.py (regression)
src/bench/                            Phase 5: run_benchmarks.py, scaling_report.py (Phase 2 job)
dashboard/                            Phase 6: Streamlit app, exporter, tests, hosted prediction export
results/                              small result tables kept in Git
tests/                                fake silver data for a local smoke test
```

## Running on Dataproc

All jobs ran on Dataproc 2.3 (Spark 3.5.3) in `us-east1`, on n4-standard-2 machines (2 vCPU, 8 GB). The helper scripts wrap the `gcloud` commands:

```
./scripts/create_cluster.sh                 # 1 master + 2 workers; NUM_WORKERS=3 for 3
./scripts/submit.sh <script.py> [args]      # runs a PySpark job against the team bucket
./scripts/delete_cluster.sh                 # always delete when finished
```

`submit.sh` passes `--silver gs://storm-outages/silver --out gs://storm-outages/gold_sakshi` by default; set `SILVER=` or `OUT=` to change them.

## Phase 1: Ingest and bronze (Neha)

Every raw file goes into the bucket and is converted to typed Parquet, with row counts checked.

```
# in Cloud Shell: download into the bucket (resumable; files already complete are skipped)
gcloud storage cat gs://storm-outages/scripts/ingest_raw_v2.sh | bash -s storm-outages
gcloud storage cat gs://storm-outages/scripts/ingest_remaining.sh | bash -s storm-outages

# on Dataproc: raw CSV -> bronze Parquet + row counts
gcloud dataproc jobs submit pyspark gs://storm-outages/scripts/bronze.py \
    --cluster=<cluster> --region=us-east1 -- --bucket storm-outages --years 2014-2022
```

| Script | Reads | Writes |
| --- | --- | --- |
| `scripts/ingest_raw_v2.sh`, `scripts/ingest_remaining.sh` | Figshare 24237376, NOAA NCEI | `raw/eaglei/`, `raw/storm_events/details/` |
| `scripts/bronze.py` | `raw/` | `bronze/eaglei_outages/`, `bronze/storm_events/`, `bronze/mcc/`, `bronze/dqi/`, `bronze/coverage_history/`, `results/row_counts/` |
| `notebooks/Phase1_Bronze_on_Dataproc.ipynb` | | Submits `bronze.py` from Colab and previews the output |

Every column is read as text and then cast explicitly: `fips_code` stays 5-character text (so `01001` keeps its leading zero), `customers_out` is a whole number, `run_start_time` is UTC, and NOAA `STATE_FIPS` and `CZ_FIPS` stay text. Outage and storm tables are partitioned by `year`.

| Year | EAGLE-I rows | NOAA events |
| --- | --- | --- |
| 2014 | 1,689,460 | 59,475 |
| 2015 | 12,939,157 | 57,907 |
| 2016 | 13,306,024 | 56,005 |
| 2017 | 15,078,364 | 57,045 |
| 2018 | 21,776,806 | 62,713 |
| 2019 | 24,074,122 | 67,867 |
| 2020 | 25,545,517 | 61,281 |
| 2021 | 24,826,102 | 61,389 |
| 2022 | 25,796,465 | 69,887 |
| **Total** | **165,032,017** (paper: 165,032,026, −9) | **553,569** |

The 9-row gap is in the published files: the 2014 raw file itself has 1,689,460 data rows. 2014 covers November–December only. Figshare blocked downloads from Cloud Shell (HTTP 403) partway through, so the 2021 and 2022 outage files were downloaded in a browser and uploaded through the Console. The counts are also in `results/phase1_row_counts.csv`.

## Phase 2: Clean and explore (Neha)

Clean silver tables for Phase 3 to build on, plus the exploration charts. All of Phase 2 runs as one Dataproc job (about 25 minutes on 2 workers):

```
gcloud dataproc jobs submit pyspark gs://storm-outages/scripts/phase2_all.py \
    --cluster=<cluster> --region=us-east1 -- --bucket storm-outages --years 2014-2022
```

| Step in `scripts/phase2_all.py` | What it does | Writes |
| --- | --- | --- |
| 1 Zone mapping | NWS zone–county file, then county-name matching for leftover zones | `bronze/zone_county/` |
| 2 Silver storms | Keeps 22 outage-relevant event types; converts start and end times to UTC with `CZ_TIMEZONE`; maps every storm to its counties; parses wind (knots), hail (inches) and EF rating | `silver/storms/` |
| 3 County customer counts | Keeps the 2022 MCC count unless it is missing or clearly wrong; otherwise estimates customers from 2021 Census population | `silver/county_quality/` |
| 4 Silver outages | Removes duplicate readings; percent out = `customers_out / denominator`; gap since the previous reading; stale-map flag (same value for more than 4 days); low-coverage flag | `silver/outages/`, `silver/coverage_by_state_year/` |
| 5 Summaries | Small tables for checks and charts; step timings | `results/phase2/`, `results/benchmarks/phase2/` |

`notebooks/Phase2_Clean_and_Explore_final.ipynb` runs the job from Colab, checks the results and draws six exploration charts (`results/phase2/eda/figures/`).

| Check (2014–2022) | Result |
| --- | --- |
| Zone-filed storm rows mapped to a county | 92.7% (90.0% from the NWS file, 2.7% by name); the 7.3% unmapped, mostly western mountain zones, are dropped |
| Storms | 553,569 → 453,649 outage-relevant → 443,343 mapped events → 482,902 storm–county rows |
| Storm time checks | 0 unparsed times, 0 unknown time zones, 0 negative durations |
| Outage duplicates | 0 |
| Customer counts | 2,837 counties from MCC, 254 Census estimates, 4 none; unusable counties 535 → 53 (1.46% of readings) |
| Stale-map readings | 1,350,880 (0.82%) |
| Silver layer size | 1.24 GiB |

## Phase 3: Gold layer (Sakshi)

```
./scripts/submit.sh src/gold/build_outage_events.py --years 2014-2022
./scripts/submit.sh src/gold/pair_storms.py --years 2014-2022
./scripts/submit.sh src/gold/check_gold.py
```

**Outage events (`build_outage_events.py`).** Spark window functions, partitioned by county and ordered by time, turn readings into events:

- a reading is active when at least 1% of the county's customers are out;
- a gap of more than 60 minutes between active readings starts a new event;
- the peak share of customers out gives the large-outage label (at least 5%);
- recovery time runs from the peak until customers out fall to 10% of the peak; if the readings stop first, the event is flagged `restored_by_gap` and excluded from Task B.

**Storm pairing (`pair_storms.py`).** NOAA reports are grouped into one case per storm episode and county. An outage matches when it starts between 1 hour before the episode and 6 hours after its end, with episodes capped at 48 hours. Storms before a state's outage data begins are dropped.

**Silver-layer bug found and fixed.** Large outages first appeared to rise from 6% of storm cases (2015) to 27% (2020). Four diagnostic jobs (`check_gold.py`, `check_years.py`, `check_counties.py`, `check_sample.py`) traced it to `silver/outages`: when `customers_out` is missing, `pct_out_capped` was 1.0, so a missing reading counted as 100% out. This affected 6,763,505 readings, all in 2017–2021. The gold job drops those readings and recomputes percent out as customers out ÷ county customers, capped at 1. Afterwards, readings at 5% or more out are 1.2–1.9% of each year's readings.

| Gold output | Count |
| --- | --- |
| Outage readings read / dropped (missing customers out) | 165,032,017 / 6,763,505 |
| Outage events | 584,036 |
| Storm–county cases | 235,073 |
| Cases with a reliable customer count | 229,553 |
| Large outages (≥ 5% out) | 24,915 (10.9%) |

## Phase 4: Features and models (Sakshi)

```
./scripts/submit.sh src/features/build_features.py
./scripts/submit.sh src/models/train_task_a.py      # full grid: LR, RF, GBT
./scripts/submit.sh src/models/train_task_b.py
```

**Features.** 46 inputs known when a storm starts, plus state (one-hot): NOAA report count, maximum wind (knots), hail (inches), tornado EF rating, length and width; storm-type flags; local hour and month (also as sine/cosine); log of county customers. Damage and outage measurements are never used.

**Split.** Random 70/15/15 with seed 42, grouped by NOAA episode so all counties of one storm stay together; episodes that share an outage are merged into one group. The split is stratified on whether a group contains a large outage.

| Split | Cases | Storm groups | Large outages | Task B rows |
| --- | --- | --- | --- | --- |
| Train | 160,228 | 41,188 | 17,343 | 33,891 |
| Validation | 34,273 | 8,826 | 3,734 | 7,230 |
| Test | 35,052 | 8,826 | 3,838 | 7,593 |

Groups appearing in more than one split: 0.

**Models.** Baseline, Logistic/Linear Regression, Random Forest and Gradient-Boosted Trees (Spark MLlib). Settings are chosen on validation (PR-AUC for Task A, RMSE on log hours for Task B); the test set is scored once. Task A uses class weights and an alert cutoff of 0.6664, chosen for the best F1 on validation. Task B predicts log(1 + hours).

| Task A model | Test PR-AUC | Precision | Recall | F1 |
| --- | --- | --- | --- | --- |
| Baseline (base rate) | 0.110 | 0.11 | 1.00 | 0.20 |
| Logistic Regression | 0.344 | 0.34 | 0.43 | 0.38 |
| Random Forest | 0.333 | 0.32 | 0.47 | 0.38 |
| GBT, with episode length | 0.373 | 0.36 | 0.48 | 0.41 |
| **GBT, final (without episode length)** | **0.370** | **0.34** | **0.51** | **0.41** |

| Task B model | Test MAE (h) | Median error (h) | R² (log hours) |
| --- | --- | --- | --- |
| Baseline (always 4.25 h) | 8.35 | 3.25 | −0.02 |
| Linear Regression | 7.78 | 3.13 | 0.17 |
| Random Forest | 7.80 | 3.00 | 0.18 |
| GBT, with episode length | 7.72 | 3.00 | 0.20 |
| **GBT, final (without episode length)** | **7.80** | **3.03** | **0.195** |

NOAA episode length is only final after a storm ends, so the final models leave it out; removing it changed Task A PR-AUC by 0.003. The final runs use `--best --models gbt --drop-features f_episode_hours,f_long_episode --run-label no_episode`. Useful flags on both training scripts: `--quick`, `--best`, `--models`, `--drop-features`, `--train-frac`, `--run-label`.

## Phase 5: Scaling (Rashi and Sakshi)

Scale-up adds data on a fixed cluster; scale-out adds workers on fixed data. Each setup ran once, so differences under about 15% may be noise. The free trial's 8-vCPU limit capped the Phase 3 and model runs at 3 workers.

**Phase 2 job (Rashi, `src/bench/`).** On all of 2014–2022 the full job took 23.2 minutes on 2 workers and 10.6 minutes on 6 (2.18×); its main outage step went from 1,044 s to 390 s (2.67×, 89% efficiency). Its time grows roughly in step with the data, at about 6.3 s per million readings.

**Phase 3 jobs, scale-up on 2 workers (main step):**

| Years | Readings | Build outage events | Storm–county cases | Pair storms |
| --- | --- | --- | --- | --- |
| 2014 | 1.7M | 26.9 s | 3,144 | 55.9 s |
| 2014–2016 | 27.9M | 113.8 s | 57,696 | 60.9 s |
| 2014–2019 | 88.9M | 273.4 s | 147,828 | 67.9 s |
| 2014–2022 | 165.0M | 415.6 s | 235,073 | 78.9 s |

**Scale-out, 2 vs 3 workers, full data:**

| Job | 2 workers | 3 workers | Speedup |
| --- | --- | --- | --- |
| Build outage events (main step) | 415.6 s | 306.1 s | 1.36× |
| Pair storms (main step) | 78.9 s | 67.4 s | 1.17× |
| Task A GBT training | 116.0 s | 115.3 s | 1.01× |
| Task B GBT training | 58.9 s | 50.8 s | 1.16× |

**Model training, scale-up on 2 workers:** Task A fit time was 89.6 / 100.4 / 116.0 s on 25% / 50% / 100% of the training rows, with test PR-AUC 0.340 / 0.360 / 0.370.

Large data jobs benefit from more workers; model training on a 160,000-row table does not, because boosting builds its trees one after another and coordination costs dominate. More data still improved Task A at little extra time.

## Phase 6: Dashboard (Amy)

`dashboard/` holds a Streamlit app over the saved test predictions of the final models (35,052 cases). It runs offline, with no cluster or cloud login. Setup, views and tests are in [dashboard/README.md](dashboard/README.md); on Windows, run `install_dashboard.cmd` and then `start_dashboard.cmd`.

## Local smoke test

```
pip install -r requirements.txt
python tests/make_fake_silver.py /tmp/fake/silver
python src/gold/build_outage_events.py --silver /tmp/fake/silver --out /tmp/fake/gold --years 2014
python src/gold/pair_storms.py --silver /tmp/fake/silver --out /tmp/fake/gold --years 2014
```

Expected: 4 outage events and 4 storm–county cases, one of them a large outage.

## Limitations

- Storm–outage matches show association, not causation, and NOAA reports are completed after the event, so this is a retrospective evaluation.
- Customer counts come from a 2022 snapshot; outage coverage is weaker in 2014–2016.
- Weather reports carry no information on grid condition, damage or repair crews, which limits Task A and especially Task B.
- Model scores are rankings shaped by class weights, not calibrated probabilities.
- Each benchmark ran once.
