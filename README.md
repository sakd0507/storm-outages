# Storm-Driven Power Outages

Spark on Google Cloud Dataproc: EAGLE-I county outage readings (2014–2022, ~165M rows)
linked to NOAA Storm Events.

## Phase 1 · Ingest (done)
- `scripts/ingest_raw_v2.sh`: downloads EAGLE-I (Figshare 24237376) and NOAA Storm Events
  details 2014–2022 into `gs://<bucket>/raw/` (resumable).
- `scripts/bronze.py`: raw CSV → typed Parquet partitioned by year in `gs://<bucket>/bronze/`,
  plus row counts per year.
- `notebooks/Phase1_Bronze_on_Dataproc.ipynb`: submits `bronze.py` to Dataproc from Colab
  and previews the output.
- Result: 165,032,017 EAGLE-I rows vs 165,032,026 in the paper (−9);
  553,569 NOAA events. See `results/phase1_row_counts.csv`.

Note: Figshare blocked downloads from Cloud Shell (HTTP 403) partway through, so the 2021 and
2022 outage files were downloaded in a browser and uploaded through the Console.

## Data sources
- EAGLE-I: https://figshare.com/articles/dataset/The_Environment_for_Analysis_of_Geo-Located_Energy_Information_s_Recorded_Electricity_Outages_2014-2022/24237376
- NOAA Storm Events: https://www.ncei.noaa.gov/pub/data/swdi/stormevents/csvfiles/
- NWS zone–county correlation: https://www.weather.gov/gis/ZoneCounty

Data is not stored in this repo.
