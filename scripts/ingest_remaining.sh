#!/usr/bin/env bash
# Download only what's still missing:
#   - EAGLE-I outage files for 2021 and 2022 (Figshare 24237376)
#   - EAGLE-I supporting files (MCC.csv, DQI.csv, coverage_history.csv) if not yet in the bucket
#   - NOAA Storm Events details files for 2014-2022 (9 files)
# Files already in the bucket with the right size are skipped, so it's safe to rerun.
#
# Usage:  bash ingest_remaining.sh <bucket-name>
set -uo pipefail

BUCKET="gs://${1:?Usage: bash ingest_remaining.sh <bucket-name>}"
UA="Mozilla/5.0 (X11; Linux x86_64)"

bucket_size() {
  gcloud storage ls -l "$1" 2>/dev/null | awk 'NR==1 && $1 ~ /^[0-9]+$/ {print $1}'
}

# ---------------- EAGLE-I: 2021, 2022 + supporting files ----------------
echo "== EAGLE-I: 2021, 2022 and supporting files =="
curl -s -A "$UA" "https://api.figshare.com/v2/articles/24237376/files?page_size=100" \
  | jq -r '.[] | "\(.name)\t\(.size)\t\(.download_url)"' \
  | while IFS=$'\t' read -r name size url; do
      case "$name" in
        eaglei_outages_2021*|eaglei_outages_2022*|MCC.csv|DQI.csv|coverage_history.csv) ;;
        *) continue ;;
      esac
      dest="$BUCKET/raw/eaglei/$name"
      if [[ "$(bucket_size "$dest")" == "$size" ]]; then
        echo "  ok (already complete) $name"; continue
      fi
      echo "  -> $name ($((size / 1000000)) MB)  started $(date +%H:%M)"
      for attempt in 1 2 3; do
        curl -sSL --fail -A "$UA" "$url" < /dev/null | gcloud storage cp - "$dest" \
          && [[ "$(bucket_size "$dest")" == "$size" ]] && break
        echo "     attempt $attempt failed, retrying in 10s..."; sleep 10
      done
      if [[ "$(bucket_size "$dest")" == "$size" ]]; then
        echo "     finished $(date +%H:%M)"
      else
        echo "  !! FAILED: $name (rerun the script)"
      fi
    done

# ---------------- NOAA Storm Events: 9 details files ----------------
echo "== NOAA Storm Events details, 2014-2022 =="
NOAA="https://www.ncei.noaa.gov/pub/data/swdi/stormevents/csvfiles"
LISTING=$(curl -s "$NOAA/")
for YEAR in $(seq 2014 2022); do
  FILE=$(grep -o "StormEvents_details-ftp_v1.0_d${YEAR}_c[0-9]*\.csv\.gz" <<<"$LISTING" \
         | sort -u | tail -1)
  if [[ -z "$FILE" ]]; then echo "  !! FAILED: no file found for $YEAR"; continue; fi
  dest="$BUCKET/raw/storm_events/details/$FILE"
  if [[ -n "$(bucket_size "$dest")" ]]; then echo "  ok (already there) $FILE"; continue; fi
  echo "  -> $FILE"
  curl -sSL --fail --retry 3 "$NOAA/$FILE" | gcloud storage cp - "$dest" \
    || echo "  !! FAILED: $FILE (rerun the script)"
done

echo "== Done =="
gcloud storage ls -l "$BUCKET/raw/eaglei/" "$BUCKET/raw/storm_events/details/"
