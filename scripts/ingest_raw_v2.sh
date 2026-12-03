#!/usr/bin/env bash
# Ingest raw data for the Storm-Driven Power Outages project into Cloud Storage.
# Run in Cloud Shell. Files stream straight into the bucket (no local disk used).
#
# Resumable: files already in the bucket with the correct size are skipped,
# and incomplete files are downloaded again. Safe to rerun after a failure.
#
# Usage:  bash ingest_raw_v2.sh <bucket-name>
set -uo pipefail

BUCKET="gs://${1:?Usage: bash ingest_raw_v2.sh <bucket-name>}"
UA="Mozilla/5.0 (X11; Linux x86_64)"   # Figshare sometimes rejects bare curl

# size in bytes of an object in the bucket, or empty if it doesn't exist
bucket_size() {
  gcloud storage ls -l "$1" 2>/dev/null | awk 'NR==1 && $1 ~ /^[0-9]+$/ {print $1}'
}

# ---------------------------------------------------------------------------
# 1) EAGLE-I (Figshare 24237376): outage CSVs for 2014-2022 + supporting files
#    The record also has later years; those are skipped (outside project scope).
# ---------------------------------------------------------------------------
echo "== EAGLE-I (Figshare) =="
curl -s -A "$UA" "https://api.figshare.com/v2/articles/24237376/files?page_size=100" \
  | jq -r '.[] | "\(.name)\t\(.size)\t\(.download_url)"' \
  | while IFS=$'\t' read -r name size url; do
      # keep outage files for 2014-2022 only; keep all non-outage files
      if [[ "$name" =~ ^eaglei_outages_([0-9]{4}) ]]; then
        year="${BASH_REMATCH[1]}"
        if (( year < 2014 || year > 2022 )); then
          echo "  skip (out of scope) $name"; continue
        fi
      fi
      dest="$BUCKET/raw/eaglei/$name"
      have=$(bucket_size "$dest")
      if [[ "$have" == "$size" ]]; then
        echo "  ok (already complete) $name"; continue
      fi
      [[ -n "$have" ]] && echo "  incomplete ($have of $size bytes), redownloading $name"
      echo "  -> $name ($((size / 1000000)) MB)"
      for attempt in 1 2 3; do
        curl -sSL --fail -A "$UA" "$url" < /dev/null | gcloud storage cp - "$dest" \
          && [[ "$(bucket_size "$dest")" == "$size" ]] && break
        echo "     attempt $attempt failed, retrying in 10s..."; sleep 10
      done
      [[ "$(bucket_size "$dest")" == "$size" ]] || echo "  !! FAILED: $name (rerun the script later)"
    done

# ---------------------------------------------------------------------------
# 2) NOAA Storm Events "details" files, 2014-2022 (newest version per year)
# ---------------------------------------------------------------------------
echo "== NOAA Storm Events =="
NOAA="https://www.ncei.noaa.gov/pub/data/swdi/stormevents/csvfiles"
LISTING=$(curl -s "$NOAA/")
for YEAR in $(seq 2014 2022); do
  FILE=$(grep -o "StormEvents_details-ftp_v1.0_d${YEAR}_c[0-9]*\.csv\.gz" <<<"$LISTING" \
         | sort -u | tail -1)
  dest="$BUCKET/raw/storm_events/details/$FILE"
  if [[ -n "$(bucket_size "$dest")" ]]; then echo "  ok (already there) $FILE"; continue; fi
  echo "  -> $FILE"
  curl -sSL --fail --retry 3 "$NOAA/$FILE" | gcloud storage cp - "$dest" \
    || echo "  !! FAILED: $FILE (rerun the script later)"
done

curl -sSL "$NOAA/Storm-Data-Bulk-csv-Format.pdf" \
  | gcloud storage cp - "$BUCKET/raw/storm_events/Storm-Data-Bulk-csv-Format.pdf"

echo "== Done. Contents: =="
gcloud storage ls -l -r "$BUCKET/raw/"
