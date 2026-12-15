"""
Phase 2 - Silver storms: bronze NOAA storm events -> one row per storm event per county, in UTC.

Steps (execution plan, Phase 2):
  1. Keep outage-relevant event types; drop marine events (by EVENT_TYPE, since
     NOAA files them as CZ_TYPE Z, not M).
  2. Build begin/end times from BEGIN_YEARMONTH / BEGIN_DAY / BEGIN_TIME (and END_*),
     which NOAA gives in local standard time, and convert to UTC with CZ_TIMEZONE.
  3. Map to counties: county-filed rows (C) -> STATE_FIPS + CZ_FIPS;
     zone-filed rows (Z) -> bronze/zone_county (one zone can become several counties).
  4. Parse severity fields (wind knots, hail inches, EF scale) and DAMAGE_PROPERTY
     (dollars, for analysis only - never a model input).

Reads   <base>/bronze/storm_events/, <base>/bronze/zone_county/, <base>/bronze/mcc/
Writes  <base>/silver/storms/year=YYYY/          (partitioned by UTC begin year)
        <base>/results/phase2/silver_storms_*.csv  (small summaries for the deck)

Submit:  gcloud dataproc jobs submit pyspark gs://<bucket>/scripts/silver_storms.py \
           --cluster=<cluster> --region=<region> -- --bucket <bucket>

Always run all years (the default): the table is small, and a storm late on Dec 31
local time lands in the next UTC year, so single-year runs can drop those events.
"""
import argparse
from pyspark.sql import SparkSession, functions as F

p = argparse.ArgumentParser()
p.add_argument("--bucket")
p.add_argument("--root", help="local folder instead of a bucket (testing)")
p.add_argument("--years", default="2014-2022")
a = p.parse_args()
if not (a.bucket or a.root):
    p.error("give --bucket or --root")
BASE = a.root.rstrip("/") if a.root else f"gs://{a.bucket}"
if "-" in a.years:
    lo, hi = map(int, a.years.split("-")); YEARS = list(range(lo, hi + 1))
else:
    YEARS = [int(y) for y in a.years.split(",")]

spark = (SparkSession.builder.appName("silver_storms")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
         .getOrCreate())

# Event types kept (spellings confirmed in the 2014-2022 data, Phase 2 step 1).
OUTAGE_TYPES = [
    "Thunderstorm Wind", "High Wind", "Strong Wind", "Tornado", "Hail",
    "Hurricane (Typhoon)", "Tropical Storm", "Tropical Depression", "Storm Surge/Tide",
    "Winter Storm", "Ice Storm", "Heavy Snow", "Blizzard", "Winter Weather", "Lake-Effect Snow",
    "Sleet", "Lightning", "Flood", "Flash Flood", "Coastal Flood", "Heavy Rain", "Wildfire"]
WIND_TYPES = ["Thunderstorm Wind", "High Wind", "Strong Wind"]

# Hours to ADD to local standard time to get UTC is minus the offset.
# CZ_TIMEZONE normally looks like "EST-5"; the trailing number is the offset.
# Abbreviation-only values (seen in some years) are mapped here.
TZ_ABBR = {"EST": -5, "EDT": -4, "CST": -6, "CDT": -5, "MST": -7, "MDT": -6,
           "PST": -8, "PDT": -7, "AKST": -9, "AKDT": -8, "HST": -10, "AST": -4,
           "SST": -11, "GST": 10, "CHST": 10}

st = (spark.read.parquet(f"{BASE}/bronze/storm_events")
      .where(F.col("year").isin(YEARS)))
n_in = st.count()

# ---------------- 1. event-type filter ----------------
st = st.withColumn("EVENT_TYPE", F.trim("EVENT_TYPE"))
is_marine = F.col("EVENT_TYPE").startswith("Marine") | (F.trim("CZ_TYPE") == "M")
st = st.where(F.col("EVENT_TYPE").isin(OUTAGE_TYPES) & ~is_marine)
n_type = st.count()

# ---------------- 2. times in UTC ----------------
tz = F.upper(F.trim("CZ_TIMEZONE"))
tz_num = F.regexp_extract(tz, r"([+-]?\d+)$", 1)
tz_abbr = F.regexp_extract(tz, r"^([A-Z]+)", 1)
abbr_map = F.create_map(*[x for k, v in TZ_ABBR.items() for x in (F.lit(k), F.lit(v))])
st = st.withColumn("tz_offset_h",
                   F.when(tz_num != "", tz_num.cast("int")).otherwise(abbr_map[tz_abbr]))


def local_ts(prefix):
    ym, d, t = F.col(f"{prefix}_YEARMONTH"), F.col(f"{prefix}_DAY"), F.col(f"{prefix}_TIME")
    s = F.format_string("%04d-%02d-%02d %02d:%02d:00",
                        (ym / 100).cast("int"), ym % 100, d, (t / 100).cast("int"), t % 100)
    return F.to_timestamp(s, "yyyy-MM-dd HH:mm:ss")


st = (st.withColumn("begin_local", local_ts("BEGIN"))
        .withColumn("end_local", local_ts("END")))
to_utc = lambda c: F.to_timestamp(F.unix_timestamp(c) - F.col("tz_offset_h") * 3600)
st = (st.withColumn("begin_utc", to_utc("begin_local"))
        .withColumn("end_utc", to_utc("end_local"))
        .withColumn("duration_hours",
                    (F.unix_timestamp("end_utc") - F.unix_timestamp("begin_utc")) / 3600.0))

# cross-check against NOAA's own text timestamp ("18-FEB-14 10:00:00"): day and HHMM
txt_day = F.substring("BEGIN_DATE_TIME", 1, 2).cast("int")
txt_hhmm = F.regexp_replace(F.substring("BEGIN_DATE_TIME", 11, 5), ":", "").cast("int")
st = st.withColumn("time_check_ok", (txt_day == F.col("BEGIN_DAY")) & (txt_hhmm == F.col("BEGIN_TIME")))

# ---------------- 3. map to counties ----------------
mcc = (spark.read.parquet(f"{BASE}/bronze/mcc")
       .select(F.lpad(F.trim("County_FIPS"), 5, "0").alias("county_fips")).distinct()
       .withColumn("in_mcc", F.lit(True)))
zc = (spark.read.parquet(f"{BASE}/bronze/zone_county")
      .select("zone_key", "county_fips", "match_method").dropDuplicates(["zone_key", "county_fips"]))

st = st.withColumn("cz_key", F.concat("STATE_FIPS", "CZ_FIPS")).withColumn("CZ_TYPE", F.trim("CZ_TYPE"))
county_rows = (st.where(F.col("CZ_TYPE") == "C")
               .withColumn("county_fips", F.col("cz_key"))
               .withColumn("match_method", F.lit("county_filed")))
zone_rows = (st.where(F.col("CZ_TYPE") == "Z")
             .join(F.broadcast(zc), F.col("cz_key") == F.col("zone_key"), "inner")
             .drop("zone_key"))
n_zone_in = st.where(F.col("CZ_TYPE") == "Z").count()
n_zone_matched = st.where(F.col("CZ_TYPE") == "Z").join(
    F.broadcast(zc.select("zone_key").distinct()), F.col("cz_key") == F.col("zone_key")).count()

mapped = county_rows.unionByName(zone_rows).dropDuplicates(["EVENT_ID", "county_fips"])
mapped = mapped.join(F.broadcast(mcc), "county_fips", "left").fillna({"in_mcc": False})

# ---------------- 4. severity + damage ----------------
dmg = F.upper(F.trim("DAMAGE_PROPERTY"))
dmg_num = F.regexp_extract(dmg, r"^([0-9.]+)", 1)
dmg_mult = (F.when(dmg.endswith("K"), 1e3).when(dmg.endswith("M"), 1e6)
             .when(dmg.endswith("B"), 1e9).otherwise(1.0))

out = mapped.select(
    "EVENT_ID", "EPISODE_ID", "EVENT_TYPE", "county_fips", "STATE_FIPS", "STATE",
    F.col("CZ_TYPE").alias("cz_type"), "cz_key", "match_method", "in_mcc",
    "begin_utc", "end_utc", "duration_hours", "tz_offset_h",
    F.hour("begin_local").alias("begin_local_hour"),
    F.month("begin_local").alias("begin_local_month"),
    F.when(F.col("EVENT_TYPE").isin(WIND_TYPES), F.col("MAGNITUDE")).alias("wind_kts"),
    F.when(F.col("EVENT_TYPE") == "Hail", F.col("MAGNITUDE")).alias("hail_in"),
    F.regexp_extract("TOR_F_SCALE", r"(\d)", 1).cast("int").alias("tor_ef"),
    "TOR_LENGTH", "TOR_WIDTH",
    # analysis only - leakage rule: never use as a model input
    (F.when(dmg_num != "", dmg_num.cast("double")) * dmg_mult).alias("damage_property_usd"),
    "time_check_ok",
    F.year("begin_utc").alias("year"))

(out.write.mode("overwrite").partitionBy("year").parquet(f"{BASE}/silver/storms"))

# ---------------- summaries ----------------
s = spark.read.parquet(f"{BASE}/silver/storms").where(F.col("year").isin(YEARS + [max(YEARS) + 1]))
R = f"{BASE}/results/phase2"
csv = lambda df, name: df.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{R}/{name}")

csv(s.groupBy("year", "EVENT_TYPE").agg(F.countDistinct("EVENT_ID").alias("events"),
                                        F.count("*").alias("event_county_rows"))
     .orderBy("year", F.desc("events")), "silver_storms_by_type_year")
csv(s.groupBy("year", "begin_local_month").agg(F.countDistinct("EVENT_ID").alias("events"))
     .orderBy("year", "begin_local_month"), "silver_storms_by_month")
csv(s.groupBy("year", "match_method").count().orderBy("year", "match_method"),
    "silver_storms_by_match_method")

chk = s.agg(F.countDistinct("EVENT_ID").alias("events"), F.count("*").alias("rows"),
            F.sum(F.col("begin_utc").isNull().cast("int")).alias("bad_begin"),
            F.sum(F.col("tz_offset_h").isNull().cast("int")).alias("bad_tz"),
            F.sum((~F.col("time_check_ok")).cast("int")).alias("time_mismatch"),
            F.sum((F.col("duration_hours") < 0).cast("int")).alias("negative_duration"),
            F.sum((~F.col("in_mcc")).cast("int")).alias("county_not_in_mcc")).first()
print("\n===== SILVER STORMS =====")
print(f"bronze events in years:            {n_in:,}")
print(f"after event-type/marine filter:    {n_type:,}")
print(f"zone-filed rows matched to county: {n_zone_matched:,} of {n_zone_in:,}"
      f" ({n_zone_matched / max(n_zone_in, 1):.1%})")
print(f"silver: {chk['events']:,} events -> {chk['rows']:,} event-county rows")
print(f"checks: unparsed begin {chk['bad_begin']:,} | unknown time zone {chk['bad_tz']:,} | "
      f"text-time mismatch {chk['time_mismatch']:,} | negative duration {chk['negative_duration']:,} | "
      f"county not in MCC {chk['county_not_in_mcc']:,}")
spark.stop()
