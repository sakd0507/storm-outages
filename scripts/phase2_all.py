"""
Phase 2 - all steps in one PySpark job, with a timing log for the scale-up/scale-out benchmarks.

  Step 1  zone_mapping    NWS zone->county file + county-name fallback  -> bronze/zone_county/
  Step 2  silver_storms   storms in UTC, mapped to counties, filtered   -> silver/storms/
  Step 3  county_denominators  customer count per county: MCC, or a Census-based
                          estimate where MCC is missing or clearly wrong  -> silver/county_quality/
  Step 4  silver_outages  duplicates, percent out (using step 3), gaps,
                          stale maps, coverage flags                    -> silver/outages/,
                                                                           silver/coverage_by_state_year/
  Step 5  eda_aggregates  small tables for the EDA charts               -> results/phase2/eda/,
                                                                           results/phase2/silver_storms_*
  Timing  one row per step (seconds, rows, cluster size)               -> results/benchmarks/phase2/<run_id>/

Inputs: bronze/ from Phase 1, raw/nws_zone_county/<bp file>, and raw/census/acs_households.csv
(Census households or population per county; the Phase 2 notebook downloads it). Without the Census file the
job falls back to MCC for every county and says so.

Submit (Cloud Shell or Colab):
  gcloud dataproc jobs submit pyspark gs://<bucket>/scripts/phase2_all.py \
      --cluster=<cluster> --region=<region> -- --bucket <bucket> --years 2014 --label 2w-n4s2

Scale-up: same cluster, --years 2014 / 2014-2016 / 2014-2019 / 2014-2022.
Scale-out: --years 2014-2022 on 2, 4, 6 workers. Give each run a --label you will recognise.

Notes
- Storms are small and always processed for all years 2014-2022 (a storm late on Dec 31 local
  time falls in the next UTC year, so single-year storm runs would drop it). --years only
  limits the outage readings, which is where nearly all the work is.
- Step 3 always looks at ALL years in bronze, so every run uses the same customer counts.
- Step 4 overwrites only the year partitions it writes.
- Customer counts (step 3): customers per household is learned from counties where MCC looks
  right (MCC present, outages never above MCC, MCC per Census unit within 3x of the national
  median; state median, else national). The Census count can be households or population. MCC is replaced by households x that ratio when MCC is missing, under half
  the estimate, or outages ever exceeded twice MCC. A county stays unreliable
  (denominator_ok = false) only if it has no count or outages still exceed twice the count.
  Readings between 100% and 200% keep pct_out as measured; pct_out_capped caps them at 1.
"""
import argparse
import json
import time
import urllib.request
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F, Window

# ----------------------------------------------------------------------------- arguments
p = argparse.ArgumentParser()
p.add_argument("--bucket", help="bucket name, without gs://")
p.add_argument("--root", help="local folder instead of a bucket (testing)")
p.add_argument("--years", default="2014-2022", help="outage years, e.g. 2014 or 2014-2016")
p.add_argument("--label", default="", help="free text saved with the timings, e.g. 2w-n4s2")
p.add_argument("--bp-file", default="bp18mr25.dbx", help="NWS correlation file in raw/nws_zone_county/")
p.add_argument("--skip-zone-mapping", action="store_true",
               help="reuse the existing bronze/zone_county instead of rebuilding it")
p.add_argument("--stale-days", type=float, default=4.0)
p.add_argument("--run-gap-min", type=float, default=60.0)
p.add_argument("--low-coverage", type=float, default=0.5)
p.add_argument("--census-file", default="raw/census/acs_households.csv")
p.add_argument("--replace-if-over", type=float, default=2.0,
               help="replace MCC if outages ever exceeded this multiple of MCC")
p.add_argument("--replace-if-under", type=float, default=0.5,
               help="replace MCC if it is below this share of the Census estimate")
a = p.parse_args()
if not (a.bucket or a.root):
    p.error("give --bucket or --root")
BASE = a.root.rstrip("/") if a.root else f"gs://{a.bucket}"


def year_list(s):
    if "-" in s:
        lo, hi = map(int, s.split("-"))
        return list(range(lo, hi + 1))
    return [int(y) for y in s.split(",")]


YEARS = year_list(a.years)
STORM_YEARS = list(range(2014, 2023))

spark = (SparkSession.builder.appName("phase2_all")
         # use Spark's built-in catalog: clusters created with Dataproc "lakehouse" settings
         # point the default catalog at Iceberg, which fails if Iceberg isn't installed
         .config("spark.sql.defaultCatalog", "spark_catalog")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
         .config("spark.sql.adaptive.enabled", "true")
         .getOrCreate())
sc = spark.sparkContext

RUN_ID = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
TIMINGS = []
T0 = time.time()


def step(name, rows=None, note=""):
    """Record the time since the previous step finished."""
    now = time.time()
    start = TIMINGS[-1]["_end"] if TIMINGS else T0
    TIMINGS.append({"step": name, "seconds": round(now - start, 1), "rows": rows, "note": note,
                    "_end": now})
    print(f"[timing] {name}: {now - start:,.1f} s" + (f", {rows:,} rows" if rows else ""))


def dataproc_attr(attr):
    """Cluster facts from the VM metadata server (empty when not on Dataproc)."""
    try:
        req = urllib.request.Request(
            f"http://metadata.google.internal/computeMetadata/v1/instance/attributes/{attr}",
            headers={"Metadata-Flavor": "Google"})
        return urllib.request.urlopen(req, timeout=2).read().decode()
    except Exception:
        return ""


def write_csv(df, path):
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(path)


OUTAGE_TYPES = [
    "Thunderstorm Wind", "High Wind", "Strong Wind", "Tornado", "Hail",
    "Hurricane (Typhoon)", "Tropical Storm", "Tropical Depression", "Storm Surge/Tide",
    "Winter Storm", "Ice Storm", "Heavy Snow", "Blizzard", "Winter Weather", "Lake-Effect Snow",
    "Sleet", "Lightning", "Flood", "Flash Flood", "Coastal Flood", "Heavy Rain", "Wildfire"]
WIND_TYPES = ["Thunderstorm Wind", "High Wind", "Strong Wind"]
TZ_ABBR = {"EST": -5, "EDT": -4, "CST": -6, "CDT": -5, "MST": -7, "MDT": -6,
           "PST": -8, "PDT": -7, "AKST": -9, "AKDT": -8, "HST": -10, "AST": -4,
           "SST": -11, "GST": 10, "CHST": 10}
STATE_ABBR = {"01": "AL", "02": "AK", "04": "AZ", "05": "AR", "06": "CA", "08": "CO", "09": "CT",
              "10": "DE", "11": "DC", "12": "FL", "13": "GA", "15": "HI", "16": "ID", "17": "IL",
              "18": "IN", "19": "IA", "20": "KS", "21": "KY", "22": "LA", "23": "ME", "24": "MD",
              "25": "MA", "26": "MI", "27": "MN", "28": "MS", "29": "MO", "30": "MT", "31": "NE",
              "32": "NV", "33": "NH", "34": "NJ", "35": "NM", "36": "NY", "37": "NC", "38": "ND",
              "39": "OH", "40": "OK", "41": "OR", "42": "PA", "44": "RI", "45": "SC", "46": "SD",
              "47": "TN", "48": "TX", "49": "UT", "50": "VT", "51": "VA", "53": "WA", "54": "WV",
              "55": "WI", "56": "WY", "60": "AS", "66": "GU", "69": "MP", "72": "PR", "78": "VI"}


def as_map(d):
    return F.create_map(*[x for k, v in d.items() for x in (F.lit(k), F.lit(v))])


abbr_map = as_map(STATE_ABBR)

# storm rows used by steps 1 and 2: outage-relevant, not marine, all years
storms_all = (spark.read.parquet(f"{BASE}/bronze/storm_events")
              .where(F.col("year").isin(STORM_YEARS))
              .withColumn("EVENT_TYPE", F.trim("EVENT_TYPE"))
              .withColumn("CZ_TYPE", F.trim("CZ_TYPE"))
              .withColumn("cz_key", F.concat("STATE_FIPS", "CZ_FIPS")))
n_storms_bronze = storms_all.count()
storms = storms_all.where(F.col("EVENT_TYPE").isin(OUTAGE_TYPES)
                          & ~F.col("EVENT_TYPE").startswith("Marine")
                          & (F.col("CZ_TYPE") != "M")).cache()
n_storms_rel = storms.count()
step("load_storms", n_storms_bronze)

# ============================================================================ STEP 1: zone mapping
if a.skip_zone_mapping:
    zone_county = spark.read.parquet(f"{BASE}/bronze/zone_county")
    step("zone_mapping", note="skipped, reused bronze/zone_county")
else:
    cols = ["STATE", "ZONE", "CWA", "NAME", "STATE_ZONE", "COUNTY", "FIPS",
            "TIME_ZONE", "FE_AREA", "LAT", "LON"]
    bp = (spark.read.option("sep", "|").option("header", False).option("encoding", "ISO-8859-1")
          .schema(", ".join(f"{c} string" for c in cols))
          .csv(f"{BASE}/raw/nws_zone_county/{a.bp_file}")
          .where(F.col("STATE") != "STATE")
          .withColumn("FIPS", F.lpad(F.trim("FIPS"), 5, "0"))
          .withColumn("ZONE", F.lpad(F.trim("ZONE"), 3, "0"))
          .withColumn("zone_key", F.concat(F.substring("FIPS", 1, 2), "ZONE")))
    nws = (bp.select("zone_key", F.col("FIPS").alias("county_fips"), F.col("NAME").alias("zone_name"))
             .dropDuplicates(["zone_key", "county_fips"])
             .withColumn("match_method", F.lit("nws_file")))

    def clean_name(c):
        x = F.upper(F.trim(c))
        x = F.regexp_replace(x, r"\bSTE\.?\s", "SAINTE ")
        x = F.regexp_replace(x, r"\bST\.?\s", "SAINT ")
        x = F.regexp_replace(x, r"\b(COUNTY|PARISH|BOROUGH|CENSUS AREA|MUNICIPALITY|CITY AND BOROUGH)\b", " ")
        x = F.regexp_replace(x, r"[^A-Z ]", " ")
        return F.trim(F.regexp_replace(x, r"\s+", " "))

    # county names per state, keeping names that point to exactly one county
    counties = (bp.select(F.col("FIPS").alias("county_fips"), "COUNTY").distinct()
                  .withColumn("state_fips", F.substring("county_fips", 1, 2))
                  .withColumn("name", clean_name(F.col("COUNTY"))))
    uniq = (counties.groupBy("state_fips", "name").agg(F.countDistinct("county_fips").alias("n"))
                    .where("n = 1").drop("n"))
    counties = counties.join(uniq, ["state_fips", "name"])

    # zone-filed storm zones the NWS file doesn't know
    left = (storms.where(F.col("CZ_TYPE") == "Z")
                  .join(nws.select("zone_key").distinct(), F.col("cz_key") == F.col("zone_key"), "left_anti")
                  .select(F.col("cz_key").alias("zone_key"), F.col("STATE_FIPS").alias("state_fips"),
                          F.col("CZ_NAME").alias("zone_name"))
                  .distinct()
                  .withColumn("name", clean_name(F.col("zone_name"))))
    name_hits = left.join(counties.select("state_fips", "name", "county_fips"), ["state_fips", "name"])
    one = (name_hits.groupBy("zone_key").agg(F.countDistinct("county_fips").alias("n"))
                    .where("n = 1").drop("n"))       # a zone must point to a single county
    name_map = (name_hits.join(one, "zone_key")
                         .groupBy("zone_key", "county_fips").agg(F.first("zone_name").alias("zone_name"))
                         .withColumn("match_method", F.lit("county_name")))

    zone_county = (nws.unionByName(name_map).withColumn("source_file", F.lit(a.bp_file)))
    zone_county.coalesce(1).write.mode("overwrite").parquet(f"{BASE}/bronze/zone_county")
    zone_county = spark.read.parquet(f"{BASE}/bronze/zone_county")
    step("zone_mapping", zone_county.count())

# zone match rate per year (for the deck)
zrows = storms.where(F.col("CZ_TYPE") == "Z")
zkeys = zone_county.select("zone_key", "match_method").dropDuplicates(["zone_key"])
zm = (zrows.join(F.broadcast(zkeys), F.col("cz_key") == F.col("zone_key"), "left")
           .groupBy("year")
           .agg(F.count("*").alias("zone_rows"),
                F.sum((F.col("match_method") == "nws_file").cast("int")).alias("matched_nws_file"),
                F.sum((F.col("match_method") == "county_name").cast("int")).alias("matched_county_name"),
                F.sum(F.col("match_method").isNotNull().cast("int")).alias("matched_total"))
           .withColumn("match_rate", F.round(F.col("matched_total") / F.col("zone_rows"), 4))
           .orderBy("year"))
write_csv(zm, f"{BASE}/results/phase2/zone_match_rate")
zm_rows = zm.collect()

# ============================================================================ STEP 2: silver storms
st = storms
tz = F.upper(F.trim("CZ_TIMEZONE"))
tz_num = F.regexp_extract(tz, r"([+-]?\d+)$", 1)
tz_abbr = F.regexp_extract(tz, r"^([A-Z]+)", 1)
st = st.withColumn("tz_offset_h", F.when(tz_num != "", tz_num.cast("int")).otherwise(as_map(TZ_ABBR)[tz_abbr]))


def local_ts(prefix):
    ym, d, t = F.col(f"{prefix}_YEARMONTH"), F.col(f"{prefix}_DAY"), F.col(f"{prefix}_TIME")
    s = F.format_string("%04d-%02d-%02d %02d:%02d:00",
                        (ym / 100).cast("int"), ym % 100, d, (t / 100).cast("int"), t % 100)
    return F.to_timestamp(s, "yyyy-MM-dd HH:mm:ss")


def to_utc(c):
    return F.to_timestamp(F.unix_timestamp(c) - F.col("tz_offset_h") * 3600)


st = (st.withColumn("begin_local", local_ts("BEGIN")).withColumn("end_local", local_ts("END"))
        .withColumn("begin_utc", to_utc("begin_local")).withColumn("end_utc", to_utc("end_local"))
        .withColumn("duration_hours", (F.unix_timestamp("end_utc") - F.unix_timestamp("begin_utc")) / 3600.0))
txt_day = F.substring("BEGIN_DATE_TIME", 1, 2).cast("int")
txt_hhmm = F.regexp_replace(F.substring("BEGIN_DATE_TIME", 11, 5), ":", "").cast("int")
st = st.withColumn("time_check_ok", (txt_day == F.col("BEGIN_DAY")) & (txt_hhmm == F.col("BEGIN_TIME")))

mcc = (spark.read.parquet(f"{BASE}/bronze/mcc")
       .select(F.lpad(F.trim("County_FIPS"), 5, "0").alias("fips_code"),
               F.col("Customers").cast("long").alias("mcc_customers")))
mcc_set = mcc.select(F.col("fips_code").alias("county_fips")).withColumn("in_mcc", F.lit(True))
zc = zone_county.select("zone_key", "county_fips", "match_method").dropDuplicates(["zone_key", "county_fips"])

county_rows = (st.where(F.col("CZ_TYPE") == "C").withColumn("county_fips", F.col("cz_key"))
                 .withColumn("match_method", F.lit("county_filed")))
zone_rows = (st.where(F.col("CZ_TYPE") == "Z")
               .join(F.broadcast(zc), F.col("cz_key") == F.col("zone_key")).drop("zone_key"))
mapped = (county_rows.unionByName(zone_rows).dropDuplicates(["EVENT_ID", "county_fips"])
          .join(F.broadcast(mcc_set), "county_fips", "left").fillna({"in_mcc": False}))

dmg = F.upper(F.trim("DAMAGE_PROPERTY"))
dmg_num = F.regexp_extract(dmg, r"^([0-9.]+)", 1)
dmg_mult = (F.when(dmg.endswith("K"), 1e3).when(dmg.endswith("M"), 1e6)
             .when(dmg.endswith("B"), 1e9).otherwise(1.0))
silver_storms = mapped.select(
    "EVENT_ID", "EPISODE_ID", "EVENT_TYPE", "county_fips", "STATE_FIPS", "STATE",
    F.col("CZ_TYPE").alias("cz_type"), "cz_key", "match_method", "in_mcc",
    "begin_utc", "end_utc", "duration_hours", "tz_offset_h",
    F.hour("begin_local").alias("begin_local_hour"), F.month("begin_local").alias("begin_local_month"),
    F.when(F.col("EVENT_TYPE").isin(WIND_TYPES), F.col("MAGNITUDE")).alias("wind_kts"),
    F.when(F.col("EVENT_TYPE") == "Hail", F.col("MAGNITUDE")).alias("hail_in"),
    F.regexp_extract("TOR_F_SCALE", r"(\d)", 1).cast("int").alias("tor_ef"),
    "TOR_LENGTH", "TOR_WIDTH",
    (F.when(dmg_num != "", dmg_num.cast("double")) * dmg_mult).alias("damage_property_usd"),  # analysis only
    "time_check_ok", F.year("begin_utc").alias("year"))
silver_storms.write.mode("overwrite").partitionBy("year").parquet(f"{BASE}/silver/storms")
ss = spark.read.parquet(f"{BASE}/silver/storms")
n_ss = ss.count()
step("silver_storms", n_ss)

# ============================================================================ STEP 3: county denominators
# Facts per county over ALL bronze years, so every run (any --years) uses the same counts.
bronze_all = spark.read.parquet(f"{BASE}/bronze/eaglei_outages")
facts = (bronze_all.groupBy("fips_code")
         .agg(F.first("county", ignorenulls=True).alias("county"),
              F.count("*").alias("readings_all_years"),
              F.max("customers_out").alias("max_customers_out"),
              F.min("year").alias("first_year"), F.max("year").alias("last_year"))
         .withColumn("state_fips", F.substring("fips_code", 1, 2))
         .withColumn("state_abbr", abbr_map[F.col("state_fips")]))
try:
    raw_census = spark.read.option("header", True).csv(f"{BASE}/{a.census_file}")
    # the file holds one count per county: households (ACS) or population (estimates file)
    count_col = "households" if "households" in raw_census.columns else "population"
    census = raw_census.select(F.lpad(F.trim("county_fips"), 5, "0").alias("fips_code"),
                               F.col(count_col).cast("double").alias("households"))
    census.limit(1).count()
    have_census = True
    print(f"Census file: {a.census_file} (count used: {count_col})")
except Exception as e:
    print(f"WARNING: no Census file at {BASE}/{a.census_file} ({type(e).__name__}); using MCC only")
    census = spark.createDataFrame([], "fips_code string, households double")
    have_census = False

c = (facts.join(mcc, "fips_code", "left").join(census, "fips_code", "left")
          .withColumn("mcc_per_household", F.col("mcc_customers") / F.col("households")))
# trusted counties: MCC present, outages never above MCC, and MCC per Census unit within
# a factor of 3 of the national median (works for households or population)
plausible = c.where(F.col("mcc_customers").isNotNull() & (F.col("households") > 0)
                    & (F.col("max_customers_out") <= F.col("mcc_customers")))
med = plausible.agg(F.percentile_approx("mcc_per_household", 0.5).alias("m")).first()["m"] or 1.0
trusted = plausible.where(F.col("mcc_per_household").between(med / 3, med * 3))
national = trusted.agg(F.percentile_approx("mcc_per_household", 0.5).alias("r")).first()["r"]
by_state = (trusted.groupBy("state_fips")
            .agg(F.percentile_approx("mcc_per_household", 0.5).alias("state_ratio"),
                 F.count("*").alias("state_trusted_counties")))
c = (c.join(F.broadcast(by_state), "state_fips", "left")
      .withColumn("ratio_used", F.when(F.col("state_trusted_counties") >= 5, F.col("state_ratio"))
                                 .otherwise(F.lit(national)))
      .withColumn("est_customers", F.round(F.col("households") * F.col("ratio_used"))))
mcc_bad = (F.col("mcc_customers").isNull()
           | (F.col("mcc_customers") < a.replace_if_under * F.col("est_customers"))
           | (F.col("max_customers_out") > a.replace_if_over * F.col("mcc_customers")))
c = (c.withColumn("mcc_suspect", F.coalesce(mcc_bad, F.lit(False)) | F.col("mcc_customers").isNull())
      .withColumn("denominator", F.when(~F.col("mcc_suspect"), F.col("mcc_customers"))
                                  .when(F.col("est_customers").isNotNull(), F.col("est_customers")))
      .withColumn("denominator_source", F.when(~F.col("mcc_suspect"), "mcc")
                                         .when(F.col("est_customers").isNotNull(), "census_estimate")
                                         .otherwise("none"))
      .withColumn("max_pct_out", F.col("max_customers_out") / F.col("denominator"))
      .withColumn("reason", F.when(F.col("denominator").isNull(), "no_denominator")
                             .when(F.col("max_pct_out") > a.replace_if_over, "outages_exceed_2x_denominator"))
      .withColumn("denominator_ok", F.col("reason").isNull()))
cq_cols = ["fips_code", "state_abbr", "county", "mcc_customers", "households", "ratio_used",
           "est_customers", "mcc_suspect", "denominator", "denominator_source",
           "readings_all_years", "max_customers_out", "max_pct_out",
           "first_year", "last_year", "denominator_ok", "reason"]
c.select(*cq_cols).coalesce(1).write.mode("overwrite").parquet(f"{BASE}/silver/county_quality")
cq = spark.read.parquet(f"{BASE}/silver/county_quality")
n_cq = cq.count()
step("county_denominators", n_cq, note="census file used" if have_census else "no census file")

# ============================================================================ STEP 4: silver outages
o = spark.read.parquet(f"{BASE}/bronze/eaglei_outages").where(F.col("year").isin(YEARS))
n_out_bronze = o.count()
step("load_outages", n_out_bronze)

den = cq.select("fips_code", "mcc_customers", "denominator", "denominator_source", "denominator_ok")
o = (o.groupBy("fips_code", "run_start_time")
       .agg(F.max("customers_out").alias("customers_out"), F.first("county").alias("county"),
            F.first("state").alias("state"), F.first("year").alias("year"))
       .join(F.broadcast(den), "fips_code", "left")
       .withColumn("state_fips", F.substring("fips_code", 1, 2))
       .withColumn("state_abbr", abbr_map[F.col("state_fips")])
       .withColumn("pct_out", F.col("customers_out") / F.col("denominator"))
       .withColumn("pct_out_capped", F.least(F.col("pct_out"), F.lit(1.0)))
       .withColumn("pct_out_over_100", F.col("pct_out") > 1.0))

w = Window.partitionBy("fips_code").orderBy("run_start_time")
ts = F.unix_timestamp("run_start_time")
o = (o.withColumn("mins_since_prev", (ts - F.lag(ts).over(w)) / 60.0)
      .withColumn("new_run", (F.lag("customers_out").over(w).isNull()
                              | (F.col("customers_out") != F.lag("customers_out").over(w))
                              | (F.col("mins_since_prev") > a.run_gap_min)).cast("int"))
      .withColumn("run_id", F.sum("new_run").over(w.rowsBetween(Window.unboundedPreceding, 0))))
wr = Window.partitionBy("fips_code", "run_id")
o = (o.withColumn("run_hours", (F.max(ts).over(wr) - F.min(ts).over(wr)) / 3600.0 + 0.25)
      .withColumn("stale_map", F.col("run_hours") > a.stale_days * 24).drop("new_run"))

cov = (spark.read.parquet(f"{BASE}/bronze/coverage_history")
       .select(F.year(F.to_date("year", "M/d/yy")).alias("year"), F.trim("state").alias("state_abbr"),
               F.col("min_pct_covered").cast("double").alias("cov_min_pct"),
               F.col("max_pct_covered").cast("double").alias("cov_max_pct")))
mcc_counties = (mcc.withColumn("state_fips", F.substring("fips_code", 1, 2))
                   .groupBy("state_fips").agg(F.count("*").alias("mcc_counties")))
rep = (spark.read.parquet(f"{BASE}/bronze/eaglei_outages").where(F.col("year").isin(YEARS))
       .withColumn("state_fips", F.substring("fips_code", 1, 2))
       .groupBy("year", "state_fips").agg(F.countDistinct("fips_code").alias("counties_reporting"))
       .join(mcc_counties, "state_fips", "left")
       .withColumn("reporting_share", F.col("counties_reporting") / F.col("mcc_counties"))
       .withColumn("state_abbr", abbr_map[F.col("state_fips")]))
coverage = (rep.join(cov, ["year", "state_abbr"], "left")
               .withColumn("coverage_source", F.when(F.col("cov_max_pct").isNotNull(), "coverage_history")
                                               .otherwise("reporting_share"))
               .withColumn("low_coverage", F.when(F.col("cov_max_pct").isNotNull(),
                                                  F.col("cov_max_pct") < a.low_coverage)
                                            .otherwise(F.col("reporting_share") < a.low_coverage)))
coverage.write.mode("overwrite").partitionBy("year").parquet(f"{BASE}/silver/coverage_by_state_year")
coverage = spark.read.parquet(f"{BASE}/silver/coverage_by_state_year").where(F.col("year").isin(YEARS))

o = o.join(F.broadcast(coverage.select("year", "state_fips", "low_coverage", "coverage_source")),
           ["year", "state_fips"], "left")
(o.select("fips_code", "county", "state", "state_fips", "state_abbr", "run_start_time",
          "customers_out", "mcc_customers", "denominator", "denominator_source", "denominator_ok",
          "pct_out", "pct_out_capped", "pct_out_over_100",
          "mins_since_prev", "run_id", "run_hours", "stale_map", "low_coverage", "coverage_source", "year")
  .write.mode("overwrite").partitionBy("year").parquet(f"{BASE}/silver/outages"))
so = spark.read.parquet(f"{BASE}/silver/outages").where(F.col("year").isin(YEARS))
n_so = so.count()
step("silver_outages", n_so, note="dedupe + denominator join + per-county windows + coverage + write")

# ============================================================================ STEP 5: EDA aggregates
E = f"{BASE}/results/phase2/eda"
write_csv(so.groupBy("year", F.month("run_start_time").alias("month"))
            .agg(F.count("*").alias("readings"),
                 F.sum((F.col("pct_out") >= 0.01).cast("int")).alias("readings_ge_1pct"),
                 F.countDistinct("fips_code").alias("counties_reporting"),
                 F.sum(F.col("customers_out") * 0.25).alias("customer_hours_out"))
            .orderBy("year", "month"), f"{E}/outages_by_month")
gap_bucket = (F.when(F.col("mins_since_prev").isNull(), "first reading")
               .when(F.col("mins_since_prev") <= 15, "15 min (no gap)")
               .when(F.col("mins_since_prev") <= 60, "30-60 min")
               .when(F.col("mins_since_prev") <= 360, "1-6 h")
               .when(F.col("mins_since_prev") <= 1440, "6-24 h")
               .when(F.col("mins_since_prev") <= 10080, "1-7 days")
               .otherwise("over 7 days"))
write_csv(so.groupBy("year", gap_bucket.alias("gap")).count().orderBy("year", "gap"), f"{E}/gap_sizes")
flags = (so.groupBy("year").agg(
            F.count("*").alias("readings"),
            F.sum(F.col("stale_map").cast("int")).alias("stale_readings"),
            F.countDistinct(F.when(F.col("stale_map"), F.col("fips_code"))).alias("stale_counties"),
            F.sum(F.col("low_coverage").cast("int")).alias("low_coverage_readings"),
            F.sum(F.col("mcc_customers").isNull().cast("int")).alias("no_mcc_readings"),
            F.sum((F.col("denominator_source") == "census_estimate").cast("int")).alias("census_denominator_readings"),
            F.sum((~F.col("denominator_ok")).cast("int")).alias("unreliable_county_readings"),
            F.sum(F.col("pct_out_over_100").cast("int")).alias("pct_over_100_readings"))
         .orderBy("year"))
write_csv(flags, f"{E}/flags_by_year")
write_csv(coverage.orderBy("year", "state_abbr"), f"{E}/coverage_by_state_year")
# county customer counts: what was replaced, what is still unreliable
write_csv(cq.groupBy("denominator_source", "denominator_ok")
            .agg(F.count("*").alias("counties"), F.sum("readings_all_years").alias("readings"))
            .orderBy("denominator_source", "denominator_ok"), f"{E}/county_denominators_summary")
write_csv(cq.where(F.col("denominator_source") != "mcc").orderBy(F.desc("readings_all_years")),
          f"{E}/county_denominators_replaced")
write_csv(cq.where(~F.col("denominator_ok")).orderBy(F.desc("readings_all_years")),
          f"{E}/county_quality_unreliable")
write_csv(cq.groupBy("state_abbr")
            .agg(F.count("*").alias("counties"),
                 F.sum((F.col("denominator_source") == "census_estimate").cast("int")).alias("census_estimate"),
                 F.sum((~F.col("denominator_ok")).cast("int")).alias("unreliable"))
            .where("census_estimate > 0 OR unreliable > 0")
            .orderBy(F.desc("census_estimate")), f"{E}/county_quality_by_state")
R = f"{BASE}/results/phase2"
write_csv(ss.groupBy("year", "EVENT_TYPE").agg(F.countDistinct("EVENT_ID").alias("events"),
                                              F.count("*").alias("event_county_rows"))
            .orderBy("year", F.desc("events")), f"{R}/silver_storms_by_type_year")
write_csv(ss.groupBy("year", "begin_local_month").agg(F.countDistinct("EVENT_ID").alias("events"))
            .orderBy("year", "begin_local_month"), f"{R}/silver_storms_by_month")
write_csv(ss.groupBy("year", "match_method").count().orderBy("year", "match_method"),
          f"{R}/silver_storms_by_match_method")
step("eda_aggregates")

# ============================================================================ summaries
chk = ss.agg(F.countDistinct("EVENT_ID").alias("events"),
             F.sum(F.col("begin_utc").isNull().cast("int")).alias("bad_begin"),
             F.sum(F.col("tz_offset_h").isNull().cast("int")).alias("bad_tz"),
             F.sum((~F.col("time_check_ok")).cast("int")).alias("time_mismatch"),
             F.sum((F.col("duration_hours") < 0).cast("int")).alias("neg_dur"),
             F.sum((~F.col("in_mcc")).cast("int")).alias("not_in_mcc")).first()
fl = flags.agg(*[F.sum(c).alias(c) for c in ["readings", "stale_readings", "low_coverage_readings",
                                              "no_mcc_readings", "pct_over_100_readings",
                                              "census_denominator_readings",
                                              "unreliable_county_readings"]]).first()
src = {r["denominator_source"]: r["count"] for r in cq.groupBy("denominator_source").count().collect()}
n_bad_cty = cq.where(~F.col("denominator_ok")).count()
bad_ids = cq.where(~F.col("denominator_ok")).select(F.col("fips_code").alias("county_fips"))
n_st_bad = ss.join(F.broadcast(bad_ids), "county_fips").count()
zt = [r for r in zm_rows]
z_all = sum(r["zone_rows"] for r in zt)
z_ok = sum(r["matched_total"] for r in zt)

print("\n===== PHASE 2 SUMMARY =====")
print(f"run {RUN_ID}  label '{a.label}'  outage years {a.years}")
print(f"zone mapping: {z_ok:,} of {z_all:,} zone-filed storm rows matched ({z_ok / max(z_all, 1):.1%})")
print(f"storms: {n_storms_bronze:,} bronze events -> {n_storms_rel:,} outage-relevant -> "
      f"{chk['events']:,} events in {n_ss:,} event-county rows")
print(f"  checks: unparsed begin {chk['bad_begin']:,} | unknown tz {chk['bad_tz']:,} | "
      f"text-time mismatch {chk['time_mismatch']:,} | negative duration {chk['neg_dur']:,} | "
      f"county not in MCC {chk['not_in_mcc']:,}")
print(f"outages: {n_out_bronze:,} bronze readings -> {n_so:,} silver "
      f"({n_out_bronze - n_so:,} duplicates removed)")
print(f"  stale map {fl['stale_readings']:,} ({fl['stale_readings'] / max(fl['readings'], 1):.2%}) | "
      f"low coverage {fl['low_coverage_readings']:,} | no MCC {fl['no_mcc_readings']:,} | "
      f"pct_out > 100% (after fix) {fl['pct_over_100_readings']:,}")
print(f"customer counts: {src.get('mcc', 0):,} counties MCC | {src.get('census_estimate', 0):,} Census estimate | "
      f"{src.get('none', 0):,} none" + ("" if have_census else "   (NO CENSUS FILE: MCC only)"))
print(f"  readings using the Census estimate: {fl['census_denominator_readings']:,} | "
      f"still unreliable: {n_bad_cty:,} counties, {fl['unreliable_county_readings']:,} readings "
      f"({fl['unreliable_county_readings'] / max(fl['readings'], 1):.2%}), "
      f"{n_st_bad:,} of {n_ss:,} storm-county rows ({n_st_bad / max(n_ss, 1):.2%})")

# ============================================================================ timing log
cluster = {"cluster_name": dataproc_attr("dataproc-cluster-name"),
           "worker_count": dataproc_attr("dataproc-worker-count"),
           "default_parallelism": sc.defaultParallelism,
           "executor_instances": spark.conf.get("spark.executor.instances", ""),
           "executor_cores": spark.conf.get("spark.executor.cores", ""),
           "executor_memory": spark.conf.get("spark.executor.memory", ""),
           "spark_version": spark.version}
total = round(time.time() - T0, 1)
rows = [(RUN_ID, a.label, a.years, t["step"], float(t["seconds"]),
         int(t["rows"]) if t["rows"] is not None else None, t["note"],
         cluster["cluster_name"], cluster["worker_count"], str(cluster["default_parallelism"]),
         sc.applicationId) for t in TIMINGS]
rows.append((RUN_ID, a.label, a.years, "TOTAL", float(total), n_so, "", cluster["cluster_name"],
             cluster["worker_count"], str(cluster["default_parallelism"]), sc.applicationId))
schema = ("run_id string, label string, outage_years string, step string, seconds double, rows long, "
          "note string, cluster_name string, worker_count string, default_parallelism string, "
          "spark_app_id string")
write_csv(spark.createDataFrame(rows, schema), f"{BASE}/results/benchmarks/phase2/{RUN_ID}")

print("\n===== TIMING =====")
print(json.dumps(cluster))
for t in TIMINGS:
    print(f"{t['step']:<16}{t['seconds']:>10,.1f} s   {'' if t['rows'] is None else format(t['rows'], ',')}")
print(f"{'TOTAL':<16}{total:>10,.1f} s")
print(f"saved to {BASE}/results/benchmarks/phase2/{RUN_ID}/")
spark.stop()
