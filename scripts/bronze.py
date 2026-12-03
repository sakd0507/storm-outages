"""
Phase 1 - Bronze job: raw CSVs -> typed Parquet, partitioned by year.

Reads from  gs://<bucket>/raw/...
Writes to   gs://<bucket>/bronze/...
  bronze/eaglei_outages/year=YYYY/   15-minute county outage readings
  bronze/storm_events/year=YYYY/     NOAA Storm Events details
  bronze/mcc/  bronze/dqi/  bronze/coverage_history/   small supporting tables

Then prints row counts per year next to the numbers from the EAGLE-I paper.

Submit to Dataproc:
  gcloud dataproc jobs submit pyspark gs://<bucket>/scripts/bronze.py \
      --cluster=<cluster> --region=<region> -- --bucket <bucket>
Develop on one year first:
      ... -- --bucket <bucket> --years 2014
"""
import argparse

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType

parser = argparse.ArgumentParser()
parser.add_argument("--bucket", help="bucket name, without gs://")
parser.add_argument("--root", help="local folder holding raw/ instead of a bucket "
                                   "(e.g. /content/data on Colab)")
parser.add_argument("--years", default="2014-2022",
                    help="e.g. 2014-2022, or 2014 for a quick test, or 2014,2015")
args = parser.parse_args()

if "-" in args.years:
    lo, hi = map(int, args.years.split("-"))
    YEARS = list(range(lo, hi + 1))
else:
    YEARS = [int(y) for y in args.years.split(",")]

if not (args.bucket or args.root):
    parser.error("give --bucket <name> or --root <local folder>")
BASE = args.root.rstrip("/") if args.root else f"gs://{args.bucket}"
RAW = f"{BASE}/raw"
BRONZE = f"{BASE}/bronze"

spark = (SparkSession.builder.appName("bronze")
         # EAGLE-I timestamps are UTC; make Spark treat all timestamps as UTC
         .config("spark.sql.session.timeZone", "UTC")
         # overwrite only the year partitions this run writes
         .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
         .getOrCreate())


def check_columns(df, required, name):
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise ValueError(f"{name}: missing columns {missing}. Found: {df.columns}")


# ---------------------------------------------------------------------------
# 1) EAGLE-I outage readings
#    Every column is read as text first, so nothing is guessed. Then each
#    column is cast explicitly. fips_code stays text and is padded to 5
#    characters, so Alabama's 01xxx codes keep their leading zero.
# ---------------------------------------------------------------------------
EAG_COLS = ["fips_code", "county", "state", "customers_out", "run_start_time"]


def read_outage_year(y):
    # read each year on its own: column names can differ between years
    df = (spark.read
          .option("header", True)
          .option("inferSchema", False)     # everything arrives as string
          .csv(f"{RAW}/eaglei/eaglei_outages_{y}.csv"))
    # some EAGLE-I years name the count column "sum" instead of "customers_out"
    if "customers_out" not in df.columns and "sum" in df.columns:
        df = df.withColumnRenamed("sum", "customers_out")
    check_columns(df, EAG_COLS, f"EAGLE-I {y}")
    print(f"EAGLE-I {y} columns: {df.columns}")
    return df.select(*EAG_COLS)


eag = read_outage_year(YEARS[0])
for y in YEARS[1:]:
    eag = eag.unionByName(read_outage_year(y))

eag = (eag.select(
           F.lpad(F.trim("fips_code"), 5, "0").alias("fips_code"),          # text, 5 chars
           F.trim("county").alias("county"),
           F.trim("state").alias("state"),
           F.col("customers_out").cast("double").cast("long").alias("customers_out"),
           F.to_timestamp("run_start_time").alias("run_start_time"))       # UTC
       .withColumn("year", F.year("run_start_time")))

(eag.write.mode("overwrite")
    .partitionBy("year")
    .parquet(f"{BRONZE}/eaglei_outages"))

# ---------------------------------------------------------------------------
# 2) NOAA Storm Events details (gzipped CSVs; narratives contain commas,
#    quotes and line breaks, hence multiLine + escape)
# ---------------------------------------------------------------------------
storm_files = [f"{RAW}/storm_events/details/StormEvents_details-ftp_v1.0_d{y}_c*.csv.gz"
               for y in YEARS]
st = (spark.read
      .option("header", True)
      .option("inferSchema", False)
      .option("multiLine", True)
      .option("escape", '"')
      .csv(storm_files))

INT_COLS = ["BEGIN_YEARMONTH", "BEGIN_DAY", "BEGIN_TIME",
            "END_YEARMONTH", "END_DAY", "END_TIME",
            "EPISODE_ID", "EVENT_ID", "YEAR",
            "INJURIES_DIRECT", "INJURIES_INDIRECT", "DEATHS_DIRECT", "DEATHS_INDIRECT"]
DOUBLE_COLS = ["MAGNITUDE", "TOR_LENGTH", "TOR_WIDTH",
               "BEGIN_RANGE", "END_RANGE", "BEGIN_LAT", "BEGIN_LON", "END_LAT", "END_LON"]
# codes stay text with leading zeros: state 2 digits, county/zone 3 digits
check_columns(st, INT_COLS + ["STATE_FIPS", "CZ_FIPS", "CZ_TYPE", "CZ_TIMEZONE",
                              "EVENT_TYPE", "DAMAGE_PROPERTY", "TOR_F_SCALE"], "NOAA")

for c in INT_COLS:
    st = st.withColumn(c, F.col(c).cast("int"))
for c in DOUBLE_COLS:
    if c in st.columns:
        st = st.withColumn(c, F.col(c).cast("double"))
st = (st.withColumn("STATE_FIPS", F.lpad(F.trim("STATE_FIPS"), 2, "0"))
        .withColumn("CZ_FIPS", F.lpad(F.trim("CZ_FIPS"), 3, "0"))
        .withColumn("year", F.col("YEAR")))
# DAMAGE_PROPERTY ("10.00K"), CZ_TIMEZONE ("EST-5"), TOR_F_SCALE ("EF1") stay
# text here; they are parsed in the silver job.

(st.write.mode("overwrite")
   .partitionBy("year")
   .parquet(f"{BRONZE}/storm_events"))

# ---------------------------------------------------------------------------
# 3) Supporting files: small, copied to Parquet as text columns; any FIPS-like
#    column is padded to 5 characters. Typed in the silver job.
# ---------------------------------------------------------------------------
for name in ["MCC", "DQI", "coverage_history"]:
    df = (spark.read.option("header", True).option("inferSchema", False)
          .csv(f"{RAW}/eaglei/{name}.csv"))
    for c in df.columns:
        if "fips" in c.lower():
            df = df.withColumn(c, F.lpad(F.trim(c), 5, "0"))
    df.coalesce(1).write.mode("overwrite").parquet(f"{BRONZE}/{name.lower()}")
    print(f"{name}: {df.count():,} rows, columns {df.columns}")

# ---------------------------------------------------------------------------
# 4) Row-count check (read back from Parquet)
# ---------------------------------------------------------------------------
PAPER = {2014: 1_689_461, 2022: 25_796_466}   # from the EAGLE-I paper
PAPER_TOTAL = 165_032_026                     # 2014-2022

counts = {r["year"]: r["count"] for r in
          spark.read.parquet(f"{BRONZE}/eaglei_outages")
               .where(F.col("year").isin(YEARS))
               .groupBy("year").count().collect()}
storm_counts = {r["year"]: r["count"] for r in
                spark.read.parquet(f"{BRONZE}/storm_events")
                     .where(F.col("year").isin(YEARS))
                     .groupBy("year").count().collect()}

print("\n===== ROW COUNTS =====")
print(f"{'year':>6} {'EAGLE-I rows':>14} {'paper':>14} {'diff':>10} {'NOAA events':>12}")
for y in sorted(set(counts) | set(storm_counts)):
    n = counts.get(y, 0)
    p = PAPER.get(y)
    diff = f"{n - p:+,}" if p else ""
    print(f"{y:>6} {n:>14,} {(f'{p:,}' if p else ''):>14} {diff:>10} {storm_counts.get(y, 0):>12,}")
total = sum(counts.values())
print(f"{'total':>6} {total:>14,}", end="")
if set(range(2014, 2023)) <= set(YEARS):
    print(f" {PAPER_TOTAL:>14,} {total - PAPER_TOTAL:>+10,}")
else:
    print("   (paper total only applies to the full 2014-2022 run)")

# save the table to the bucket as well, so it can be read without the logs:
#   <bucket>/results/row_counts/   (one CSV, one row per year)
rows = [(y, counts.get(y, 0), PAPER.get(y), storm_counts.get(y, 0))
        for y in sorted(set(counts) | set(storm_counts))]
(spark.createDataFrame(rows, "year int, eaglei_rows long, paper_rows long, noaa_events long")
      .withColumn("diff", F.col("eaglei_rows") - F.col("paper_rows"))
      .coalesce(1).write.mode("overwrite").option("header", True)
      .csv(f"{BASE}/results/row_counts"))
print(f"Row counts saved to {BASE}/results/row_counts/")

# quality checks worth a line on the slide
# rows with an unparsed timestamp have no year, so check them separately
# (they land in year=__HIVE_DEFAULT_PARTITION__)
bad = (spark.read.parquet(f"{BRONZE}/eaglei_outages")
       .where(F.col("year").isin(YEARS) | F.col("year").isNull())
       .agg(F.sum(F.col("run_start_time").isNull().cast("int")).alias("bad_time"),
            F.sum(F.col("customers_out").isNull().cast("int")).alias("bad_count"),
            F.sum((F.length("fips_code") != 5).cast("int")).alias("bad_fips"))
       .first())
print(f"\nUnparsed timestamps: {bad['bad_time']:,}  "
      f"unparsed customers_out: {bad['bad_count']:,}  "
      f"fips_code not 5 chars: {bad['bad_fips']:,}")

spark.stop()
