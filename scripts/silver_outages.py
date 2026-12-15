"""
Phase 2 - Silver outages: bronze EAGLE-I readings -> cleaned readings with percent out and flags.

Steps (execution plan, Phase 2):
  1. Percent out = customers_out / modeled customers (MCC.csv).
  2. Remove duplicate readings (same county, same 15-minute time).
  3. Time since the previous reading in the county (used for data-gap analysis and,
     in Phase 3, the one-hour gap rule).
  4. Stale-map flag: runs of the same non-zero value lasting more than 4 days.
  5. Coverage flags per state-year:
       - coverage_history.csv (max_pct_covered), available 2018-2022 only;
       - reporting share = counties with any reading / counties in MCC, all years
         (a proxy for 2014-2017, where coverage_history has no rows).

Reads   <base>/bronze/eaglei_outages/, bronze/mcc/, bronze/coverage_history/
Writes  <base>/silver/outages/year=YYYY/
        <base>/silver/coverage_by_state_year/
        <base>/results/phase2/eda/*.csv   (small aggregates for the EDA charts)

Submit:  gcloud dataproc jobs submit pyspark gs://<bucket>/scripts/silver_outages.py \
           --cluster=<cluster> --region=<region> -- --bucket <bucket> --years 2014
"""
import argparse
from pyspark.sql import SparkSession, functions as F, Window

p = argparse.ArgumentParser()
p.add_argument("--bucket")
p.add_argument("--root", help="local folder instead of a bucket (testing)")
p.add_argument("--years", default="2014-2022")
p.add_argument("--stale-days", type=float, default=4.0, help="stale-map run length")
p.add_argument("--run-gap-min", type=float, default=60.0,
               help="a missing stretch longer than this ends a same-value run")
p.add_argument("--low-coverage", type=float, default=0.5,
               help="flag state-years whose coverage share is below this")
a = p.parse_args()
if not (a.bucket or a.root):
    p.error("give --bucket or --root")
BASE = a.root.rstrip("/") if a.root else f"gs://{a.bucket}"
if "-" in a.years:
    lo, hi = map(int, a.years.split("-")); YEARS = list(range(lo, hi + 1))
else:
    YEARS = [int(y) for y in a.years.split(",")]

spark = (SparkSession.builder.appName("silver_outages")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
         .config("spark.sql.adaptive.enabled", "true")
         .getOrCreate())

STATE_ABBR = {"01": "AL", "02": "AK", "04": "AZ", "05": "AR", "06": "CA", "08": "CO", "09": "CT",
              "10": "DE", "11": "DC", "12": "FL", "13": "GA", "15": "HI", "16": "ID", "17": "IL",
              "18": "IN", "19": "IA", "20": "KS", "21": "KY", "22": "LA", "23": "ME", "24": "MD",
              "25": "MA", "26": "MI", "27": "MN", "28": "MS", "29": "MO", "30": "MT", "31": "NE",
              "32": "NV", "33": "NH", "34": "NJ", "35": "NM", "36": "NY", "37": "NC", "38": "ND",
              "39": "OH", "40": "OK", "41": "OR", "42": "PA", "44": "RI", "45": "SC", "46": "SD",
              "47": "TN", "48": "TX", "49": "UT", "50": "VT", "51": "VA", "53": "WA", "54": "WV",
              "55": "WI", "56": "WY", "60": "AS", "66": "GU", "69": "MP", "72": "PR", "78": "VI"}
abbr_map = F.create_map(*[x for k, v in STATE_ABBR.items() for x in (F.lit(k), F.lit(v))])

o = (spark.read.parquet(f"{BASE}/bronze/eaglei_outages")
     .where(F.col("year").isin(YEARS)))
n_in = o.count()

# ---------------- duplicates: keep the highest reading per county and time ----------------
o = (o.groupBy("fips_code", "run_start_time")
       .agg(F.max("customers_out").alias("customers_out"),
            F.first("county").alias("county"), F.first("state").alias("state"),
            F.first("year").alias("year")))

# ---------------- 1. percent out ----------------
mcc = (spark.read.parquet(f"{BASE}/bronze/mcc")
       .select(F.lpad(F.trim("County_FIPS"), 5, "0").alias("fips_code"),
               F.col("Customers").cast("long").alias("mcc_customers")))
o = (o.join(F.broadcast(mcc), "fips_code", "left")
      .withColumn("state_fips", F.substring("fips_code", 1, 2))
      .withColumn("state_abbr", abbr_map[F.col("state_fips")])
      .withColumn("pct_out", F.col("customers_out") / F.col("mcc_customers"))
      .withColumn("pct_out_over_100", F.col("pct_out") > 1.0))

# ---------------- 3 + 4. gaps and stale runs (time-ordered, per county) ----------------
w = Window.partitionBy("fips_code").orderBy("run_start_time")
ts = F.unix_timestamp("run_start_time")
o = (o.withColumn("mins_since_prev", (ts - F.lag(ts).over(w)) / 60.0)
      .withColumn("new_run", (F.lag("customers_out").over(w).isNull()
                              | (F.col("customers_out") != F.lag("customers_out").over(w))
                              | (F.col("mins_since_prev") > a.run_gap_min)).cast("int"))
      .withColumn("run_id", F.sum("new_run").over(w.rowsBetween(Window.unboundedPreceding, 0))))
wr = Window.partitionBy("fips_code", "run_id")
o = (o.withColumn("run_hours", (F.max(ts).over(wr) - F.min(ts).over(wr)) / 3600.0 + 0.25)
      .withColumn("stale_map", F.col("run_hours") > a.stale_days * 24)
      .drop("new_run"))

# ---------------- 5. coverage per state-year ----------------
cov = (spark.read.parquet(f"{BASE}/bronze/coverage_history")
       .select(F.year(F.to_date("year", "M/d/yy")).alias("year"),
               F.trim("state").alias("state_abbr"),
               F.col("min_pct_covered").cast("double").alias("cov_min_pct"),
               F.col("max_pct_covered").cast("double").alias("cov_max_pct")))
mcc_counties = (mcc.withColumn("state_fips", F.substring("fips_code", 1, 2))
                .groupBy("state_fips").agg(F.count("*").alias("mcc_counties")))
rep = (o.groupBy("year", "state_fips").agg(F.countDistinct("fips_code").alias("counties_reporting"))
         .join(mcc_counties, "state_fips", "left")
         .withColumn("reporting_share", F.col("counties_reporting") / F.col("mcc_counties"))
         .withColumn("state_abbr", abbr_map[F.col("state_fips")]))
coverage = (rep.join(cov, ["year", "state_abbr"], "left")
               .withColumn("coverage_source",
                           F.when(F.col("cov_max_pct").isNotNull(), "coverage_history")
                            .otherwise("reporting_share"))
               .withColumn("low_coverage",
                           F.when(F.col("cov_max_pct").isNotNull(), F.col("cov_max_pct") < a.low_coverage)
                            .otherwise(F.col("reporting_share") < a.low_coverage)))
coverage.write.mode("overwrite").partitionBy("year").parquet(f"{BASE}/silver/coverage_by_state_year")

o = o.join(F.broadcast(coverage.select("year", "state_fips", "low_coverage", "coverage_source")),
           ["year", "state_fips"], "left")

(o.select("fips_code", "county", "state", "state_fips", "state_abbr", "run_start_time",
          "customers_out", "mcc_customers", "pct_out", "pct_out_over_100",
          "mins_since_prev", "run_id", "run_hours", "stale_map",
          "low_coverage", "coverage_source", "year")
  .write.mode("overwrite").partitionBy("year").parquet(f"{BASE}/silver/outages"))

# ---------------- small aggregates for EDA (computed on the cluster) ----------------
s = spark.read.parquet(f"{BASE}/silver/outages").where(F.col("year").isin(YEARS))
E = f"{BASE}/results/phase2/eda"
csv = lambda df, name: df.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{E}/{name}")

csv(s.groupBy("year", F.month("run_start_time").alias("month"))
     .agg(F.count("*").alias("readings"),
          F.sum((F.col("pct_out") >= 0.01).cast("int")).alias("readings_ge_1pct"),
          F.countDistinct("fips_code").alias("counties_reporting"),
          F.sum(F.col("customers_out") * 0.25).alias("customer_hours_out"))
     .orderBy("year", "month"), "outages_by_month")

gap_bucket = (F.when(F.col("mins_since_prev").isNull(), "first reading")
               .when(F.col("mins_since_prev") <= 15, "15 min (no gap)")
               .when(F.col("mins_since_prev") <= 60, "30-60 min")
               .when(F.col("mins_since_prev") <= 360, "1-6 h")
               .when(F.col("mins_since_prev") <= 1440, "6-24 h")
               .when(F.col("mins_since_prev") <= 10080, "1-7 days")
               .otherwise("over 7 days"))
csv(s.groupBy("year", gap_bucket.alias("gap")).count().orderBy("year", "gap"), "gap_sizes")

csv(s.groupBy("year").agg(
        F.count("*").alias("readings"),
        F.sum(F.col("stale_map").cast("int")).alias("stale_readings"),
        F.countDistinct(F.when(F.col("stale_map"), F.col("fips_code"))).alias("stale_counties"),
        F.sum(F.col("low_coverage").cast("int")).alias("low_coverage_readings"),
        F.sum(F.col("mcc_customers").isNull().cast("int")).alias("no_mcc_readings"),
        F.sum(F.col("pct_out_over_100").cast("int")).alias("pct_over_100_readings"))
     .orderBy("year"), "flags_by_year")

csv(spark.read.parquet(f"{BASE}/silver/coverage_by_state_year").where(F.col("year").isin(YEARS))
         .orderBy("year", "state_abbr"), "coverage_by_state_year")

f = s.agg(F.count("*").alias("rows"),
          F.sum(F.col("stale_map").cast("int")).alias("stale"),
          F.sum(F.col("mcc_customers").isNull().cast("int")).alias("no_mcc"),
          F.sum(F.col("pct_out_over_100").cast("int")).alias("over100"),
          F.sum(F.col("low_coverage").cast("int")).alias("lowcov")).first()
print("\n===== SILVER OUTAGES =====")
print(f"bronze readings:          {n_in:,}")
print(f"silver readings:          {f['rows']:,} ({n_in - f['rows']:,} duplicate readings removed)")
print(f"stale-map readings:       {f['stale']:,} ({f['stale'] / max(f['rows'], 1):.2%})")
print(f"no MCC denominator:       {f['no_mcc']:,} | pct_out > 100%: {f['over100']:,}")
print(f"in low-coverage state-years (< {a.low_coverage:.0%}): {f['lowcov']:,}")
spark.stop()
