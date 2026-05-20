"""
Glue Spark ETL PoC Job
Validates: Glue Catalog → Spark SQL → CSV/Parquet → S3
"""
import sys
from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum as spark_sum, avg, max as spark_max

args = getResolvedOptions(sys.argv, ["JOB_NAME", "bucket_name", "glue_db"])
BUCKET = args["bucket_name"]
DB = args["glue_db"]
OUTPUT_BASE = f"s3://{BUCKET}/output/glue"

spark = SparkSession.builder \
    .config("spark.sql.catalogImplementation", "hive") \
    .enableHiveSupport() \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ── 1. Read from Glue Catalog ────────────────────────────────────────────────
print(f"[1] Reading table {DB}.sales from Glue Catalog")
df = spark.table(f"{DB}.sales")
df.printSchema()
print(f"    Row count: {df.count():,}")

df.createOrReplaceTempView("sales")

# ── 2. Spark SQL: daily aggregation ─────────────────────────────────────────
print("[2] Running Spark SQL: daily aggregation")
daily = spark.sql("""
    SELECT
        created_at,
        COUNT(*)          AS cnt,
        SUM(amount)       AS total_amount,
        AVG(amount)       AS avg_amount,
        MAX(amount)       AS max_amount
    FROM sales
    GROUP BY created_at
    ORDER BY created_at
""")
daily.show(5)

# ── 3. Spark SQL: category × region breakdown ────────────────────────────────
print("[3] Running Spark SQL: category x region breakdown")
breakdown = spark.sql("""
    SELECT
        category,
        region,
        COUNT(*)    AS cnt,
        SUM(amount) AS total
    FROM sales
    GROUP BY category, region
    ORDER BY total DESC
""")
breakdown.show(10)

# ── 4. Spark SQL: self-join (validate join support) ─────────────────────────
print("[4] Running Spark SQL: self-join")
top10 = spark.sql("""
    SELECT a.id, a.name, a.amount, a.category
    FROM sales a
    JOIN (
        SELECT category, AVG(amount) AS avg_amt
        FROM sales
        GROUP BY category
    ) b ON a.category = b.category
    WHERE a.amount > b.avg_amt
    ORDER BY a.amount DESC
    LIMIT 10
""")
top10.show()

# ── 5. Output CSV ────────────────────────────────────────────────────────────
print("[5] Writing daily aggregation as CSV")
daily.coalesce(1).write \
    .mode("overwrite") \
    .option("header", "true") \
    .csv(f"{OUTPUT_BASE}/csv/daily/")

print("[6] Writing full dataset as CSV")
df.coalesce(4).write \
    .mode("overwrite") \
    .option("header", "true") \
    .csv(f"{OUTPUT_BASE}/csv/full/")

# ── 6. Output Parquet ────────────────────────────────────────────────────────
print("[7] Writing full dataset as Parquet (for comparison)")
df.write \
    .mode("overwrite") \
    .parquet(f"{OUTPUT_BASE}/parquet/full/")

print("[8] Writing daily aggregation as Parquet")
daily.coalesce(1).write \
    .mode("overwrite") \
    .parquet(f"{OUTPUT_BASE}/parquet/daily/")

# ── 7. Summary ───────────────────────────────────────────────────────────────
print("\n=== PoC Validation Complete ===")
print(f"CSV output   : {OUTPUT_BASE}/csv/")
print(f"Parquet output: {OUTPUT_BASE}/parquet/")
print("All Spark SQL queries executed successfully.")
