"""
Glue Spark ETL — S3 Tables (Iceberg) PoC
验证：CSV → S3 Tables(Iceberg) → Spark SQL 查询 → Time Travel
"""
import sys
from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession

args = getResolvedOptions(sys.argv, [
    "JOB_NAME",
    "bucket_name",
    "table_bucket_arn",
    "source_db",
])

BUCKET         = args["bucket_name"]
TABLE_BUCK_ARN = args["table_bucket_arn"]
SOURCE_DB      = args["source_db"]
CATALOG_NAME   = "s3tablesbucket"
NAMESPACE      = "poc_ns"
TABLE          = "sales"
FULL_TABLE     = f"{CATALOG_NAME}.{NAMESPACE}.{TABLE}"

spark = SparkSession.builder \
    .config(f"spark.sql.catalog.{CATALOG_NAME}",
            "org.apache.iceberg.spark.SparkCatalog") \
    .config(f"spark.sql.catalog.{CATALOG_NAME}.catalog-impl",
            "software.amazon.s3tables.iceberg.S3TablesCatalog") \
    .config(f"spark.sql.catalog.{CATALOG_NAME}.warehouse", TABLE_BUCK_ARN) \
    .config("spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions") \
    .config("spark.sql.defaultCatalog", CATALOG_NAME) \
    .enableHiveSupport() \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ── 1. 从 Glue Catalog 读取源 CSV ────────────────────────────────────────────
print(f"[1] Reading source CSV from Glue Catalog: spark_catalog.{SOURCE_DB}.{TABLE}")
source_df = spark.table(f"spark_catalog.{SOURCE_DB}.{TABLE}")
source_df.printSchema()
print(f"    Row count: {source_df.count():,}")

# ── 2. 在 S3 Tables 中创建 Iceberg 表 ────────────────────────────────────────
print(f"[2] Creating Iceberg table: {FULL_TABLE}")
spark.sql(f"DROP TABLE IF EXISTS {FULL_TABLE}")
spark.sql(f"""
    CREATE TABLE {FULL_TABLE} (
        id         BIGINT,
        name       STRING,
        amount     DOUBLE,
        category   STRING,
        region     STRING,
        created_at STRING
    )
    USING iceberg
    PARTITIONED BY (category)
""")
print("    Table created.")

# ── 3. 写入数据到 S3 Tables ──────────────────────────────────────────────────
print("[3] Writing data to S3 Tables (Iceberg)...")
source_df.writeTo(FULL_TABLE).append()
print(f"    Write complete.")

# ── 4. Spark SQL 基本查询验证 ────────────────────────────────────────────────
print("[4] Spark SQL: row count verification")
count_result = spark.sql(f"SELECT COUNT(*) AS total FROM {FULL_TABLE}")
count_result.show()

print("[5] Spark SQL: aggregation by category & region")
agg = spark.sql(f"""
    SELECT
        category,
        region,
        COUNT(*)    AS cnt,
        SUM(amount) AS total_amount,
        AVG(amount) AS avg_amount
    FROM {FULL_TABLE}
    GROUP BY category, region
    ORDER BY total_amount DESC
""")
agg.show(10)

print("[6] Spark SQL: top 5 by amount")
top5 = spark.sql(f"""
    SELECT id, name, amount, category, region
    FROM {FULL_TABLE}
    ORDER BY amount DESC
    LIMIT 5
""")
top5.show()

# ── 5. 增量写入（模拟追加场景）──────────────────────────────────────────────
print("[7] Appending 1000 more rows to simulate incremental load...")
incremental_df = source_df.limit(1000)
incremental_df.writeTo(FULL_TABLE).append()

count_after = spark.sql(f"SELECT COUNT(*) AS total FROM {FULL_TABLE}").collect()[0][0]
print(f"    Row count after append: {count_after:,}")

# ── 6. Iceberg Snapshot / Time Travel ───────────────────────────────────────
print("[8] Iceberg snapshots (time travel history):")
spark.sql(f"SELECT snapshot_id, committed_at, operation FROM {CATALOG_NAME}.{NAMESPACE}.{TABLE}.snapshots") \
    .show(truncate=False)

# Time travel: read the first snapshot
first_snapshot = spark.sql(
    f"SELECT snapshot_id FROM {CATALOG_NAME}.{NAMESPACE}.{TABLE}.snapshots ORDER BY committed_at LIMIT 1"
).collect()

if first_snapshot:
    sid = first_snapshot[0][0]
    print(f"[9] Time Travel: reading snapshot_id={sid}")
    spark.sql(f"""
        SELECT COUNT(*) AS rows_at_first_snapshot
        FROM {FULL_TABLE}
        VERSION AS OF {sid}
    """).show()

# ── 7. Iceberg 表元数据 ──────────────────────────────────────────────────────
print("[10] Iceberg table metadata:")
spark.sql(f"SELECT * FROM {CATALOG_NAME}.{NAMESPACE}.{TABLE}.files LIMIT 5") \
    .select("file_path", "file_format", "record_count", "file_size_in_bytes") \
    .show(truncate=False)

print("\n=== S3 Tables PoC Complete ===")
print(f"Table: {FULL_TABLE}")
print("Validated: CREATE / WRITE / SQL query / APPEND / TIME TRAVEL")
