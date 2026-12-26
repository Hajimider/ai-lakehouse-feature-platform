-- Iceberg DDL & Spark SQL Mapping Script (Spec Section 6)
-- Execute in a Spark session configured with Iceberg SparkCatalog `local`.
-- Input Parquet files are projected from a verified manifest into `work/spark_input/`.

SET spark.sql.session.timeZone=UTC;

CREATE NAMESPACE IF NOT EXISTS local.feature_lab;

CREATE OR REPLACE TABLE local.feature_lab.bronze USING iceberg
AS SELECT * FROM parquet.`work/spark_input/bronze`;

CREATE OR REPLACE TABLE local.feature_lab.silver USING iceberg
PARTITIONED BY (days(pickup_ts))
AS SELECT * FROM parquet.`work/spark_input/silver`;

CREATE OR REPLACE TABLE local.feature_lab.quarantine USING iceberg
AS SELECT * FROM parquet.`work/spark_input/quarantine`;

CREATE OR REPLACE TABLE local.feature_lab.gold USING iceberg
PARTITIONED BY (days(hour_start))
AS SELECT * FROM parquet.`work/spark_input/gold`;

-- Verification 1: Gold zone-hour count and total demand per business snapshot
SELECT snapshot_id, COUNT(*) AS zone_hours, SUM(demand) AS trips
FROM local.feature_lab.gold
GROUP BY snapshot_id;

-- Verification 2: Native Iceberg snapshots for Gold table
SELECT snapshot_id, parent_id, committed_at
FROM local.feature_lab.gold.snapshots
ORDER BY committed_at DESC;

-- Verification 3: Row conservation & revenue alignment across Bronze, Silver, Quarantine, Gold
SELECT
    (SELECT COUNT(*) FROM local.feature_lab.bronze) AS bronze_rows,
    (SELECT COUNT(*) FROM local.feature_lab.silver) AS silver_rows,
    (SELECT COUNT(*) FROM local.feature_lab.quarantine) AS quarantine_rows,
    (SELECT SUM(demand) FROM local.feature_lab.gold) AS gold_demand_sum,
    (SELECT ROUND(SUM(fare_amount), 2) FROM local.feature_lab.silver) AS silver_fare_sum,
    (SELECT ROUND(SUM(fare_sum), 2) FROM local.feature_lab.gold) AS gold_fare_sum;
