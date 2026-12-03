-- Team 1 / Solar ETL: PostgreSQL verification queries.
-- Run AFTER the PySpark ETL has written the six target tables.
-- These compare all records in the relevant solar topics (no date cutoff).

-- 1) Bronze = Silver + Rejected, PER TOPIC (duplicate Bronze records
--    must be found in silver.rejected_records too).
WITH bronze_counts AS (
    SELECT topic, COUNT(*) AS bronze_rows
    FROM bronze.bronze_records
    WHERE topic ~ '^solar-plant-[0-9]+-(generation|weather)$'
    GROUP BY topic
),
silver_counts AS (
    SELECT topic, COUNT(*) AS silver_rows
    FROM (
        SELECT topic FROM silver.generation_clean
        UNION ALL
        SELECT topic FROM silver.weather_clean
    ) silver_union
    GROUP BY topic
),
rejected_counts AS (
    SELECT topic, COUNT(*) AS rejected_rows
    FROM silver.rejected_records
    GROUP BY topic
)
SELECT
    b.topic,
    b.bronze_rows,
    COALESCE(s.silver_rows, 0) AS silver_rows,
    COALESCE(r.rejected_rows, 0) AS rejected_rows,
    b.bronze_rows = COALESCE(s.silver_rows, 0) + COALESCE(r.rejected_rows, 0) AS balanced
FROM bronze_counts b
LEFT JOIN silver_counts s ON b.topic = s.topic
LEFT JOIN rejected_counts r ON b.topic = r.topic
ORDER BY b.topic;

-- 2) Expect ZERO results: duplicate Silver keys per table.
SELECT 'silver.generation_clean' AS table_name,
       plant_id, source_key, event_time, COUNT(*) AS duplicate_count
FROM silver.generation_clean
GROUP BY plant_id, source_key, event_time
HAVING COUNT(*) > 1
UNION ALL
SELECT 'silver.weather_clean' AS table_name,
       plant_id, source_key, event_time, COUNT(*) AS duplicate_count
FROM silver.weather_clean
GROUP BY plant_id, source_key, event_time
HAVING COUNT(*) > 1;

-- 3) Missing or extra inverters: report all findings (expected 22).
SELECT plant_id, event_date, inverter_count
FROM gold.daily_generation
WHERE inverter_count <> 22
ORDER BY plant_id, event_date;

-- 4) Inspect quarantined records and their reasons.
SELECT topic, reject_reason, COUNT(*) AS rejected_rows
FROM silver.rejected_records
GROUP BY topic, reject_reason
ORDER BY topic, rejected_rows DESC;

-- 5) Inspect the new generation + weather Gold table.
SELECT plant_id, event_date, total_daily_yield,
       avg_irradiation, avg_module_temperature,
       inverter_count, yield_per_irradiation
FROM gold.daily_plant_performance
ORDER BY plant_id, event_date
LIMIT 25;

-- 6) Trace a Silver generation record back to Bronze.
SELECT s.plant_id, s.source_key, s.event_time,
       s.bronze_id, s.topic, s.ingested_at,
       b.record_data
FROM silver.generation_clean s
JOIN bronze.bronze_records b ON b.id = s.bronze_id
LIMIT 10;
