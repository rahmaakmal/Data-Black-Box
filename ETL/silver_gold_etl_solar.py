"""Team 1 / Data Black Box: Solar Bronze -> Silver -> Gold ETL.

Revision based on Mohamed Abdullah's November 2026 code review:
  * Quarantine invalid and duplicate Bronze records with reject reasons.
  * Preserve Bronze lineage columns on both Silver outputs.
  * Add a Gold plant-performance view joining generation and weather.
  * Produce reconciliation, duplicate-key, and inverter-count quality checks.

Dry run is the default. Use --write to overwrite ONLY the six output tables
in OUTPUT_TABLES below; the Bronze source is never modified.

Prerequisites: PySpark, PostgreSQL JDBC driver, and a reachable database.
"""

import argparse
import json
import logging
import os
import uuid
from datetime import date, datetime, timezone

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import MapType, StringType

logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
logger = logging.getLogger("SolarSilverGoldETL")

GEN_FIELDS = [
    "PLANT_ID", "DATE_TIME", "SOURCE_KEY", "DC_POWER", "AC_POWER",
    "DAILY_YIELD", "TOTAL_YIELD",
]
WEATHER_FIELDS = [
    "PLANT_ID", "DATE_TIME", "SOURCE_KEY", "AMBIENT_TEMPERATURE",
    "MODULE_TEMPERATURE", "IRRADIATION",
]
BRONZE_TABLE = "bronze.bronze_records"
SILVER_GENERATION = "silver.generation_clean"
SILVER_WEATHER = "silver.weather_clean"
SILVER_REJECTED = "silver.rejected_records"
GOLD_GENERATION = "gold.daily_generation"
GOLD_WEATHER = "gold.daily_weather"
GOLD_PERFORMANCE = "gold.daily_plant_performance"
STAGING_SCEMA="etl_staging"
OUTPUT_TABLES = (
    SILVER_GENERATION, SILVER_WEATHER, SILVER_REJECTED,
    GOLD_GENERATION, GOLD_WEATHER, GOLD_PERFORMANCE,
)
TOPIC_PATTERN = r"^solar-plant-[0-9]+-(generation|weather)$"

# Explicitly documented baseline exceptions from hana_dq/HANDOFF_SARA.md.
# Keep the observed source values (18); never rewrite them to 22.
KNOWN_INVERTER_EXCEPTIONS = {
    ("4136001", date(2020, 5, 21)): 18,
    ("4136001", date(2020, 5, 22)): 18,
    ("4136001", date(2020, 5, 23)): 18,
    ("4136001", date(2020, 5, 24)): 18,
    ("4136001", date(2020, 5, 25)): 18,
    ("4136001", date(2020, 5, 26)): 18,
    ("4136001", date(2020, 5, 27)): 18,
    ("4136001", date(2020, 5, 28)): 18,
}


def db_connection():
    password = os.getenv("POSTGRES_PASSWORD")
    if not password:
        raise ValueError("POSTGRES_PASSWORD is missing")
    host = os.getenv("POSTGRES_HOST", "postgres")
    port = os.getenv("POSTGRES_PORT", "5432")
    database = os.getenv("POSTGRES_DB", "bronze_db")
    user = os.getenv("POSTGRES_USER", "shahd")
    url = f"jdbc:postgresql://{host}:{port}/{database}"
    return url, {"user": user, "password": password, "driver": "org.postgresql.Driver"}


def quarantine(df):
    """Use a single schema for all rejected/duplicate Bronze rows."""
    return df.select(
        F.lit(BRONZE_TABLE).alias("source_table"),
        "bronze_id",
        "topic",
        "raw_record",
        "reject_reason",
        F.current_timestamp().alias("rejected_at"),
    )


def parse_bronze(bronze, suffix, fields, execution_date=None):
    """Return (clean_silver, rejected, excluded_by_cutoff).

    Invalid payloads/values and superseded duplicate records are quarantined.
    An optional execution-date cutoff excludes otherwise valid future rows;
    those rows are separately counted, *not* mislabeled as bad data.
    """
    selected = bronze.filter(
        F.col("topic").rlike(r"^solar-plant-[0-9]+-" + suffix + r"$")
    )
    if not selected.take(1):
        raise ValueError(f"No Bronze records found for {suffix}")

    parsed = selected.select(
        F.col("id").alias("bronze_id"),
        "topic",
        F.col("record_data").alias("raw_record"),
        "ingested_at",
        F.from_json("record_data", MapType(StringType(), StringType())).alias("payload"),
    )
    for field in fields:
        parsed = parsed.withColumn(field, F.col("payload").getItem(field))

    # Preserve the original successful two-format date parsing logic.
    parsed = parsed.withColumn(
        "event_time",
        F.coalesce(
            F.to_timestamp("DATE_TIME", "dd-MM-yyyy HH:mm"),
            F.to_timestamp("DATE_TIME", "yyyy-MM-dd HH:mm:ss"),
        ),
    )
    parsed = (
        parsed.withColumn("plant_id", F.trim(F.col("PLANT_ID")))
        .withColumn("source_key", F.trim(F.col("SOURCE_KEY")))
    )

    numeric_cols = [
        field.lower() for field in fields
        if field not in ("PLANT_ID", "SOURCE_KEY", "DATE_TIME")
    ]
    # IMPORTANT: convert EVERY numeric column, not only the final loop item.
    # ANSI disabled in the Spark builder means invalid casts become NULL,
    # allowing quarantine instead of aborting the whole job.
    for field in fields:
        if field in ("PLANT_ID", "SOURCE_KEY", "DATE_TIME"):
            continue
        parsed = parsed.withColumn(field.lower(), F.col(field).cast("double"))

    checks = [
        F.when(F.col("bronze_id").isNull(), F.lit("missing_bronze_id")),
        F.when(F.col("payload").isNull(), F.lit("invalid_json")),
        F.when(
            F.col("plant_id").isNull() | (F.length("plant_id") == 0),
            F.lit("missing_plant_id"),
        ),
        F.when(
            F.col("source_key").isNull() | (F.length("source_key") == 0),
            F.lit("missing_source_key"),
        ),
        F.when(F.col("event_time").isNull(), F.lit("invalid_date_time")),
    ]
    for name in numeric_cols:
        checks.extend([
            F.when(
                F.col(name).isNull() | F.isnan(F.col(name)),
                F.lit(f"invalid_{name}"),
            ),
            F.when(F.col(name) < 0, F.lit(f"negative_{name}")),
            F.when(
                F.abs(F.col(name)) == float("inf"),
                F.lit(f"infinite_{name}"),
            ),
        ])

    parsed = parsed.withColumn("reject_reason", F.concat_ws("; ", *checks))
    invalid = quarantine(parsed.filter(F.length("reject_reason") > 0))
    valid = parsed.filter(F.length("reject_reason") == 0)

    if execution_date:
        cutoff = F.lit(execution_date).cast("date")
        excluded = valid.filter(F.to_date("event_time") > cutoff).select("topic", "bronze_id")
        valid = valid.filter(F.to_date("event_time") <= cutoff)
    else:
        excluded = valid.limit(0).select("topic", "bronze_id")

    # One latest Bronze row per plant / inverter / timestamp.
    window = Window.partitionBy("plant_id", "source_key", "event_time").orderBy(
        F.col("ingested_at").desc_nulls_last(), F.col("bronze_id").desc()
    )
    ranked = valid.withColumn("rn", F.row_number().over(window))
    duplicates = quarantine(
        ranked.filter(F.col("rn") > 1).withColumn(
            "reject_reason", F.lit("duplicate_plant_source_event_time")
        )
    )
    rejected = invalid.unionByName(duplicates)

    clean = ranked.filter(F.col("rn") == 1).select(
        "bronze_id", "topic", "ingested_at", "plant_id", "source_key",
        "event_time", *numeric_cols,
        F.current_timestamp().alias("updated_at"),
    )
    return clean, rejected, excluded


def ensure_schemas(spark, url, props):
    """Create target schemas only in explicitly requested --write mode."""
    jvm = spark._sc._gateway.jvm
    jvm.java.lang.Class.forName("org.postgresql.Driver")
    connection = jvm.java.sql.DriverManager.getConnection(
        url, props["user"], props["password"]
    )
    try:
        statement = connection.createStatement()
        try:
            statement.execute("CREATE SCHEMA IF NOT EXISTS silver")
            statement.execute("CREATE SCHEMA IF NOT EXISTS gold")
            statement.execute(f"CREATE SCHEMA IF NOT EXISTS {STAGING_SCEMA}")
        finally:
            statement.close()
    finally:
        connection.close()
def staging_table_name(table_name,run_id):
    return f"{STAGING_SCEMA}.{table_name.replace('.','_')}_{run_id}"
   
def write_staging_tables(outputs, url, props, run_id):
    staged = {}
    for table_name, frame in outputs.items():
        staging_name = staging_table_name(table_name, run_id)
        frame.write.jdbc(
            url=url, table=staging_name,
            mode="error", properties=props
        )
        staged[table_name] = staging_name
    return staged

def validate_staging_tables(spark, outputs, staged, url, props):
    for table_name, frame in outputs.items():
        staging_name = staged[table_name]
        staged_df = spark.read.jdbc(
            url=url, table=staging_name, properties=props
        )

        if frame.columns != staged_df.columns:
            raise ValueError(f"Column mismatch: {table_name}")

        if frame.count() != staged_df.count():
            raise ValueError(f"Row count mismatch: {table_name}")

        logger.info("Staging validation passed: %s", table_name)
def atomic_publish(spark, url, props, staged):
    jvm = spark._sc._gateway.jvm
    connection = jvm.java.sql.DriverManager.getConnection(
        url, props["user"], props["password"]
    )
    backups = []

    try:
        connection.setAutoCommit(False)
        statement = connection.createStatement()
        try:
            for target, staging in staged.items():
                schema, name = target.split(".")
                stage_schema, stage_name = staging.split(".")
                backup = f"{name}_backup_{uuid.uuid4().hex}"

                result = statement.executeQuery(
                    f"SELECT to_regclass('{target}')"
                )
                try:
                    exists = result.next() and result.getString(1) is not None
                finally:
                    result.close()

                if exists:
                    statement.execute(
                        f'ALTER TABLE "{schema}"."{name}" '
                        f'RENAME TO "{backup}"'
                    )
                    backups.append((schema, backup))

                statement.execute(
                    f'ALTER TABLE "{stage_schema}"."{stage_name}" '
                    f'SET SCHEMA "{schema}"'
                )
                statement.execute(
                    f'ALTER TABLE "{schema}"."{stage_name}" '
                    f'RENAME TO "{name}"'
                )

            for schema, backup in backups:
                statement.execute(
                    f'DROP TABLE "{schema}"."{backup}"'
                )

            connection.commit()
            logger.info("Atomic publish completed successfully")

        except Exception:
            connection.rollback()
            logger.exception("Atomic publish failed; rolled back")
            raise
        finally:
            statement.close()
    finally:
        connection.close()

def count_by_topic(df):
    return {row["topic"]: int(row["count"]) for row in df.groupBy("topic").count().collect()}


def validate_outputs(bronze, generation, weather, rejected, excluded, daily_generation,
                     daily_plant_performance, execution_date=None):
    """Return a serializable QA report. Missing inverters are reported, not hidden."""
    relevant_bronze = bronze.filter(F.col("topic").rlike(TOPIC_PATTERN))
    bronze_counts = count_by_topic(relevant_bronze)
    silver_counts = count_by_topic(
        generation.select("topic").unionByName(weather.select("topic"))
    )
    rejected_counts = count_by_topic(rejected.select("topic"))
    excluded_counts = count_by_topic(excluded.select("topic"))

    reconciliations = []
    for topic in sorted(bronze_counts):
        row = {
            "topic": topic,
            "bronze_rows": bronze_counts[topic],
            "silver_rows": silver_counts.get(topic, 0),
            "rejected_rows": rejected_counts.get(topic, 0),
            "excluded_by_cutoff_rows": excluded_counts.get(topic, 0),
        }
        row["balanced"] = (
            row["bronze_rows"] == row["silver_rows"] +
            row["rejected_rows"] + row["excluded_by_cutoff_rows"]
        )
        reconciliations.append(row)
        logger.info(
            "QA topic=%s | Bronze=%d Silver=%d Rejected=%d Cutoff-excluded=%d | %s",
            topic, row["bronze_rows"], row["silver_rows"],
            row["rejected_rows"], row["excluded_by_cutoff_rows"],
            "PASS" if row["balanced"] else "FAIL",
        )

    dup_count = 0
    for table_name, df in (
        (SILVER_GENERATION, generation), (SILVER_WEATHER, weather)
    ):
        duplicates = (
            df.groupBy("plant_id", "source_key", "event_time")
            .count().filter(F.col("count") > 1)
        )
        found = duplicates.count()
        dup_count += found
        logger.info("QA %s duplicate Silver keys: %d", table_name, found)
        if found:
            duplicates.show(10, truncate=False)

    inverter_findings_df = daily_generation.filter(F.col("inverter_count") != 22)
    inverter_findings_count = inverter_findings_df.count()
    inverter_findings = [
        {
            "plant_id": str(row["plant_id"]),
            "event_date": row["event_date"].isoformat(),
            "inverter_count": int(row["inverter_count"]),
        }
        for row in inverter_findings_df.orderBy("plant_id", "event_date")
        .limit(50).collect()
    ]

    known_exception_condition = F.lit(False)
    for (known_plant_id, known_event_date), expected_count in KNOWN_INVERTER_EXCEPTIONS.items():
        known_exception_condition = known_exception_condition | (
            (F.col("plant_id").cast("string") == known_plant_id)
            & (F.col("event_date") == F.lit(known_event_date))
            & (F.col("inverter_count") == expected_count)
        )

    known_exceptions_df = inverter_findings_df.filter(known_exception_condition)
    unexpected_inverter_findings_df = inverter_findings_df.filter(
        ~known_exception_condition
    )
    known_exceptions_count = known_exceptions_df.count()
    unexpected_inverter_findings_count = unexpected_inverter_findings_df.count()

    known_exception_rows = [
        {
            "plant_id": str(row["plant_id"]),
            "event_date": row["event_date"].isoformat(),
            "inverter_count": int(row["inverter_count"]),
        }
        for row in known_exceptions_df.orderBy("plant_id", "event_date").collect()
    ]
    # Verify the exact expected exception keys and values are all present.
    # A matching count alone is insufficient if one expected day is missing.
    # Read observed values from the complete Gold daily-generation result,
    # not only from rows that already matched the approved exception value.
    # This preserves the actual count (for example, 17) in the QA report.
    observed_plant_days = {
        (str(row["plant_id"]), row["event_date"]): int(row["inverter_count"])
        for row in daily_generation.select(
            "plant_id", "event_date", "inverter_count"
        ).collect()
    }
    missing_or_mismatched_known_exceptions = [
        {
            "plant_id": plant_id,
            "event_date": event_date.isoformat(),
            "expected_inverter_count": expected_count,
            "observed_inverter_count": observed_plant_days.get(
                (plant_id, event_date)
            ),
        }
        for (plant_id, event_date), expected_count
        in KNOWN_INVERTER_EXCEPTIONS.items()
        if observed_plant_days.get((plant_id, event_date)) != expected_count
    ]
    known_exceptions_complete = not missing_or_mismatched_known_exceptions

    unexpected_inverter_findings = [
        {
            "plant_id": str(row["plant_id"]),
            "event_date": row["event_date"].isoformat(),
            "inverter_count": int(row["inverter_count"]),
        }
        for row in unexpected_inverter_findings_df.orderBy("plant_id", "event_date")
        .limit(50).collect()
    ]

    if unexpected_inverter_findings_count or not known_exceptions_complete:
        logger.error(
            "QA FAIL: %d unexpected plant-day inverter-count deviations; "
            "%d of %d documented exceptions matched.",
            unexpected_inverter_findings_count, known_exceptions_count,
            len(KNOWN_INVERTER_EXCEPTIONS),
        )
        if unexpected_inverter_findings_count:
            unexpected_inverter_findings_df.show(10, truncate=False)
        if missing_or_mismatched_known_exceptions:
            logger.error(
                "Missing or mismatched documented inverter exceptions: %s",
                missing_or_mismatched_known_exceptions,
            )
    elif known_exceptions_count:
        logger.info(
            "QA PASS: all %d documented inverter-count exceptions matched the "
            "approved Plant 2 baseline (18 inverters, 2020-05-21 through 2020-05-28).",
            known_exceptions_count,
        )

    missing_weather_df = daily_plant_performance.filter(
        F.col("avg_irradiation").isNull()
    )
    missing_weather_count = missing_weather_df.count()
    if missing_weather_count:
        logger.warning(
            "QA FINDING: %d generation plant-days have no matched weather "
            "data (or no valid irradiation).", missing_weather_count
        )

    balance_ok = all(x["balanced"] for x in reconciliations)
    no_dup = dup_count == 0
    report = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "execution_date_cutoff": execution_date,
        "reconciliation_includes_cutoff_exclusions": bool(execution_date),
        "by_topic": reconciliations,
        "checks": {
            "bronze_reconciliation_passed": balance_ok,
            "no_duplicate_silver_keys_passed": no_dup,
            "all_plant_days_have_22_inverters": inverter_findings_count == 0,
            "inverter_count_findings_total": inverter_findings_count,
            "inverter_count_findings_first_50": inverter_findings,
            "known_expected_inverter_exceptions_total": known_exceptions_count,
            "known_expected_inverter_exceptions": known_exception_rows,
            "known_expected_inverter_exceptions_complete": known_exceptions_complete,
            "known_expected_inverter_exceptions_missing_or_mismatched": (
                missing_or_mismatched_known_exceptions
            ),
            "unexpected_inverter_count_findings_total": unexpected_inverter_findings_count,
            "unexpected_inverter_count_findings": unexpected_inverter_findings,
            "inverter_count_check_passed": (
                unexpected_inverter_findings_count == 0
                and known_exceptions_complete
            ),
            "plant_days_without_weather": missing_weather_count,
        },
        "full_dataset_note": (
            "This job validates the rows currently loaded into Bronze, but "
            "cannot independently confirm that upstream ingestion loaded the "
            "complete source dataset. Verify upstream load first."
        ),
    }
    if sum(bronze_counts.values()) < 100:
        report["small_input_warning"] = (
            "Under 100 matching Bronze rows: this may still be the test sample. "
            "Do not claim full-dataset validation before the full load."
        )
        logger.warning(report["small_input_warning"])
    if execution_date:
        logger.warning(
            "The execution-date cutoff excludes valid later rows. For the "
            "instructor's exact Silver + Rejected = Bronze requirement, "
            "rerun without --execution-date on the full dataset."
        )
    return report


def run_etl(execution_date=None, write=False, report_path=None):
    if execution_date:
        date.fromisoformat(execution_date)
    url, props = db_connection()
    spark = (
        SparkSession.builder.appName("SolarSilverGoldETL")
        .config("spark.sql.ansi.enabled", "false")
        .getOrCreate()
    )
    try:
        bronze = spark.read.jdbc(
            url=url,
            table=(
                "(SELECT id, topic, record_data::text AS record_data, "
                "ingested_at FROM bronze.bronze_records) AS source"
            ),
            properties=props,
        )
        bronze.groupBy("topic").count().show(truncate=False)

        generation, gen_rejected, gen_excluded = parse_bronze(
            bronze, "generation", GEN_FIELDS, execution_date
        )
        weather, weather_rejected, weather_excluded = parse_bronze(
            bronze, "weather", WEATHER_FIELDS, execution_date
        )
        rejected = gen_rejected.unionByName(weather_rejected)
        excluded = gen_excluded.unionByName(weather_excluded)

        # DAILY_YIELD is cumulative through the day: MAX per inverter/day,
        # then SUM inverter maxima across each plant/day. Keep this logic.
        per_inverter_day = generation.groupBy(
            "plant_id", "source_key", F.to_date("event_time").alias("event_date")
        ).agg(
            F.max("daily_yield").alias("inverter_daily_yield"),
            F.max("total_yield").alias("inverter_total_yield"),
            F.avg("ac_power").alias("avg_ac_power"),
            F.avg("dc_power").alias("avg_dc_power"),
        )
        daily_generation = per_inverter_day.groupBy(
            "plant_id", "event_date"
        ).agg(
            F.sum("inverter_daily_yield").alias("total_daily_yield"),
            F.sum("avg_ac_power").alias("sum_inverter_avg_ac_power"),
            F.sum("avg_dc_power").alias("sum_inverter_avg_dc_power"),
            F.count("*").alias("inverter_count"),
        )
        daily_weather = weather.groupBy(
            "plant_id", F.to_date("event_time").alias("event_date")
        ).agg(
            F.avg("ambient_temperature").alias("avg_ambient_temperature"),
            F.avg("module_temperature").alias("avg_module_temperature"),
            F.avg("irradiation").alias("avg_irradiation"),
            F.count("*").alias("weather_reading_count"),
        )

        # LEFT JOIN keeps all generation plant-days; absent weather remains
        # visible as NULL and is reported instead of silently discarded.
        daily_plant_performance = (
            daily_generation.select(
                "plant_id", "event_date", "total_daily_yield", "inverter_count"
            )
            .join(
                daily_weather.select(
                    "plant_id", "event_date", "avg_irradiation",
                    "avg_module_temperature",
                ),
                on=["plant_id", "event_date"],
                how="left",
            )
            .withColumn(
                "yield_per_irradiation",
                F.when(
                    F.col("avg_irradiation") > 0,
                    F.col("total_daily_yield") / F.col("avg_irradiation"),
                ).otherwise(F.lit(None).cast("double")),
            )
            .select(
                "plant_id", "event_date", "total_daily_yield",
                "avg_irradiation", "avg_module_temperature",
                "inverter_count", "yield_per_irradiation",
            )
        )

        outputs = {
            SILVER_GENERATION: generation,
            SILVER_WEATHER: weather,
            SILVER_REJECTED: rejected,
            GOLD_GENERATION: daily_generation,
            GOLD_WEATHER: daily_weather,
            GOLD_PERFORMANCE: daily_plant_performance,
        }
        for table_name, frame in outputs.items():
            logger.info("OUTPUT %s: %d rows", table_name, frame.count())
            frame.show(5, truncate=False)

        report = validate_outputs(
            bronze, generation, weather, rejected, excluded, daily_generation,
            daily_plant_performance, execution_date,
        )
        if report_path:
            with open(report_path, "w", encoding="utf-8") as report_file:
                json.dump(report, report_file, ensure_ascii=False, indent=2)
            logger.info("Saved QA report: %s", report_path)

        if not write:
            logger.info("DRY RUN COMPLETE: no database tables modified")
            return report

        checks = report["checks"]
        write_gate_passed = (
            checks["bronze_reconciliation_passed"]
            and checks["no_duplicate_silver_keys_passed"]
            and checks["inverter_count_check_passed"]
            and checks["plant_days_without_weather"] == 0
            and execution_date is None
        )
        if not write_gate_passed:
            raise ValueError(
                "Critical QA checks failed or a date cutoff was used; refusing --write. "
                "Review the JSON QA report before retrying."
            )

        ensure_schemas(spark,url,props)
        run_id = uuid.uuid4().hex
        staged = write_staging_tables(outputs, url, props, run_id)
        validate_staging_tables(spark, outputs, staged, url, props)
        atomic_publish(spark,url,props,staged)
        return report
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--execution-date", default=None, help="Optional inclusive YYYY-MM-DD cutoff"
    )
    parser.add_argument(
        "--write", action="store_true",
        help="Overwrite only the six specified Silver/Gold tables",
    )
    parser.add_argument(
        "--report-path", default=None,
        help="Optional local path for a JSON quality-check report",
    )
    args = parser.parse_args()
    run_etl(args.execution_date, args.write, args.report_path)
