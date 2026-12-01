
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BASE_DIR = Path(__file__).resolve().parents[2]

SOURCE_DIR = BASE_DIR / "data" / "source_raw"
BRONZE_DIR = BASE_DIR / "data" / "bronze"
AUDIT_DIR = BASE_DIR / "data" / "quality" / "audit" / "bronze"

DATASETS = [
    "customers",
    "accounts",
    "transactions",
    "credit_cards",
    "loans",
]


def create_spark_session():
    return (
        SparkSession.builder
        .appName("BankingBronzeIngestion")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def read_source(spark, dataset):
    source_path = SOURCE_DIR / f"{dataset}.csv"

    if not source_path.exists():
        raise FileNotFoundError(
            f"Source dataset not found: {source_path}"
        )

    return (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .option("mode", "FAILFAST")
        .csv(str(source_path))
    )


def ingest_dataset(spark, dataset, run_id):
    source_df = read_source(spark, dataset)

    source_count = source_df.count()

    bronze_df = (
        source_df
        .withColumn("_source_system", F.lit("SYNTHETIC_BANKING"))
        .withColumn("_source_dataset", F.lit(dataset))
        .withColumn(
            "_ingestion_timestamp",
            F.current_timestamp()
        )
        .withColumn("_ingestion_run_id", F.lit(run_id))
        .withColumn("_ingestion_date", F.current_date())
    )

    output_path = BRONZE_DIR / dataset

    (
        bronze_df.write
        .mode("overwrite")
        .option("header", True)
        .csv(str(output_path))
    )

    return {
        "dataset": dataset,
        "source_records": source_count,
        "bronze_records": bronze_df.count(),
        "status": "SUCCESS",
        "output_path": str(output_path),
    }


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    run_id = datetime.now(timezone.utc).strftime(
        "%Y%m%dT%H%M%SZ"
    )

    results = []

    try:
        for dataset in DATASETS:
            print(f"\nProcessing: {dataset}")

            result = ingest_dataset(
                spark,
                dataset,
                run_id
            )

            results.append(result)

            print(
                f"Source: {result['source_records']} | "
                f"Bronze: {result['bronze_records']}"
            )

        audit_df = spark.createDataFrame(results)

        (
            audit_df.coalesce(1)
            .write
            .mode("overwrite")
            .option("header", True)
            .csv(str(AUDIT_DIR))
        )

        print("\nBronze ingestion completed.")
        audit_df.show(truncate=False)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
