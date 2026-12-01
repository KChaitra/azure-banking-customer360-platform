
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE = Path(__file__).resolve().parents[2]
QUARANTINE = BASE / "data" / "quarantine"

spark = (
    SparkSession.builder
    .appName("SilverQualityDiagnostics")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

datasets = [
    "customers",
    "accounts",
    "transactions",
    "credit_cards",
    "loans"
]

try:
    for dataset in datasets:
        path = QUARANTINE / dataset

        if not path.exists():
            continue

        df = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .csv(str(path))
        )

        print(f"\n{'=' * 60}")
        print(f"REJECTION REASONS: {dataset.upper()}")
        print(f"{'=' * 60}")

        (
            df.select(
                F.explode(
                    F.split(
                        F.col("rejection_reason"),
                        r"\s*\|\s*"
                    )
                ).alias("rejection_reason")
            )
            .groupBy("rejection_reason")
            .count()
            .orderBy(F.desc("count"))
            .show(50, truncate=False)
        )

finally:
    spark.stop()
