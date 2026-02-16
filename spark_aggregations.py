#!/usr/bin/env python3
"""Run Spark aggregations for Lab 2 cleaned trip data."""

from __future__ import annotations

import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Trip analytics with Spark.")
    parser.add_argument("--input", required=True, help="Input cleaned parquet prefix.")
    parser.add_argument("--zones", required=True, help="CSV lookup for zone names.")
    parser.add_argument("--output", required=True, help="Output prefix for aggregated tables.")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    spark = (
        SparkSession.builder.appName("Lab2TripAggregations")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )

    trips = spark.read.parquet(args.input)

    required = {"pickup_zone", "pickup_ts", "fare_amount", "duration_min"}
    missing = sorted(required.difference(set(trips.columns)))
    if missing:
        raise ValueError(f"Input dataset missing required columns: {', '.join(missing)}")

    if "tip_amount" not in trips.columns:
        trips = trips.withColumn("tip_amount", F.lit(0.0))

    trips = (
        trips.withColumn("pickup_ts", F.to_timestamp("pickup_ts"))
        .withColumn("hour_of_day", F.hour("pickup_ts"))
        .withColumn("date", F.date_format("pickup_ts", "yyyy-MM-dd"))
        .withColumn("total_fare", F.col("fare_amount") + F.col("tip_amount"))
    )

    zone_lookup = (
        spark.read.option("header", True).csv(args.zones)
        .select(
            F.col("zone_code").alias("zone_code"),
            F.col("zone_name").alias("zone_name"),
        )
    )

    trips = trips.join(
        zone_lookup,
        trips.pickup_zone == zone_lookup.zone_code,
        "left",
    ).withColumn(
        "pickup_zone",
        F.coalesce(F.col("zone_name"), F.col("pickup_zone")),
    )

    hourly = (
        trips.groupBy("pickup_zone", "hour_of_day")
        .agg(
            F.count("*").alias("trip_count"),
            F.avg("fare_amount").alias("avg_fare"),
            F.avg("duration_min").alias("avg_duration_min"),
            F.expr("percentile_approx(fare_amount, 0.9)").alias("p90_fare"),
        )
        .orderBy("pickup_zone", "hour_of_day")
    )

    daily_summary = (
        trips.groupBy("pickup_zone", "date")
        .agg(
            F.sum("total_fare").alias("total_revenue"),
            F.count("*").alias("trip_volume"),
        )
        .orderBy("date", "pickup_zone")
    )

    output_root = args.output.rstrip("/")
    (
        hourly.coalesce(1)
        .write.mode("overwrite")
        .parquet(f"{output_root}/hourly/")
    )
    (
        daily_summary.write.mode("overwrite")
        .partitionBy("date")
        .parquet(f"{output_root}/daily_summary/")
    )

    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
