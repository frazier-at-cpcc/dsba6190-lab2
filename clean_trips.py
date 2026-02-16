#!/usr/bin/env python3
"""Clean trip CSV data and write Parquet output locally or to S3."""

from __future__ import annotations

import argparse
import io
import re
import sys
from pathlib import Path
from typing import Dict, List, Tuple
from urllib.parse import urlparse

import boto3
import pandas as pd


EXPECTED_COLUMNS = [
    "trip_id",
    "pickup_datetime",
    "dropoff_datetime",
    "pickup_zone",
    "dropoff_zone",
    "passenger_count",
    "trip_distance",
    "fare_amount",
    "tip_amount",
    "payment_type",
]

REQUIRED_NOT_NULL = [
    "pickup_datetime",
    "dropoff_datetime",
    "pickup_zone",
    "dropoff_zone",
    "trip_distance",
    "fare_amount",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Clean trip CSV data.")
    parser.add_argument("--input", required=True, help="Input CSV file or prefix.")
    parser.add_argument("--output", required=True, help="Output parquet file or prefix.")
    parser.add_argument(
        "--max-duration-minutes",
        type=float,
        default=240.0,
        help="Max trip duration in minutes before filtering as outlier.",
    )
    parser.add_argument(
        "--max-distance-miles",
        type=float,
        default=100.0,
        help="Max trip distance in miles before filtering as outlier.",
    )
    parser.add_argument(
        "--max-fare",
        type=float,
        default=500.0,
        help="Max fare in dollars before filtering as outlier.",
    )
    return parser.parse_args()


def _is_s3_path(path: str) -> bool:
    return path.startswith("s3://")


def _parse_s3_url(s3_url: str) -> Tuple[str, str]:
    parsed = urlparse(s3_url)
    bucket = parsed.netloc
    key = parsed.path.lstrip("/")
    if not bucket or not key:
        raise ValueError(f"Invalid S3 URL: {s3_url}")
    return bucket, key


def _standardize_col_name(name: str) -> str:
    standardized = re.sub(r"[^a-z0-9]+", "_", name.strip().lower()).strip("_")
    alias_map = {
        "pickup_ts": "pickup_datetime",
        "pickup_time": "pickup_datetime",
        "tpep_pickup_datetime": "pickup_datetime",
        "dropoff_ts": "dropoff_datetime",
        "dropoff_time": "dropoff_datetime",
        "tpep_dropoff_datetime": "dropoff_datetime",
        "pickup_location": "pickup_zone",
        "pickup_borough_zone": "pickup_zone",
        "dropoff_location": "dropoff_zone",
        "dropoff_borough_zone": "dropoff_zone",
        "distance": "trip_distance",
        "trip_distance_miles": "trip_distance",
        "fare": "fare_amount",
        "tip": "tip_amount",
        "payment": "payment_type",
    }
    return alias_map.get(standardized, standardized)


def _read_csv_from_s3(s3_client, bucket: str, key: str) -> pd.DataFrame:
    obj = s3_client.get_object(Bucket=bucket, Key=key)
    return pd.read_csv(io.BytesIO(obj["Body"].read()))


def _load_input_frames(input_path: str) -> List[pd.DataFrame]:
    frames: List[pd.DataFrame] = []

    if _is_s3_path(input_path):
        s3_client = boto3.client("s3")
        bucket, key = _parse_s3_url(input_path)

        if key.endswith("/") or "." not in key.split("/")[-1]:
            paginator = s3_client.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=bucket, Prefix=key):
                for item in page.get("Contents", []):
                    object_key = item["Key"]
                    if object_key.lower().endswith(".csv"):
                        frames.append(_read_csv_from_s3(s3_client, bucket, object_key))
        else:
            frames.append(_read_csv_from_s3(s3_client, bucket, key))
    else:
        local_path = Path(input_path).expanduser()
        if local_path.is_dir():
            for csv_file in sorted(local_path.glob("*.csv")):
                frames.append(pd.read_csv(csv_file))
        else:
            frames.append(pd.read_csv(local_path))

    if not frames:
        raise FileNotFoundError(f"No CSV input data found at: {input_path}")
    return frames


def _normalize_schema(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df.columns = [_standardize_col_name(c) for c in df.columns]

    for col in EXPECTED_COLUMNS:
        if col not in df.columns:
            if col == "trip_id":
                df[col] = None
            elif col in ("tip_amount",):
                df[col] = 0.0
            else:
                df[col] = None

    df = df[EXPECTED_COLUMNS]

    df["pickup_datetime"] = pd.to_datetime(df["pickup_datetime"], errors="coerce", utc=True)
    df["dropoff_datetime"] = pd.to_datetime(df["dropoff_datetime"], errors="coerce", utc=True)
    df["passenger_count"] = pd.to_numeric(df["passenger_count"], errors="coerce")
    df["trip_distance"] = pd.to_numeric(df["trip_distance"], errors="coerce")
    df["fare_amount"] = pd.to_numeric(df["fare_amount"], errors="coerce")
    df["tip_amount"] = pd.to_numeric(df["tip_amount"], errors="coerce").fillna(0.0)
    df["pickup_zone"] = df["pickup_zone"].astype("string")
    df["dropoff_zone"] = df["dropoff_zone"].astype("string")
    df["payment_type"] = df["payment_type"].astype("string")

    return df


def _clean_frame(df: pd.DataFrame, args: argparse.Namespace) -> Tuple[pd.DataFrame, Dict[str, int]]:
    counts: Dict[str, int] = {}

    input_rows = len(df)
    counts["input_rows"] = input_rows

    for column in REQUIRED_NOT_NULL:
        before = len(df)
        df = df[df[column].notna()]
        counts[f"dropped_null_{column}"] = before - len(df)

    df["duration_min"] = (df["dropoff_datetime"] - df["pickup_datetime"]).dt.total_seconds() / 60.0

    before_duration = len(df)
    df = df[(df["duration_min"] > 0) & (df["duration_min"] <= args.max_duration_minutes)]
    counts["dropped_duration_outliers"] = before_duration - len(df)

    before_distance = len(df)
    df = df[(df["trip_distance"] > 0) & (df["trip_distance"] <= args.max_distance_miles)]
    counts["dropped_distance_outliers"] = before_distance - len(df)

    before_fare = len(df)
    df = df[(df["fare_amount"] >= 0) & (df["fare_amount"] <= args.max_fare)]
    counts["dropped_fare_outliers"] = before_fare - len(df)

    df["trip_id"] = df["trip_id"].fillna("")
    empty_trip_id = df["trip_id"] == ""
    if empty_trip_id.any():
        df.loc[empty_trip_id, "trip_id"] = [
            f"generated-{idx}" for idx in df.index[empty_trip_id].tolist()
        ]

    df["pickup_zone"] = df["pickup_zone"].str.strip().fillna("UNKNOWN")
    df["dropoff_zone"] = df["dropoff_zone"].str.strip().fillna("UNKNOWN")

    df = df.sort_values(["pickup_datetime", "trip_id"]).reset_index(drop=True)

    df = df.rename(
        columns={
            "pickup_datetime": "pickup_ts",
            "dropoff_datetime": "dropoff_ts",
            "trip_distance": "trip_distance_mi",
        }
    )

    counts["output_rows"] = len(df)
    return df, counts


def _write_output(df: pd.DataFrame, output_path: str) -> str:
    if _is_s3_path(output_path):
        s3_client = boto3.client("s3")
        bucket, key = _parse_s3_url(output_path)
        if key.endswith("/"):
            key = f"{key}cleaned_trips.parquet"
        elif not key.endswith(".parquet"):
            key = f"{key.rstrip('/')}/cleaned_trips.parquet"

        buffer = io.BytesIO()
        df.to_parquet(buffer, index=False)
        buffer.seek(0)
        s3_client.put_object(Bucket=bucket, Key=key, Body=buffer.getvalue())
        return f"s3://{bucket}/{key}"

    local_output = Path(output_path).expanduser()
    if local_output.suffix.lower() != ".parquet":
        local_output = local_output / "cleaned_trips.parquet"
    local_output.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(local_output, index=False)
    return str(local_output)


def _print_summary(counts: Dict[str, int], output_location: str) -> None:
    print("=== Cleaning Summary ===")
    print(f"Input rows: {counts['input_rows']}")
    null_drop_total = sum(v for k, v in counts.items() if k.startswith("dropped_null_"))
    print(f"Rows dropped (null checks): {null_drop_total}")
    print(f"Rows dropped (duration outliers): {counts['dropped_duration_outliers']}")
    print(f"Rows dropped (distance outliers): {counts['dropped_distance_outliers']}")
    print(f"Rows dropped (fare outliers): {counts['dropped_fare_outliers']}")
    print(f"Final output rows: {counts['output_rows']}")
    print(f"Output location: {output_location}")


def main() -> int:
    args = parse_args()
    try:
        frames = _load_input_frames(args.input)
        raw_df = pd.concat(frames, ignore_index=True)
        normalized_df = _normalize_schema(raw_df)
        cleaned_df, counts = _clean_frame(normalized_df, args)
        output_location = _write_output(cleaned_df, args.output)
        _print_summary(counts, output_location)
        return 0
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
