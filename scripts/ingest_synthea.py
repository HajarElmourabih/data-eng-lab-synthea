
"""Inventory all Synthea data categories in public AWS S3."""

from pathlib import Path

import boto3
from botocore import UNSIGNED
from botocore.config import Config

from datasets.s3 import s3_client_from_env


AWS_BUCKET = "synthea-open-data"
AWS_PREFIX = "coherent/unzipped/"

CATEGORIES = ["csv", "fhir", "dicom", "dna"]


def create_aws_client():
    return boto3.client(
        "s3",
        region_name="us-east-1",
        config=Config(signature_version=UNSIGNED),
    )


def create_minio_client():
    return s3_client_from_env(Path("infra"))


def inventory_category(aws, category):
    """Count objects and calculate their total size."""

    prefix = AWS_PREFIX + category + "/"

    paginator = aws.get_paginator("list_objects_v2")

    file_count = 0
    total_size = 0

    for page in paginator.paginate(
        Bucket=AWS_BUCKET,
        Prefix=prefix,
    ):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith("/"):
                continue

            file_count += 1
            total_size += obj["Size"]

    return file_count, total_size


def main():
    print("Connecting to AWS S3...")
    aws = create_aws_client()
    print("AWS S3: OK")

    print("\nConnecting to MinIO...")
    minio = create_minio_client()
    print("MinIO: OK")

    print("\n========== SYNTHEA INVENTORY ==========")

    grand_total_files = 0
    grand_total_size = 0

    for category in CATEGORIES:
        print(f"\nAnalyzing {category.upper()}...")

        count, size = inventory_category(aws, category)

        print(f"Files: {count:,}")
        print(f"Size: {size / (1024 ** 3):.3f} GB")

        grand_total_files += count
        grand_total_size += size

    print("\n========== TOTAL ==========")
    print(f"Total files: {grand_total_files:,}")
    print(f"Total size: {grand_total_size / (1024 ** 3):.3f} GB")

    print("\nInventory completed.")
    print("No files have been transferred.")


if __name__ == "__main__":
    main()
