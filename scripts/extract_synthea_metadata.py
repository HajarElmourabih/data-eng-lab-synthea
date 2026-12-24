
"""Extract technical metadata from Synthea objects in MinIO."""

from pathlib import Path
import csv
import json

from datasets.s3 import s3_client_from_env


BUCKET = "landing"
PREFIX = "synthea/"


def extract_metadata():

    print("Connecting to MinIO...")

    minio = s3_client_from_env(Path("infra"))

    print("Connection successful!")

    paginator = minio.get_paginator("list_objects_v2")

    metadata = []

    print("\nExtracting metadata...")

    for page in paginator.paginate(
        Bucket=BUCKET,
        Prefix=PREFIX,
    ):

        for obj in page.get("Contents", []):

            key = obj["Key"]

            filename = key.split("/")[-1]
            extension = Path(filename).suffix.lower()

            parts = key.split("/")
            category = parts[1] if len(parts) > 1 else "unknown"

            file_metadata = {
                "filename": filename,
                "category": category,
                "format": extension,
                "path": key,
                "size_bytes": obj["Size"],
                "last_modified": obj["LastModified"].isoformat(),
                "etag": obj["ETag"].strip('"'),
            }

            metadata.append(file_metadata)

    return metadata


def save_metadata(metadata):

    output_dir = Path("data/metadata")
    output_dir.mkdir(parents=True, exist_ok=True)

    # Save JSON
    json_path = output_dir / "synthea_metadata.json"

    with open(json_path, "w", encoding="utf-8") as file:
        json.dump(metadata, file, indent=4, ensure_ascii=False)

    # Save CSV
    csv_path = output_dir / "synthea_metadata.csv"

    if metadata:
        with open(csv_path, "w", newline="", encoding="utf-8") as file:

            writer = csv.DictWriter(
                file,
                fieldnames=metadata[0].keys()
            )

            writer.writeheader()
            writer.writerows(metadata)

    print("\nMetadata saved successfully!")
    print(f"Total objects: {len(metadata)}")
    print(f"JSON: {json_path}")
    print(f"CSV: {csv_path}")


def main():

    metadata = extract_metadata()
    save_metadata(metadata)


if __name__ == "__main__":
    main()
