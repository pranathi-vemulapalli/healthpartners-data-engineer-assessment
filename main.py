"""
CMS Hospital Data Pipeline.

Downloads hospital datasets from the CMS Provider Data API,
processes CSV files in parallel, standardizes column names,
and tracks successful runs for incremental processing.
"""

import json
import re
import logging
from datetime import datetime, timezone
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests
import pandas as pd


# --------------------------------------------
# CONFIGURATION
# --------------------------------------------

API_URL = (
    "https://data.cms.gov/provider-data/api/1/"
    "metastore/schemas/dataset/items"
)

OUTPUT_DIR = Path("data")
METADATA_FILE = Path("metadata.json")

MAX_WORKERS = 3

# Test with 3 datasets first.
# Change to None later to process all hospital CSV datasets.
DATASET_LIMIT = None

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)


# --------------------------------------------
# STEP 1: FETCH CMS DATASETS
# --------------------------------------------

def get_datasets():
    """Retrieve available datasets from the CMS Provider Data API."""
    response = requests.get(API_URL, timeout=60)

    response.raise_for_status()

    datasets = response.json()

    if not isinstance(datasets, list):
        raise ValueError("Unexpected CMS API response")

    return datasets


# --------------------------------------------
# STEP 2: CONVERT COLUMNS TO SNAKE_CASE
# --------------------------------------------

def to_snake_case(name):
    """Convert a column name to lowercase snake_case."""
    name = str(name).strip().lower()

    name = re.sub(
        r"[^a-z0-9]+",
        "_",
        name
    )

    return name.strip("_")


# --------------------------------------------
# STEP 3: FIND CSV DOWNLOAD URL
# --------------------------------------------

def get_csv_url(dataset):
    """Retrieve the CSV download URL from dataset metadata"""
    distributions = dataset.get("distribution", [])

    for item in distributions:
        if (
            item.get("mediaType") == "text/csv"
            and item.get("downloadURL")
        ):
            return item["downloadURL"]

    return None


# --------------------------------------------
# STEP 4: GENERATE UNIQUE OUTPUT FILENAMES
# --------------------------------------------

def get_file_paths(dataset_id):
    """Generate unique file paths for a dataset"""
    safe_id = re.sub(
        r"[^a-zA-Z0-9_-]",
        "_",
        str(dataset_id)
    )

    raw_file = OUTPUT_DIR / f"{safe_id}_raw.csv"
    clean_file = OUTPUT_DIR / f"{safe_id}_clean.csv"

    return raw_file, clean_file


# --------------------------------------------
# STEP 5: LOAD PREVIOUS RUN METADATA
# --------------------------------------------

def load_metadata():
    """Load metadata from previous successful runs"""
    if not METADATA_FILE.exists():
        return {}

    with open(
        METADATA_FILE,
        "r",
        encoding="utf-8"
    ) as file:
        metadata = json.load(file)

    if not isinstance(metadata, dict):
        raise ValueError("Invalid metadata file")

    return metadata


# --------------------------------------------
# STEP 6: SAVE METADATA SAFELY
# --------------------------------------------

def save_metadata(metadata):
    """Save pipeline metadata safely to a JSON file"""
    temporary_file = METADATA_FILE.with_suffix(".tmp")

    with open(
        temporary_file,
        "w",
        encoding="utf-8"
    ) as file:
        json.dump(metadata, file, indent=4)

    temporary_file.replace(METADATA_FILE)


# --------------------------------------------
# STEP 7: CHECK IF DATASET HAS CHANGED
# --------------------------------------------

def dataset_changed(dataset, metadata):
    """Determine whether a dataset needs downloading"""
    dataset_id = dataset.get("identifier")

    if not dataset_id:
        return True

    previous = metadata.get(dataset_id)

    if previous is None:
        return True

    raw_file, clean_file = get_file_paths(dataset_id)

    # Download again if output files are missing.
    if not raw_file.exists() or not clean_file.exists():
        return True

    current_modified = dataset.get("modified")
    current_url = get_csv_url(dataset)

    # If CMS does not provide a modification value,
    # refresh rather than incorrectly assuming no change.
    if not current_modified:
        return True

    if previous.get("modified") != current_modified:
        return True

    if previous.get("download_url") != current_url:
        return True

    return False


# --------------------------------------------
# STEP 8: DOWNLOAD AND PROCESS ONE DATASET
# --------------------------------------------

def process_dataset(dataset):
    """Download and transform an individual CSV dataset"""
    dataset_id = dataset.get("identifier")
    title = dataset.get("title", "Unknown")

    if not dataset_id:
        raise ValueError("Missing dataset identifier")

    csv_url = get_csv_url(dataset)

    if not csv_url:
        return None

    raw_file, clean_file = get_file_paths(dataset_id)

    temp_raw = raw_file.with_suffix(".tmp")
    temp_clean = clean_file.with_suffix(".tmp")

    logger.info("Downloading: %s", title)

    try:
        # Download CSV using streaming.
        with requests.get(
            csv_url,
            stream=True,
            timeout=(15, 120)
        ) as response:

            response.raise_for_status()

            with open(temp_raw, "wb") as file:
                for block in response.iter_content(
                    chunk_size=1024 * 1024
                ):
                    if block:
                        file.write(block)

        # Process CSV in chunks to reduce memory usage.
        first_chunk = True
        rows_processed = 0

        for chunk in pd.read_csv(
            temp_raw,
            chunksize=10000,
            dtype=str,
            keep_default_na=False
        ):
            chunk.columns = [
                to_snake_case(column)
                for column in chunk.columns
            ]

            if chunk.columns.duplicated().any():
                raise ValueError(
                    "Duplicate column names after normalization"
                )

            chunk.to_csv(
                temp_clean,
                mode="w" if first_chunk else "a",
                index=False,
                header=first_chunk
            )

            rows_processed += len(chunk)
            first_chunk = False

        if first_chunk:
            raise ValueError(
                "No data rows found in CSV"
            )

        # Publish completed output.
        temp_raw.replace(raw_file)
        temp_clean.replace(clean_file)

        logger.info(
            "Completed: %s (%s rows)",
            title,
            rows_processed
        )

        return {
            "dataset_id": dataset_id,
            "title": title,
            "modified": dataset.get("modified"),
            "download_url": csv_url,
            "rows_processed": rows_processed,
            "last_successful_run": datetime.now(
                timezone.utc
            ).isoformat()
        }

    finally:
        # Remove leftover temporary files.
        temp_raw.unlink(missing_ok=True)
        temp_clean.unlink(missing_ok=True)


# --------------------------------------------
# STEP 9: PARALLEL DOWNLOADS
# --------------------------------------------

def download_parallel(datasets, metadata):
    """Process datasets concurrently and record successful results"""
    completed = 0
    failed = 0

    with ThreadPoolExecutor(
        max_workers=MAX_WORKERS
    ) as executor:

        futures = {
            executor.submit(
                process_dataset,
                dataset
            ): dataset
            for dataset in datasets
        }

        for future in as_completed(futures):
            dataset = futures[future]

            try:
                result = future.result()

                if result is None:
                    logger.warning(
                        "Skipped: %s",
                        dataset.get("title")
                    )
                    continue

                # Save metadata only after success.
                dataset_id = result["dataset_id"]

                metadata[dataset_id] = {
                    "modified": result["modified"],
                    "download_url": result["download_url"],
                    "rows_processed": result["rows_processed"],
                    "last_successful_run": result[
                        "last_successful_run"
                    ]
                }

                save_metadata(metadata)
                completed += 1

            except Exception as error:  # pylint: disable=broad-exception-caught
                # Keep other dataset downloads running if one fails.
                failed += 1

                logger.error(
                    "Failed: %s - %s",
                    dataset.get("title"),
                    error
                )

    return completed, failed


# --------------------------------------------
# STEP 10: MAIN PIPELINE
# --------------------------------------------

def main():
    """Coordinate the CMS hospital data pipeline"""
    logger.info("Starting CMS Hospital Data Pipeline")

    datasets = get_datasets()

    hospital_datasets = [
        dataset
        for dataset in datasets
        if "Hospitals" in dataset.get("theme", [])
    ]

    csv_datasets = [
        dataset
        for dataset in hospital_datasets
        if get_csv_url(dataset)
    ]

    logger.info("Total datasets: %s", len(datasets))
    logger.info(
        "Hospital datasets: %s",
        len(hospital_datasets)
    )
    logger.info(
        "Hospital CSV datasets: %s",
        len(csv_datasets)
    )

    # Limit processing during testing.
    if DATASET_LIMIT is not None:
        csv_datasets = csv_datasets[:DATASET_LIMIT]

    metadata = load_metadata()

    changed_datasets = [
        dataset
        for dataset in csv_datasets
        if dataset_changed(dataset, metadata)
    ]

    skipped = len(csv_datasets) - len(changed_datasets)

    logger.info(
        "Datasets needing download: %s",
        len(changed_datasets)
    )
    logger.info(
        "Unchanged datasets skipped: %s",
        skipped
    )

    if not changed_datasets:
        logger.info(
            "No changes detected. All datasets are up to date."
        )
        return

    completed, failed = download_parallel(
        changed_datasets,
        metadata
    )

    logger.info("Successfully processed: %s", completed)
    logger.info("Failed datasets: %s", failed)
    logger.info("Pipeline run completed")


if __name__ == "__main__":
    main()
