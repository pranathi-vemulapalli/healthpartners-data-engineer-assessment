
# CMS Hospital Data Pipeline

## Project Overview

This Python project retrieves and processes hospital-related datasets from the CMS Provider Data API.

The pipeline downloads CSV files concurrently, standardizes column names to snake_case, and uses dataset metadata to avoid downloading unchanged files.

## Key Features

- Retrieves hospital-related datasets from the CMS API
- Downloads CSV files in parallel
- Converts column names to snake_case
- Processes large datasets in chunks
- Tracks successful processing using JSON metadata
- Skips unchanged datasets
- Automatically retries missing datasets on subsequent runs
- Includes logging and error handling
- Supports daily scheduling on Windows and Linux

## Requirements

- Python 3.12
- requests
- pandas

## Installation

Install the required packages:

    python -m pip install -r requirements.txt

## Running the Pipeline

Run the following command:

    python main.py

## Running the Failure Test

    python test_failure.py


## Daily Scheduling

The pipeline is designed to run once daily.

### Windows Task Scheduler

1. Open Windows Task Scheduler.
2. Select "Create Basic Task".
3. Name it "CMS Hospital Data Pipeline".
4. Choose a Daily trigger.
5. Select "Start a program".
6. Set the program to the full path of python.exe.
7. Enter main.py as the script argument.
8. Set "Start in" to the full project folder path.
9. Save and test the scheduled task.

The pipeline checks CMS dataset modification metadata
and skips previously processed datasets that have not changed.

### Linux Cron

Run `crontab -e` and add:

0 2 * * * cd /path/to/cms-hospital-pipeline && /usr/bin/python3 main.py

Replace the example paths with the actual installation paths.

### Failure Recovery

If an output file is missing or a dataset has changed,
the pipeline downloads and processes that dataset again.

Failed datasets are not marked as successfully processed,
allowing them to be retried on the next run.
