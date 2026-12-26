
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
