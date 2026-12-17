# ✈️ Flight Booking Data Engineering Pipeline (GCP)

![Python](https://img.shields.io/badge/Python-3.11-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Google Cloud](https://img.shields.io/badge/Google_Cloud-4285F4?style=for-the-badge&logo=google-cloud&logoColor=white)
![Cloud Composer](https://img.shields.io/badge/Cloud_Composer-Airflow_2.x-017CEE?style=for-the-badge&logo=apache-airflow&logoColor=white)
![Dataproc Serverless](https://img.shields.io/badge/Dataproc_Serverless-PySpark-E25A1C?style=for-the-badge&logo=apache-spark&logoColor=white)
![BigQuery](https://img.shields.io/badge/BigQuery-Data_Warehouse-669DF6?style=for-the-badge&logo=google-bigquery&logoColor=white)
![GitHub Actions](https://img.shields.io/badge/GitHub_Actions-CI%2FCD-2088FF?style=for-the-badge&logo=github-actions&logoColor=white)

An end-to-end incremental batch data engineering pipeline built on **Google Cloud Platform (GCP)**. The pipeline fetches flight booking data from a GitHub repository using the **GitHub REST API**, saves raw batches in **Google Cloud Storage (Bronze)**, cleans and validates the data using **Dataproc Serverless (PySpark)**, loads deduplicated records and summary tables into **BigQuery (Silver and Gold)**, and automates scheduling and deployment with **Cloud Composer (Airflow)** and **GitHub Actions**.

---

## Table of Contents

- [Project Overview](#project-overview)
- [Architecture](#architecture)
- [Tech Stack](#tech-stack)
- [Repository Structure](#repository-structure)
- [How the Pipeline Works](#how-the-pipeline-works)
- [Data Quality Checks](#data-quality-checks)
- [BigQuery Tables and Views](#bigquery-tables-and-views)
- [Environment Setup (DEV and PROD)](#environment-setup-dev-and-prod)
- [How to Run Locally](#how-to-run-locally)
- [Pipeline Validation](#pipeline-validation)
- [Analytical Queries](#analytical-queries)
- [CI/CD Automation](#cicd-automation)
- [Key Notes and Limitations](#key-notes-and-limitations)

---

## Project Overview

This project follows the **Medallion Architecture (Bronze, Silver, and Gold)** to process flight booking data cleanly and reliably. It is kept simple with **two main Python scripts**, **one Airflow DAG**, and **one GitHub Actions workflow**, without needing extra services like Flask, Docker, Cloud Run, or always-on Spark clusters.

### Key Highlights
- **Direct API Ingestion with Pagination and Retries:** Fetches `flight_booking.csv` directly from the `ShyamMadeshiya/ShyamMadeshiya` GitHub repository. It reads through paginated API responses, handles GitHub rate limits by waiting before trying again, and automatically retries temporary server or network errors.
- **Incremental Loading Using Watermarks:** Tracks the last processed `change_id` and file version in BigQuery. If the source file has not changed since the previous run, the pipeline skips downloading it. When new rows are added, only the new records are saved to the Bronze layer.
- **Data Cleaning and Error Handling:** Uses PySpark to safely convert data types, check every column against business rules, and move invalid rows into a separate rejected table so valid bookings are still processed.
- **Deduplication and Safe BigQuery Loads:** Removes duplicate booking records, merges new and updated bookings into the Silver table, refreshes Gold summary tables, and updates the watermark inside a single BigQuery transaction.
- **Audit Logging and Automated CI/CD:** Records row counts and run status for every execution and uses GitHub Actions to run automated tests and deploy updates to **DEV** and **PROD**.

---

## Architecture

```text
+------------------------------------------------------------+
|                       SOURCE SYSTEM                        |
|        GitHub: ShyamMadeshiya/ShyamMadeshiya (main)        |
|                  File: flight_booking.csv                  |
+------------------------------------------------------------+
                              |
       GitHub REST API (Pagination, Retries, Watermark)
                              v
+------------------------------------------------------------+
|                 INGESTION (Airflow Task 1)                 |
|                      api_ingestion.py                      |
|  - Checks the last watermark and file version in BigQuery  |
|  - Skips download if the source file has not changed       |
|  - Saves only new rows to GCS without overwriting old data |
+------------------------------------------------------------+
                              |
                              v
+------------------------------------------------------------+
|                      GCS BRONZE LAYER                      |
|      gs://<project>-<env>/source-<env>/run=<run_id>/       |
|                     flight_booking.csv                     |
+------------------------------------------------------------+
                              |
           Airflow Task 2: GCSObjectExistenceSensor
                              v
+------------------------------------------------------------+
|       DATAPROC SERVERLESS - PYSPARK (Airflow Task 3)       |
|                spark_transformation_job.py                 |
|  1. Cleans text, converts data types, and validates rows   |
|  2. Loads the current batch into BigQuery Staging          |
|  3. Runs a single BigQuery transaction:                    |
|     - Sends invalid rows to rejected_flight_data           |
|     - Deduplicates and merges valid rows into Silver       |
|     - Refreshes Gold tables (route and origin insights)    |
|     - Updates the watermark and saves the run audit log    |
+------------------------------------------------------------+
                              |
                              v
+------------------------------------------------------------+
|                 BIGQUERY VIEWS & ANALYTICS                 |
|           vw_route_insights | vw_origin_insights           |
|             5 Analytical Queries (queries.sql)             |
+------------------------------------------------------------+
```

- **Scheduling:** In **DEV**, the pipeline is triggered manually for testing. In **PROD**, it runs automatically every day at **03:00 UTC (08:30 IST)**.
- **Deployment:** GitHub Actions runs tests on every pull request and push and automatically deploys code changes to Cloud Composer and GCS.

---

## Tech Stack

| Layer | Technology | Purpose |
| :--- | :--- | :--- |
| **Data Source** | GitHub REST API | Reads file history and downloads the source CSV |
| **Raw Storage (Bronze)** | Google Cloud Storage (GCS) | Stores raw incremental CSV batches for each run |
| **Data Processing** | Dataproc Serverless (PySpark) | Cleans data, checks quality rules, and loads staging |
| **Data Warehouse** | Google BigQuery | Stores Staging, Silver, Gold, Rejected, Audit, and Views |
| **Orchestration** | Cloud Composer 3 (Airflow 2.x) | Schedules, runs, and monitors the 3-task workflow |
| **CI/CD** | GitHub Actions | Runs automated checks and deploys to DEV and PROD |
| **Languages** | Python 3.11 and SQL | Ingestion, PySpark transformations, BigQuery SQL, and queries |

---

## Repository Structure

> **Note:** This repository stores **pipeline code only**. The `flight_booking.csv` file is not stored here because the pipeline pulls it directly from the source GitHub repository during each run.

```text
Flight-Booking-Data-Engineering/
├── .github/
│   └── workflows/
│       └── cicd.yaml                # GitHub Actions test and deploy workflow
├── variables/
│   ├── dev/
│   │   └── variables.json           # DEV environment settings
│   └── prod/
│       └── variables.json           # PROD environment settings
├── api_ingestion.py                 # GitHub API ingestion, retries, and tests
├── spark_transformation_job.py      # PySpark cleaning and BigQuery MERGE job
├── airflow_job.py                   # 3-task Airflow DAG
├── queries.sql                      # 5 business analytical queries
├── DATA_QUALITY.md                  # Data quality rules and run observations
├── requirements.txt                 # Python packages required for the project
├── .gitignore                       # Ignores virtual env, keys, and local CSVs
└── README.md                        # Project documentation
```

---

## How the Pipeline Works

### 1. API Ingestion (`api_ingestion.py`)
- Connects to `ShyamMadeshiya/ShyamMadeshiya` (`main` branch, `flight_booking.csv`) through the GitHub REST API.
- Uses pagination to check the file's commit history until it finds the last processed version.
- If the file version has not changed, it skips the CSV download completely.
- If the file has changed, it downloads that exact version, validates all 17 columns (14 booking columns plus `booking_id`, `updated_at`, and `change_id`), filters rows where `change_id` is greater than the last watermark, and uploads them to a unique run folder in GCS Bronze.
- Automatically retries up to 4 times with increasing wait times on rate limits (`429` or `403`), server errors (`500-599`), and network timeouts, while failing immediately on bad requests (`400`) or permission errors.
- Also includes an optional release-batch mode (`source_tag`) for downloading incremental batch files if the source owner publishes them as GitHub release assets.

### 2. Airflow Orchestration (`airflow_job.py`)
- Defines the DAG `flight_booking_dataproc_bq_dag` with three sequential tasks:
  1. **api_ingestion:** Runs the Python ingestion script and passes run details (file path, row count, and watermark values) to the next tasks using XCom.
  2. **check_file_arrival:** Uses a GCS file sensor to confirm the raw CSV file has arrived before starting the Spark job.
  3. **run_spark_job_on_dataproc_serverless:** Submits `spark_transformation_job.py` to Dataproc Serverless.
- Configured with 2 task retries (2-minute gap) and a failure callback that marks the run as `FAILED` in BigQuery's `pipeline_run_log` table if any task breaks.

### 3. Transformation and Loading (`spark_transformation_job.py`)
- **PySpark Cleaning:** Reads the Bronze CSV, checks that the row count matches the ingestion count, saves the original record as a JSON string (`raw_payload`), safely converts number and timestamp columns, trims extra spaces, converts `route` to uppercase, fills blank `booking_origin` values with `Unknown`, and creates two helper columns (`is_weekend` and `lead_time_category`).
- **Staging Load:** Writes the processed batch along with any rejection reason to `staging_flight_data`.
- **BigQuery Transaction:** Runs all final updates together so nothing is left half-finished:
  1. Checks that the watermark has not been changed by another run.
  2. Moves invalid records into `rejected_flight_data` without creating duplicate entries.
  3. Deduplicates valid records per `booking_id` using `ROW_NUMBER()` to keep the latest `change_id`.
  4. Uses `MERGE` to insert new bookings and update existing ones in `transformed_flight_data`.
  5. Refreshes `route_insights` and `origin_insights`, verifies that row counts match across Silver and Gold, updates `pipeline_watermark`, and logs the final counts in `pipeline_run_log`.

---

## Data Quality Checks

| Rule | How It Is Handled |
| :--- | :--- |
| Missing `booking_id` or invalid `updated_at` | Rejected |
| `change_id <= 0` or `num_passengers <= 0` | Rejected |
| Negative `purchase_lead` or `length_of_stay` | Rejected |
| `flight_hour` outside `0-23` or invalid `flight_day` (`Mon-Sun`) | Rejected |
| `route` not matching 6 uppercase letters | Rejected |
| Invalid `sales_channel` (`Internet`, `Mobile`) or `trip_type` (`RoundTrip`, `CircleTrip`, `OneWay`) | Rejected |
| Invalid `flight_duration` (`<= 0`, `NaN`, or `Infinity`) | Rejected |
| Flags (`booking_complete` or preference fields) not `0` or `1` | Rejected |
| Missing or blank `booking_origin` | Replaced with `Unknown` |
| Multiple valid rows for the same `booking_id` in one batch | Latest `change_id` kept, older versions counted as duplicates |
| Corrupted CSV, missing history, or broken `change_id` sequence | Batch fails and watermark stays unchanged |

If an incoming update for an existing booking fails validation, the previous valid record in Silver stays safe. Rejected records can be fixed later by adding a corrected row with a new `change_id`. Actual run findings are recorded in `DATA_QUALITY.md`.

---

## BigQuery Tables and Views

All 7 tables and 2 views are created automatically inside `flight_data_dev` (DEV) or `flight_data_prod` (PROD):

| Table or View | Layer | Description |
| :--- | :--- | :--- |
| `staging_flight_data` | Staging | Holds the current batch along with `raw_payload`, `rejection_reason`, and `run_id` |
| `transformed_flight_data` | Silver | Stores one latest valid row per `booking_id`, clustered by `booking_id` |
| `rejected_flight_data` | Rejected | Stores invalid rows with their original data and rejection reason |
| `route_insights` | Gold | Route-level total bookings, completed bookings, conversion rate, average duration, and stay length |
| `origin_insights` | Gold | Origin-level total bookings, completed bookings, conversion rate, and average purchase lead |
| `pipeline_watermark` | Metadata | Stores the latest processed `change_id` and source file version |
| `pipeline_run_log` | Audit | Stores status, start and end time, API pages, and inserted, updated, rejected, and duplicate counts |
| `vw_route_insights` | View | Read-only reporting view on `route_insights` |
| `vw_origin_insights` | View | Read-only reporting view on `origin_insights` |

---

## Environment Setup (DEV and PROD)

The project uses separate GCP resources for **DEV** and **PROD** in the `us-central1` region so testing never affects production data.

| Resource | DEV | PROD |
| :--- | :--- | :--- |
| **GCS Bucket** | `<project-id>-dev` | `<project-id>-prod` |
| **BigQuery Dataset** | `flight_data_dev` | `flight_data_prod` |
| **Cloud Composer** | `airflow-dev` | `airflow-prod` |
| **Airflow Schedule** | Manual trigger | Daily at 03:00 UTC (08:30 IST) |
| **Git Branch** | `dev` | `main` |

### High-Level Deployment Flow
1. Create the GCS bucket, BigQuery dataset, Cloud Composer 3 environment, and required service accounts in GCP.
2. Update the GCP project ID and resource names inside `variables/dev/variables.json` (and `variables/prod/variables.json` for PROD), keeping `source_repo` set to `ShyamMadeshiya/ShyamMadeshiya`.
3. Upload `spark_transformation_job.py` to the GCS bucket, import the JSON variables into Airflow, and place `api_ingestion.py` and `airflow_job.py` in the Composer `dags/` folder (handled automatically once CI/CD is enabled).
4. Unpause `flight_booking_dataproc_bq_dag` in the Airflow UI and trigger the first run.

---

## How to Run Locally

Make sure you have **Python 3.11+** and **Git** installed, then run the offline self-tests and live source preview from the project folder:

```bash
pip install -r requirements.txt
python api_ingestion.py --self-test
python api_ingestion.py --preview
```

- `--self-test` runs 8 offline checks covering pagination, retry behavior on `429`/`503` errors, incremental filtering, no-change skips, and safety checks without needing a GCP account.
- `--preview` checks the live GitHub source and prints the number of pages, incremental rows, and latest commit version. If the source repo is private or rate-limited, set a read-only `GITHUB_TOKEN` environment variable.

---

## Pipeline Validation

### Expected 3-Run Test Results
Assuming an initial source file with `50,000` valid unique bookings (`change_id` `1` to `50000`), followed by 3 new rows (`50001` updating an existing booking, `50002` adding a new booking, and `50003` invalid with `num_passengers = -5`), and then a third rerun with no changes:

| Metric | Run 1: Initial Load | Run 2: Incremental (+3) | Run 3: No-Change Rerun |
| :--- | :---: | :---: | :---: |
| **Fetched Changes** | 50,000 | 3 | 0 (download skipped) |
| **Inserted** | 50,000 | 1 | 0 |
| **Updated** | 0 | 1 | 0 |
| **Rejected** | 0 | 1 | 0 |
| **Silver Total** | 50,000 | 50,001 | 50,001 |
| **Watermark (`last_change_id`)** | 50,000 | 50,003 | 50,003 |

### What to Verify in BigQuery After Running
- **Run Audit Log:** `pipeline_run_log` shows `SUCCESS` along with matching row counts.
- **Watermark:** `pipeline_watermark` reflects the newest `change_id` and file version.
- **No Duplicates:** `transformed_flight_data` has zero duplicate `booking_id` rows.
- **Rejected Records:** `rejected_flight_data` captures invalid rows with clear rejection reasons.
- **Count Match:** Total rows in Silver match the sum of `total_bookings` in both `route_insights` and `origin_insights`.

---

## Analytical Queries

Five ready-to-use business queries are included in `queries.sql` (change `flight_data_dev` to `flight_data_prod` when running in PROD):

1. **Top 10 Routes:** Ranks the top 10 routes by completed bookings from `route_insights`.
2. **Origin Insights:** Shows total bookings and conversion rates for each `booking_origin` from `origin_insights`.
3. **Weekend vs. Weekday Bookings:** Compares booking attempts and conversion percentages between weekend and weekday flights.
4. **Lead-Time Analysis:** Groups booking attempts and completed bookings into `Last-Minute`, `Short-Term`, and `Long-Term` categories.
5. **Duration and Stay Trends:** Displays average flight duration and average length of stay for the busiest routes.

---

## CI/CD Automation

CI/CD is set up in `.github/workflows/cicd.yaml` using two jobs:

- **Test Job (Runs on every push and pull request to `dev` and `main`):**
  - Installs Python 3.11 and project dependencies.
  - Checks Python syntax for all three scripts.
  - Runs the 8 offline ingestion tests and validates both `dev` and `prod` JSON config files.
- **Deploy Job (Runs on push to `dev` or `main` when `DEPLOY_ENABLED` is `true`):**
  - Connects to GCP using GitHub environment credentials.
  - Uploads the Spark job to GCS, imports the latest Airflow Variables, and deploys the ingestion script and DAG to the matching Cloud Composer environment (`airflow-dev` or `airflow-prod`).
- **Release Flow:** New changes are developed and tested on the `dev` branch, then merged into `main` through a Pull Request to deploy to **PROD**.

---

## Key Notes and Limitations

- **File-Based API Source:** Since GitHub stores the dataset as a CSV file rather than a live database, pagination works on the file's commit history rather than individual rows. If the file changes, only new `change_id` rows are written to Bronze. If the file does not change, no download happens.
- **Append-Only History:** The pipeline expects new rows to be added at the end of the source CSV with sequential `change_id` values starting from `1`. Deleting records or editing old rows in place is not supported.
- **GCP Cost Reminder:** Cloud Composer 3 and Dataproc Serverless are paid GCP services. Pause DAGs and delete unused environments after testing to avoid extra billing.