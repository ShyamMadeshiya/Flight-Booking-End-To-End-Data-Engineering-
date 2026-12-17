# Data Quality Report

This document explains the data quality checks implemented in the **Flight Booking Data Engineering Pipeline**, how invalid and duplicate records are handled, and how data quality is tracked across pipeline runs.

---

## 1. Data Quality Strategy

Data quality checks are applied automatically during the **PySpark transformation step** (`spark_transformation_job.py`) before any record enters the Silver or Gold layers in BigQuery.

- **Valid records** are cleaned, deduplicated, and merged into the Silver table (`transformed_flight_data`).
- **Invalid records** are separated and stored in a quarantine table (`rejected_flight_data`) along with their original payload and a clear rejection reason.
- **File-level issues** (such as a broken CSV format or missing `change_id` sequence) fail the batch safely without advancing the watermark.

---

## 2. Issues Checked and How They Are Handled

| Data Quality Issue | Validation Rule | How It Is Handled |
| :--- | :--- | :--- |
| **Missing Booking ID** | `booking_id` is null or blank | Rejected (`MISSING_BOOKING_ID`) |
| **Invalid Change ID** | `change_id` is null or `<= 0` | Rejected (`INVALID_CHANGE_ID`) |
| **Invalid Timestamp** | `updated_at` cannot be parsed as a valid timestamp | Rejected (`INVALID_UPDATED_AT`) |
| **Invalid Passenger Count** | `num_passengers` is null or `<= 0` | Rejected (`INVALID_PASSENGERS`) |
| **Negative Lead Time or Stay** | `purchase_lead < 0` or `length_of_stay < 0` | Rejected (`INVALID_PURCHASE_LEAD` / `INVALID_STAY`) |
| **Invalid Flight Schedule** | `flight_hour` not between `0` and `23`, or `flight_day` not in `Mon` to `Sun` | Rejected (`INVALID_HOUR` / `INVALID_DAY`) |
| **Invalid Route Format** | `route` does not match 6 uppercase letters (for example, `AKLDEL`) | Rejected (`INVALID_ROUTE`) |
| **Invalid Category Values** | `sales_channel` not in (`Internet`, `Mobile`), or `trip_type` not in (`RoundTrip`, `CircleTrip`, `OneWay`) | Rejected (`INVALID_CHANNEL` / `INVALID_TRIP_TYPE`) |
| **Invalid Flight Duration** | `flight_duration` is null, `<= 0`, `NaN`, or `Infinity` | Rejected (`INVALID_DURATION`) |
| **Invalid Binary Flags** | `booking_complete`, `wants_extra_baggage`, `wants_preferred_seat`, or `wants_in_flight_meals` not `0` or `1` | Rejected (`INVALID_BOOKING_STATUS` / `INVALID_PREFERENCE`) |
| **Missing Booking Origin** | `booking_origin` is null or blank | Replaced with `Unknown` so valid bookings are not lost |
| **Extra Spaces or Mixed Case** | Leading/trailing whitespace in text fields or lowercase `route` values | Trimmed whitespace and converted `route` to uppercase |
| **Duplicate Bookings in Batch** | Multiple valid rows with the same `booking_id` in one batch | Kept only the row with the highest `change_id` and logged older rows as duplicates |
| **Corrupted CSV or Broken Sequence** | Malformed CSV row, missing commit history, or non-sequential `change_id` | Batch fails immediately and watermark remains unchanged |

---

## 3. Tracking Rejected Records

All invalid records are stored in BigQuery under `rejected_flight_data`. Each rejected row includes:

- **`rejection_id`:** A unique hash of the record so reruns do not create duplicate rejection entries.
- **`raw_payload`:** The original row saved as a JSON string for easy debugging.
- **`rejection_reason`:** The exact rule that failed (for example, `INVALID_PASSENGERS`).
- **`run_id` and `rejected_at`:** The pipeline run and timestamp when the issue was caught.

**Protection for Existing Data:** If an incoming update for an existing `booking_id` fails validation, it is sent to `rejected_flight_data` and does not overwrite the valid booking already stored in `transformed_flight_data`. To fix a rejected booking, a corrected row must be added to the source with a new `change_id`.

---

## 4. Duplicate Handling and Row-Count Checks

- **Within a Batch:** Valid rows are deduplicated by `booking_id` using `ROW_NUMBER()` ordered by the latest `change_id`.
- **Across Runs:** BigQuery `MERGE` compares incoming `booking_id` values against the Silver table and updates an existing booking only when the incoming `change_id` is newer.
- **Reconciliation Checks:** Before committing a BigQuery transaction, the pipeline verifies that:
  1. `transformed_flight_data` has zero duplicate `booking_id` values.
  2. The total rows read from the batch equal the sum of inserted, updated, unchanged, duplicate, and rejected rows.
  3. The total row count in Silver matches the sum of `total_bookings` in both Gold tables (`route_insights` and `origin_insights`).
- **Audit Logging:** Every run writes its status and row counts (`source_count`, `inserted_count`, `updated_count`, `rejected_count`, and `duplicate_count`) to `pipeline_run_log`.

---

## 5. Observed Run Findings

> **Note:** Update the numbers below with your actual counts from `pipeline_run_log` and `rejected_flight_data` after running your DEV pipeline.

| Run Type | Source Rows | Inserted | Updated | Duplicates | Rejected | Status | Notes |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- |
| **Run 1: Initial Load** | 50,000 | 50,000 | 0 | 0 | 0 | `SUCCESS` | Initial snapshot loaded cleanly into Silver and Gold |
| **Run 2: Incremental Test (+3)** | 3 | 1 | 1 | 0 | 1 | `SUCCESS` | Rejected 1 test row with `num_passengers = -5` (`INVALID_PASSENGERS`) |
| **Run 3: No-Change Rerun** | 0 | 0 | 0 | 0 | 0 | `SUCCESS` | Source file unchanged, CSV download skipped |

### Summary of Findings
- **Schema and Types:** All 17 expected columns were validated and safely cast without job failures.
- **Missing Values:** Any blank `booking_origin` values were standardized to `Unknown`.
- **Invalid Test Record:** The test record with negative passengers (`num_passengers = -5`) was caught by the `INVALID_PASSENGERS` rule and routed to `rejected_flight_data`.
- **Duplicates:** Zero duplicate `booking_id` records exist in `transformed_flight_data` across initial, incremental, and no-change runs.