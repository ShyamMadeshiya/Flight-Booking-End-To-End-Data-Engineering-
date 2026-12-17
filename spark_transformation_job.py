"""Dataproc: Bronze -> staging -> Silver MERGE -> Gold and views, all in one file."""
import argparse
import logging

LOG = logging.getLogger(__name__)
FIELDS = "num_passengers sales_channel trip_type purchase_lead length_of_stay flight_hour flight_day route booking_origin wants_extra_baggage wants_preferred_seat wants_in_flight_meals flight_duration booking_complete booking_id updated_at change_id".split()
INTS = "num_passengers purchase_lead length_of_stay flight_hour wants_extra_baggage wants_preferred_seat wants_in_flight_meals booking_complete change_id".split()
BUSINESS = FIELDS + ["is_weekend", "lead_time_category"]


def transform(spark, uri, staging, run_id, source_count):
    from pyspark.sql import functions as F
    raw = (spark.read.option("header", True).option("enforceSchema", False)
           .option("mode", "FAILFAST").option("multiLine", True)
           .schema(", ".join(f"{c} STRING" for c in FIELDS)).csv(uri))
    if raw.count() != source_count:
        raise ValueError("Bronze row count mismatch")
    if not source_count:
        return
    raw = raw.withColumn("raw_payload", F.to_json(F.struct(*FIELDS), {"ignoreNullFields": "false"}))
    for c in INTS:
        raw = raw.withColumn(c, F.expr(f"try_cast(trim({c}) AS BIGINT)"))
    raw = raw.withColumn("flight_duration", F.expr("try_cast(trim(flight_duration) AS DOUBLE)"))
    raw = raw.withColumn("updated_at", F.expr("try_cast(trim(updated_at) AS TIMESTAMP)"))
    for c in set(FIELDS) - set(INTS) - {"flight_duration", "updated_at"}:
        raw = raw.withColumn(c, F.trim(F.col(c)))
    raw.createOrReplaceTempView("raw_bookings")
    # Spark SQL runs here, on the Spark DataFrame, not on BigQuery tables.
    projection = ", ".join(c for c in FIELDS if c not in {"route", "booking_origin"})
    staged = spark.sql(f"""
        SELECT {projection}, raw_payload, UPPER(route) AS route,
            COALESCE(NULLIF(booking_origin,''),'Unknown') AS booking_origin,
            CASE WHEN flight_day IN ('Sat','Sun') THEN 1 ELSE 0 END AS is_weekend,
            CASE WHEN purchase_lead < 7 THEN 'Last-Minute'
                 WHEN purchase_lead < 30 THEN 'Short-Term' ELSE 'Long-Term' END AS lead_time_category,
            CASE
                WHEN booking_id IS NULL OR booking_id='' THEN 'MISSING_BOOKING_ID'
                WHEN change_id IS NULL OR change_id<=0 THEN 'INVALID_CHANGE_ID'
                WHEN updated_at IS NULL THEN 'INVALID_UPDATED_AT'
                WHEN num_passengers IS NULL OR num_passengers<=0 THEN 'INVALID_PASSENGERS'
                WHEN purchase_lead IS NULL OR purchase_lead<0 THEN 'INVALID_PURCHASE_LEAD'
                WHEN length_of_stay IS NULL OR length_of_stay<0 THEN 'INVALID_STAY'
                WHEN flight_hour IS NULL OR flight_hour NOT BETWEEN 0 AND 23 THEN 'INVALID_HOUR'
                WHEN flight_day IS NULL OR flight_day NOT IN ('Mon','Tue','Wed','Thu','Fri','Sat','Sun') THEN 'INVALID_DAY'
                WHEN route IS NULL OR NOT (UPPER(route) RLIKE '^[A-Z]{{6}}$') THEN 'INVALID_ROUTE'
                WHEN sales_channel IS NULL OR sales_channel NOT IN ('Internet','Mobile') THEN 'INVALID_CHANNEL'
                WHEN trip_type IS NULL OR trip_type NOT IN ('RoundTrip','CircleTrip','OneWay') THEN 'INVALID_TRIP_TYPE'
                WHEN flight_duration IS NULL OR isnan(flight_duration) OR flight_duration<=0 OR ABS(flight_duration)=CAST('Infinity' AS DOUBLE) THEN 'INVALID_DURATION'
                WHEN booking_complete IS NULL OR booking_complete NOT IN (0,1) THEN 'INVALID_BOOKING_STATUS'
                WHEN wants_extra_baggage IS NULL OR wants_extra_baggage NOT IN (0,1)
                  OR wants_preferred_seat IS NULL OR wants_preferred_seat NOT IN (0,1)
                  OR wants_in_flight_meals IS NULL OR wants_in_flight_meals NOT IN (0,1) THEN 'INVALID_PREFERENCE'
            END AS rejection_reason
        FROM raw_bookings
    """)
    staged = (staged.withColumn("run_id", F.lit(run_id)).withColumn("is_weekend", F.col("is_weekend").cast("long"))
              .select(*BUSINESS, "raw_payload", "rejection_reason", "run_id").cache())
    LOG.info("Staging: valid=%s rejected=%s", staged.filter("rejection_reason IS NULL").count(), staged.filter("rejection_reason IS NOT NULL").count())
    # Only working staging is overwritten. The persistent Silver table is merged.
    staged.write.format("bigquery").option("table", staging).option("writeMethod", "direct").mode("overwrite").save()
    staged.unpersist()


def publish(bq, base, location, args):
    from google.cloud import bigquery
    def query(sql, params=()):
        config = bigquery.QueryJobConfig(query_parameters=[bigquery.ScalarQueryParameter(k,t,v) for k,t,v in params])
        return bq.query(sql, location=location, job_config=config).result()
    params = [("run","STRING",args.run_id),("before","INT64",args.before),("upper","INT64",args.upper),
              ("source_count","INT64",args.source_count),("pages","INT64",args.pages),
              ("previous_revision","STRING",args.previous_revision),("revision","STRING",args.revision)]
    # DDL is outside the transaction; the tables' data changes are atomic below.
    types = {**{c:"INT64" for c in INTS},"updated_at":"TIMESTAMP","flight_duration":"FLOAT64","is_weekend":"INT64"}
    schema = ", ".join(f"{c} {types.get(c,'STRING')}" for c in BUSINESS)
    query(f"""CREATE TABLE IF NOT EXISTS `{base}.transformed_flight_data` ({schema}) CLUSTER BY booking_id;
      CREATE TABLE IF NOT EXISTS `{base}.staging_flight_data` ({schema}, raw_payload STRING, rejection_reason STRING, run_id STRING);
      CREATE TABLE IF NOT EXISTS `{base}.rejected_flight_data` (rejection_id STRING, booking_id STRING, change_id INT64, raw_payload STRING, rejection_reason STRING, run_id STRING, rejected_at TIMESTAMP);
      CREATE TABLE IF NOT EXISTS `{base}.route_insights` (route STRING,total_bookings INT64,completed_bookings INT64,avg_flight_duration FLOAT64,avg_stay_length FLOAT64,conversion_rate FLOAT64);
      CREATE TABLE IF NOT EXISTS `{base}.origin_insights` (booking_origin STRING,total_bookings INT64,completed_bookings INT64,conversion_rate FLOAT64,avg_purchase_lead FLOAT64);
      CREATE OR REPLACE VIEW `{base}.vw_route_insights` AS SELECT * FROM `{base}.route_insights`;
      CREATE OR REPLACE VIEW `{base}.vw_origin_insights` AS SELECT * FROM `{base}.origin_insights`;""")
    updates = ", ".join(f"{c}=S.{c}" for c in BUSINESS if c != "booking_id")
    columns = ", ".join(BUSINESS)
    values = ", ".join(f"S.{c}" for c in BUSINESS)
    # This is BigQuery SQL (not Spark SQL), executed from the same Python file.
    query(f"""
        DECLARE rejected INT64 DEFAULT 0; DECLARE duplicates INT64 DEFAULT 0;
        DECLARE inserted INT64 DEFAULT 0; DECLARE updated INT64 DEFAULT 0;
        DECLARE unchanged INT64 DEFAULT 0; DECLARE before_count INT64; DECLARE after_count INT64;
        BEGIN TRANSACTION;
        IF (SELECT COUNT(*) FROM `{base}.pipeline_watermark` WHERE last_change_id=@before AND COALESCE(source_revision,'')=@previous_revision) != 1 THEN
            RAISE USING MESSAGE='Watermark changed; refusing stale batch';
        END IF;
        SET before_count=(SELECT COUNT(*) FROM `{base}.transformed_flight_data`);
        IF @source_count>0 THEN
            IF (SELECT COUNT(*) FROM `{base}.staging_flight_data` WHERE run_id=@run)!=@source_count THEN
                RAISE USING MESSAGE='Staging count mismatch';
            END IF;
            SET rejected=(SELECT COUNT(*) FROM `{base}.staging_flight_data` WHERE run_id=@run AND rejection_reason IS NOT NULL);
            MERGE `{base}.rejected_flight_data` T USING (
                SELECT TO_HEX(SHA256(CONCAT(raw_payload,'|',rejection_reason))) rejection_id,
                    booking_id,change_id,raw_payload,rejection_reason,run_id
                FROM `{base}.staging_flight_data` WHERE run_id=@run AND rejection_reason IS NOT NULL
                QUALIFY ROW_NUMBER() OVER(PARTITION BY TO_HEX(SHA256(CONCAT(raw_payload,'|',rejection_reason))) ORDER BY change_id DESC)=1
            ) S ON T.rejection_id=S.rejection_id
            WHEN NOT MATCHED THEN INSERT (rejection_id,booking_id,change_id,raw_payload,rejection_reason,run_id,rejected_at)
              VALUES(S.rejection_id,S.booking_id,S.change_id,S.raw_payload,S.rejection_reason,S.run_id,CURRENT_TIMESTAMP());
            CREATE TEMP TABLE candidates AS
              SELECT * FROM `{base}.staging_flight_data` WHERE run_id=@run AND rejection_reason IS NULL
              QUALIFY ROW_NUMBER() OVER(PARTITION BY booking_id ORDER BY change_id DESC,raw_payload DESC)=1;
            SET duplicates=@source_count-rejected-(SELECT COUNT(*) FROM candidates);
            SET inserted=(SELECT COUNT(*) FROM candidates S LEFT JOIN `{base}.transformed_flight_data` T USING(booking_id) WHERE T.booking_id IS NULL);
            SET updated=(SELECT COUNT(*) FROM candidates S JOIN `{base}.transformed_flight_data` T USING(booking_id) WHERE S.change_id>T.change_id);
            SET unchanged=(SELECT COUNT(*) FROM candidates)-inserted-updated;
            MERGE `{base}.transformed_flight_data` T USING candidates S ON T.booking_id=S.booking_id
              WHEN MATCHED AND S.change_id>T.change_id THEN UPDATE SET {updates}
              WHEN NOT MATCHED THEN INSERT ({columns}) VALUES ({values});
        END IF;
        SET after_count=(SELECT COUNT(*) FROM `{base}.transformed_flight_data`);
        IF after_count!=before_count+inserted OR @source_count!=rejected+duplicates+inserted+updated+unchanged
            OR after_count!=(SELECT COUNT(DISTINCT booking_id) FROM `{base}.transformed_flight_data`) THEN
            RAISE USING MESSAGE='Silver reconciliation failed';
        END IF;
        TRUNCATE TABLE `{base}.route_insights`;
        INSERT INTO `{base}.route_insights`
          SELECT route,COUNT(*),SUM(booking_complete),AVG(flight_duration),AVG(length_of_stay),AVG(booking_complete)*100
          FROM `{base}.transformed_flight_data` GROUP BY route;
        TRUNCATE TABLE `{base}.origin_insights`;
        INSERT INTO `{base}.origin_insights`
          SELECT booking_origin,COUNT(*),SUM(booking_complete),AVG(booking_complete)*100,AVG(purchase_lead)
          FROM `{base}.transformed_flight_data` GROUP BY booking_origin;
        IF (SELECT COALESCE(SUM(total_bookings),0) FROM `{base}.route_insights`)!=after_count
            OR (SELECT COALESCE(SUM(total_bookings),0) FROM `{base}.origin_insights`)!=after_count THEN
            RAISE USING MESSAGE='Gold reconciliation failed';
        END IF;
        UPDATE `{base}.pipeline_watermark` SET last_change_id=@upper,source_revision=@revision WHERE TRUE;
        UPDATE `{base}.pipeline_run_log` SET status='SUCCESS',ended_at=CURRENT_TIMESTAMP(),watermark_after=@upper,revision_after=@revision,
          source_count=@source_count,api_pages=@pages,rejected_count=rejected,duplicate_count=duplicates,
          inserted_count=inserted,updated_count=updated,unchanged_count=unchanged,target_count=after_count,error_message=NULL WHERE run_id=@run;
        COMMIT TRANSACTION;
    """, params)


def main(args):
    from google.cloud import bigquery
    from pyspark.sql import SparkSession
    bq = bigquery.Client(project=args.project)
    base = f"{args.project}.{args.dataset}"
    def audit_status():
        cfg = bigquery.QueryJobConfig(query_parameters=[bigquery.ScalarQueryParameter("run","STRING",args.run_id)])
        return list(bq.query(f"SELECT status FROM `{base}.pipeline_run_log` WHERE run_id=@run",location=args.location,job_config=cfg).result())[0].status
    if audit_status() == "SUCCESS":
        return  # same run already committed
    # Create working staging schema before the connector's first write.
    types = {**{c: "INT64" for c in INTS}, "updated_at": "TIMESTAMP",
             "flight_duration": "FLOAT64", "is_weekend": "INT64"}
    schema = ", ".join(f"{c} {types.get(c, 'STRING')}" for c in BUSINESS)
    bq.query(f"CREATE TABLE IF NOT EXISTS `{base}.staging_flight_data` ({schema}, raw_payload STRING, rejection_reason STRING, run_id STRING)", location=args.location).result()
    spark = SparkSession.builder.appName("FlightBooking").getOrCreate()
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        transform(spark,args.uri,f"{args.project}:{args.dataset}.staging_flight_data",args.run_id,args.source_count)
        publish(bq,base,args.location,args)
        LOG.info("Published %s successfully", args.run_id)
    except Exception as exc:
        cfg = bigquery.QueryJobConfig(query_parameters=[bigquery.ScalarQueryParameter("run","STRING",args.run_id),bigquery.ScalarQueryParameter("err","STRING",str(exc)[:2000])])
        try:
            bq.query(f"UPDATE `{base}.pipeline_run_log` SET status='FAILED',ended_at=CURRENT_TIMESTAMP(),error_message=@err WHERE run_id=@run AND status!='SUCCESS'",location=args.location,job_config=cfg).result()
        except Exception:
            LOG.exception("Could not save failure audit")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    p = argparse.ArgumentParser()
    for name in ("project","dataset","uri","run_id","previous_revision","revision"):
        p.add_argument("--"+name, required=True)
    p.add_argument("--location", default="us-central1")
    for name in ("before","upper","source_count","pages"):
        p.add_argument("--"+name, type=int, required=True)
    main(p.parse_args())
