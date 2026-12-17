-- Select the new GCP project in BigQuery. Change flight_data_dev to flight_data_prod for PROD.
SELECT route, completed_bookings FROM flight_data_dev.route_insights ORDER BY completed_bookings DESC LIMIT 10;
SELECT booking_origin, total_bookings, conversion_rate FROM flight_data_dev.origin_insights ORDER BY total_bookings DESC;
SELECT is_weekend, COUNT(*) AS booking_attempts, AVG(booking_complete)*100 AS conversion_pct FROM flight_data_dev.transformed_flight_data GROUP BY is_weekend;
SELECT lead_time_category, COUNT(*) AS booking_attempts, SUM(booking_complete) AS completed_bookings FROM flight_data_dev.transformed_flight_data GROUP BY lead_time_category;
SELECT route, avg_flight_duration, avg_stay_length FROM flight_data_dev.route_insights ORDER BY total_bookings DESC;
