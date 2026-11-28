-- MCO2 data prep: extract 20k flat rows (10k Manhattan + 10k other boroughs)
-- from the MCO1 nyc_taxi_warehouse star schema into mco2_prep.rides

CREATE DATABASE IF NOT EXISTS mco2_prep;
DROP TABLE IF EXISTS mco2_prep.rides;

CREATE TABLE mco2_prep.rides AS
SELECT * FROM (
  (SELECT f.ride_id,
          CAST(TIMESTAMP(CONCAT_WS('-', d.year, d.month, d.day),
                         MAKETIME(d.hour, d.minute, d.second)) AS DATETIME) AS pickup_datetime,
          l.borough AS pickup_borough, l.zone AS pickup_zone,
          f.trip_distance, f.fare_amount, p.payment_type_name AS payment_type
   FROM nyc_taxi_warehouse.fact_taxi_rides f
   JOIN nyc_taxi_warehouse.dim_location     l ON f.pickup_location_id = l.location_id
   JOIN nyc_taxi_warehouse.dim_datetime     d ON f.pickup_datetime_id = d.datetime_id
   JOIN nyc_taxi_warehouse.dim_payment_type p ON f.payment_type_id    = p.payment_type_id
   WHERE f.ride_id % 200 = 0
     AND l.borough = 'Manhattan'
     AND f.pickup_datetime_id <> -1 AND f.fare_amount > 0
   ORDER BY RAND() LIMIT 10000)
  UNION ALL
  (SELECT f.ride_id,
          CAST(TIMESTAMP(CONCAT_WS('-', d.year, d.month, d.day),
                         MAKETIME(d.hour, d.minute, d.second)) AS DATETIME),
          l.borough, l.zone,
          f.trip_distance, f.fare_amount, p.payment_type_name
   FROM nyc_taxi_warehouse.fact_taxi_rides f
   JOIN nyc_taxi_warehouse.dim_location     l ON f.pickup_location_id = l.location_id
   JOIN nyc_taxi_warehouse.dim_datetime     d ON f.pickup_datetime_id = d.datetime_id
   JOIN nyc_taxi_warehouse.dim_payment_type p ON f.payment_type_id    = p.payment_type_id
   WHERE f.ride_id % 200 = 0
     AND l.borough NOT IN ('Manhattan', 'Unknown')
     AND f.pickup_datetime_id <> -1 AND f.fare_amount > 0
   ORDER BY RAND() LIMIT 10000)
) t;

ALTER TABLE mco2_prep.rides ADD PRIMARY KEY (ride_id);

SELECT pickup_borough = 'Manhattan' AS is_manhattan, COUNT(*) AS row_count
FROM mco2_prep.rides GROUP BY is_manhattan;
