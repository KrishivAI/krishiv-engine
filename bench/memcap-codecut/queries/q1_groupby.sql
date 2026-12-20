SELECT PULocationID, DOLocationID,
       date_trunc('hour', tpep_pickup_datetime) AS pickup_hour,
       count(*) AS trips, avg(fare_amount) AS avg_fare
FROM taxi
GROUP BY 1, 2, 3
