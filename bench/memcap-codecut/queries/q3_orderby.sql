SELECT trip_id, PULocationID, DOLocationID, tpep_pickup_datetime
FROM rides
ORDER BY tpep_pickup_datetime, trip_id
