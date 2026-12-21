SELECT r.PULocationID, avg(p.tip_amount) AS avg_tip
FROM rides r JOIN payments p ON r.trip_id = p.trip_id
GROUP BY r.PULocationID
