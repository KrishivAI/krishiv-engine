`MERGE INTO` a Delta table honours `krishiv.write.idempotencyKey`, as `UPDATE` and `DELETE` do: a statement repeated with the same key changes nothing and reports zero rows.
