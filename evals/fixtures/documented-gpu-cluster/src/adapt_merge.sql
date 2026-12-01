MERGE INTO adapt.order_embeddings AS t
USING staged_embeddings AS s
ON t.order_id = s.order_id
WHEN MATCHED AND s.computed_at > t.computed_at THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
