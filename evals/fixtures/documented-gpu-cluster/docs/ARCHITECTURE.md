# Architecture

Pipeline stages: **extract** (copy source files from S3 to a landing path), **transform** (clean and conform), **adapt** (shape for consumers, including embeddings).

- Storage: S3 paths `s3://acme-lake/{extract,transform,adapt}/`. No UC volumes.
- Orchestration: Terraform manages all Databricks jobs. We do not use bundles.
- Compute: serverless for extract and transform. The `adapt` embedding task runs on a GPU cluster because serverless has no GPU option for our model.
- Keys: `order_id` in every table; `adapt.order_embeddings` has one row per `order_id`.
- Backfill: run the `adapt` job with `start_date` and `end_date`; the final write is a `MERGE` on `order_id`.
