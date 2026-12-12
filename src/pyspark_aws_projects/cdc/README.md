# 6. cdc: full load + ongoing replication (capstone)
- **Flow:** DMS output in a temp S3 bucket -> S3 event -> Lambda -> Glue job -> merged files in a final bucket.
  Source data: 101 `Persons` rows plus I/U/D change files (`Op,id,FullName,City`; full load is `LOAD*.csv`).
- **Local plan:** LocalStack (S3, Lambda, IAM; verify what the free tier offers) and the merge as plain PySpark.
  DMS is simulated by writing files. Improve on the course: no read-and-overwrite of the same path, set-based merge.
- **Deps groups:** `spark`, `aws`. **Status:** skeleton.
