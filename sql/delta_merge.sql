-- Delta Lake CDC MERGE (Databricks SQL) — the SQL form of the silver upsert.
-- Reference for the pyspark/silver_merge.py DeltaTable API; the local mirror in
-- src/lakehouse.py runs the DuckDB ON CONFLICT equivalent.

-- Deduplicate bronze to the latest change per award, drop DQ failures (deletes exempt)
CREATE OR REPLACE TEMP VIEW changes AS
SELECT * EXCEPT(_rn) FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY award_id ORDER BY cdc_ts DESC) AS _rn
  FROM grants_platform.bronze.awards_cdc
) WHERE _rn = 1
  AND (op = 'D' OR (amount > 0
       AND status IN ('Posted','Awarded','Active','Closed')
       AND award_id IS NOT NULL));

-- SCD1 current-state upsert
MERGE INTO grants_platform.silver.awards_current AS t
USING changes AS s
ON t.award_id = s.award_id
WHEN MATCHED AND s.op = 'D' THEN DELETE
WHEN MATCHED AND s.op = 'U' THEN UPDATE SET
     t.agency = s.agency, t.program = s.program, t.status = s.status,
     t.amount = s.amount, t.recipient_id = s.recipient_id, t.cdc_ts = s.cdc_ts,
     t._updated_at = current_timestamp()
WHEN NOT MATCHED AND s.op <> 'D' THEN INSERT
     (award_id, agency, program, status, amount, recipient_id, cdc_ts, _updated_at)
     VALUES (s.award_id, s.agency, s.program, s.status, s.amount, s.recipient_id,
             s.cdc_ts, current_timestamp());

-- SCD2 history: close current versions being changed
MERGE INTO grants_platform.silver.awards_history AS h
USING changes AS s
ON h.award_id = s.award_id AND h.is_current = true
WHEN MATCHED THEN UPDATE SET h.valid_to = s.cdc_ts, h.is_current = false;

-- ... then insert new versions (append)
INSERT INTO grants_platform.silver.awards_history
SELECT award_id, agency, program, status, amount, recipient_id,
       cdc_ts AS valid_from, CAST(NULL AS STRING) AS valid_to, true AS is_current
FROM changes WHERE op IN ('I','U');

-- Performance maintenance on the hot path
OPTIMIZE grants_platform.silver.awards_current ZORDER BY (agency, award_id);
