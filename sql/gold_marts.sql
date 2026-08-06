-- Gold curated award marts (Databricks SQL / DuckDB-compatible).
CREATE OR REPLACE TABLE gold.award_spend_by_agency AS
SELECT agency, COUNT(*) AS awards, ROUND(SUM(amount), 2) AS total_amount,
       ROUND(AVG(amount), 2) AS avg_amount
FROM silver.awards_current GROUP BY agency ORDER BY total_amount DESC;

CREATE OR REPLACE TABLE gold.award_status_funnel AS
SELECT status, COUNT(*) AS awards, ROUND(SUM(amount), 2) AS total_amount
FROM silver.awards_current GROUP BY status;

CREATE OR REPLACE TABLE gold.program_summary AS
SELECT program, COUNT(*) AS awards, ROUND(SUM(amount), 2) AS total_amount
FROM silver.awards_current GROUP BY program ORDER BY total_amount DESC;
