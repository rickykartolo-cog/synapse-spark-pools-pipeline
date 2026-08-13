-- Serverless SQL views over fin_gold for BI reporting.
-- These views are syntactic sugar over the Delta tables and are safe to query
-- from Power BI / Analysis Services / ad-hoc SQL clients.

DROP VIEW IF EXISTS fin_gold.vw_fin_customer_summary;
GO
CREATE VIEW fin_gold.vw_fin_customer_summary AS
SELECT
    p.party_sk,
    p.party_id,
    p.name          AS party_name,
    p.email,
    p.country_code,
    p.segment,
    COUNT(DISTINCT a.account_id)    AS account_count,
    MAX(CASE WHEN kyc_overall.status = 'VERIFIED' THEN 1 ELSE 0 END) AS kyc_verified_flag
FROM fin_gold.dim_party p
LEFT JOIN fin_gold.dim_account a
    ON a.party_sk = p.party_sk AND a._is_current = 1
LEFT JOIN (
    SELECT
        ks.party_sk,
        MAX_BY(ks.status, ks.checked_date) AS status
    FROM fin_gold.fact_kyc_status ks
    GROUP BY ks.party_sk
) kyc_overall
    ON kyc_overall.party_sk = p.party_sk
WHERE p._is_current = 1
GROUP BY p.party_sk, p.party_id, p.name, p.email, p.country_code, p.segment;
GO

DROP VIEW IF EXISTS fin_gold.vw_fin_account_transactions;
GO
CREATE VIEW fin_gold.vw_fin_account_transactions AS
SELECT
    t.date_key,
    d.date,
    d.year,
    d.month,
    p.party_sk,
    p.name          AS party_name,
    p.country_code,
    a.account_sk,
    a.account_id,
    a.account_type,
    a.currency_code AS account_currency,
    t.transaction_id,
    t.transaction_type,
    t.amount,
    t.currency_code AS transaction_currency,
    t.transaction_ts,
    t.status
FROM fin_gold.fact_account_transaction t
JOIN fin_gold.dim_date d   ON d.date_key = t.date_key
JOIN fin_gold.dim_party p  ON p.party_sk = t.party_sk  AND p._is_current = 1
JOIN fin_gold.dim_account a ON a.account_sk = t.account_sk AND a._is_current = 1;
GO

DROP VIEW IF EXISTS fin_gold.vw_fin_kyc_status_current;
GO
CREATE VIEW fin_gold.vw_fin_kyc_status_current AS
SELECT
    ks.date_key,
    p.party_sk,
    p.name          AS party_name,
    k.kyc_type_sk,
    k.kyc_type_code,
    k.kyc_type_name,
    ks.status,
    ks.checked_date
FROM fin_gold.fact_kyc_status ks
JOIN fin_gold.dim_party p     ON p.party_sk = ks.party_sk AND p._is_current = 1
JOIN fin_gold.dim_kyc_type k  ON k.kyc_type_sk = ks.kyc_type_sk;
GO

DROP VIEW IF EXISTS fin_gold.vw_fin_account_balance_summary;
GO
CREATE VIEW fin_gold.vw_fin_account_balance_summary AS
SELECT
    b.date_key,
    d.date,
    p.party_sk,
    p.name          AS party_name,
    a.account_sk,
    a.account_id,
    a.account_type,
    b.balance_amount,
    b.currency_code
FROM fin_gold.fact_balance_snapshot b
JOIN fin_gold.dim_date d      ON d.date_key = b.date_key
JOIN fin_gold.dim_party p     ON p.party_sk = b.party_sk AND p._is_current = 1
JOIN fin_gold.dim_account a   ON a.account_sk = b.account_sk AND a._is_current = 1;
GO
