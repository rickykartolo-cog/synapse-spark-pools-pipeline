-- Financial domain gold tables: conformed dimensions and BI-ready facts.

CREATE DATABASE IF NOT EXISTS fin_gold;

DROP TABLE IF EXISTS fin_gold.dim_party;
CREATE TABLE fin_gold.dim_party (
  party_sk        BIGINT      NOT NULL,
  party_id        STRING      NOT NULL,
  name            STRING,
  email           STRING,
  phone           STRING,
  date_of_birth   DATE,
  country_code    STRING,
  segment         STRING,
  _valid_from     DATE        NOT NULL,
  _valid_to       DATE        NOT NULL,
  _is_current     BOOLEAN     NOT NULL,
  _hash_diff      STRING      NOT NULL,
  _ingest_ts      TIMESTAMP,
  _run_id         STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_gold/dimensions/dim_party';

DROP TABLE IF EXISTS fin_gold.dim_account;
CREATE TABLE fin_gold.dim_account (
  account_sk      BIGINT      NOT NULL,
  account_id      STRING      NOT NULL,
  party_id        STRING      NOT NULL,
  party_sk        BIGINT,
  account_type    STRING,
  currency_code   STRING,
  status          STRING,
  open_date       DATE,
  _valid_from     DATE        NOT NULL,
  _valid_to       DATE        NOT NULL,
  _is_current     BOOLEAN     NOT NULL,
  _hash_diff      STRING      NOT NULL,
  _ingest_ts      TIMESTAMP,
  _run_id         STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_gold/dimensions/dim_account';

DROP TABLE IF EXISTS fin_gold.dim_kyc_type;
CREATE TABLE fin_gold.dim_kyc_type (
  kyc_type_sk     BIGINT      NOT NULL,
  kyc_type_code   STRING      NOT NULL,
  kyc_type_name   STRING,
  description     STRING,
  _ingest_ts      TIMESTAMP,
  _run_id         STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_gold/dimensions/dim_kyc_type';

DROP TABLE IF EXISTS fin_gold.dim_date;
CREATE TABLE fin_gold.dim_date (
  date_key          INT         NOT NULL,
  date              DATE        NOT NULL,
  year              INT,
  quarter           INT,
  month             INT,
  day               INT,
  day_of_week       INT,
  day_name          STRING,
  month_name        STRING,
  is_weekend        BOOLEAN,
  is_holiday        BOOLEAN,
  fiscal_year       INT,
  _ingest_ts        TIMESTAMP,
  _run_id           STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_gold/dimensions/dim_date';

DROP TABLE IF EXISTS fin_gold.fact_account_transaction;
CREATE TABLE fin_gold.fact_account_transaction (
  date_key          INT           NOT NULL,
  party_sk          BIGINT,
  account_sk        BIGINT,
  transaction_id    STRING        NOT NULL,
  transaction_type  STRING,
  amount            DECIMAL(18,2),
  currency_code     STRING,
  transaction_ts    TIMESTAMP,
  status            STRING,
  _ingest_ts        TIMESTAMP,
  _run_id           STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_gold/facts/fact_account_transaction';

DROP TABLE IF EXISTS fin_gold.fact_kyc_status;
CREATE TABLE fin_gold.fact_kyc_status (
  date_key          INT       NOT NULL,
  party_sk          BIGINT,
  kyc_type_sk       BIGINT,
  status            STRING,
  checked_date      DATE,
  _ingest_ts        TIMESTAMP,
  _run_id           STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_gold/facts/fact_kyc_status';

DROP TABLE IF EXISTS fin_gold.fact_balance_snapshot;
CREATE TABLE fin_gold.fact_balance_snapshot (
  date_key        INT       NOT NULL,
  party_sk        BIGINT,
  account_sk      BIGINT,
  balance_amount  DECIMAL(18,2),
  currency_code   STRING,
  _ingest_ts      TIMESTAMP,
  _run_id         STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_gold/facts/fact_balance_snapshot';
