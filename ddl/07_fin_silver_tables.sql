-- Financial domain silver tables: cleansed, typed, deduplicated, hash-diff tracked.

CREATE DATABASE IF NOT EXISTS fin_silver;

DROP TABLE IF EXISTS fin_silver.sl_party;
CREATE TABLE fin_silver.sl_party (
  party_id        STRING      NOT NULL,
  name            STRING,
  email           STRING,
  phone           STRING,
  date_of_birth   DATE,
  country_code    STRING,
  segment         STRING,
  _hash_diff      STRING      NOT NULL,
  _ingest_ts      TIMESTAMP,
  _run_id         STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_silver/party';

DROP TABLE IF EXISTS fin_silver.sl_party_account;
CREATE TABLE fin_silver.sl_party_account (
  party_id        STRING      NOT NULL,
  account_id      STRING      NOT NULL,
  account_type    STRING,
  currency_code   STRING,
  status          STRING,
  open_date       DATE,
  _hash_diff      STRING      NOT NULL,
  _ingest_ts      TIMESTAMP,
  _run_id         STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_silver/party_account';

DROP TABLE IF EXISTS fin_silver.sl_party_kyc_record;
CREATE TABLE fin_silver.sl_party_kyc_record (
  party_id        STRING      NOT NULL,
  kyc_type_code   STRING      NOT NULL,
  status          STRING,
  checked_date    DATE,
  _hash_diff      STRING      NOT NULL,
  _ingest_ts      TIMESTAMP,
  _run_id         STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_silver/party_kyc_record';

DROP TABLE IF EXISTS fin_silver.sl_account_transaction;
CREATE TABLE fin_silver.sl_account_transaction (
  account_id        STRING        NOT NULL,
  transaction_id    STRING        NOT NULL,
  transaction_type  STRING,
  amount            DECIMAL(18,2),
  currency_code     STRING,
  transaction_ts    TIMESTAMP,
  status            STRING,
  _hash_diff        STRING        NOT NULL,
  _ingest_ts        TIMESTAMP,
  _run_id           STRING
) USING DELTA
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_silver/account_transaction';
