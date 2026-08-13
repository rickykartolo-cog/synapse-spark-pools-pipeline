-- Financial domain bronze tables (industry-agnostic party / account / KYC / transaction landing).
-- Landing tables are partitioned by ingest_date for incremental idempotency.

CREATE DATABASE IF NOT EXISTS fin_bronze;

DROP TABLE IF EXISTS fin_bronze.br_party;
CREATE TABLE fin_bronze.br_party (
  party_id            STRING  NOT NULL,
  source_system       STRING,
  raw_name            STRING,
  raw_email           STRING,
  raw_phone           STRING,
  raw_address_json    STRING,
  raw_date_of_birth   STRING,
  raw_country_code    STRING,
  raw_segment         STRING,
  ingest_date         DATE    NOT NULL,
  _ingest_ts          TIMESTAMP,
  _run_id             STRING
) USING DELTA
PARTITIONED BY (ingest_date)
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_bronze/party';

DROP TABLE IF EXISTS fin_bronze.br_party_account;
CREATE TABLE fin_bronze.br_party_account (
  party_id        STRING  NOT NULL,
  account_id      STRING  NOT NULL,
  account_type    STRING,
  currency_code   STRING,
  status          STRING,
  open_date       STRING,
  ingest_date     DATE    NOT NULL,
  _ingest_ts      TIMESTAMP,
  _run_id         STRING
) USING DELTA
PARTITIONED BY (ingest_date)
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_bronze/party_account';

DROP TABLE IF EXISTS fin_bronze.br_party_kyc_record;
CREATE TABLE fin_bronze.br_party_kyc_record (
  party_id        STRING  NOT NULL,
  kyc_type_code   STRING  NOT NULL,
  status          STRING,
  checked_date    STRING,
  ingest_date     DATE    NOT NULL,
  _ingest_ts      TIMESTAMP,
  _run_id         STRING
) USING DELTA
PARTITIONED BY (ingest_date)
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_bronze/party_kyc_record';

DROP TABLE IF EXISTS fin_bronze.br_account_transaction;
CREATE TABLE fin_bronze.br_account_transaction (
  account_id        STRING  NOT NULL,
  transaction_id    STRING  NOT NULL,
  transaction_type  STRING,
  amount            STRING,
  currency_code     STRING,
  transaction_ts    STRING,
  status            STRING,
  ingest_date       DATE    NOT NULL,
  _ingest_ts        TIMESTAMP,
  _run_id           STRING
) USING DELTA
PARTITIONED BY (ingest_date)
LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/fin_bronze/account_transaction';
