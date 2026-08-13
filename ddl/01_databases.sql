-- Azure Synapse Spark 3.4 / Delta Lake 2.4
-- Database definitions for the mock enterprise sales warehouse.
-- Replace <storage_account> with the target ADLS Gen2 account before deployment.

CREATE DATABASE IF NOT EXISTS control
  LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/_control';

CREATE DATABASE IF NOT EXISTS sales_bronze
  LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/bronze';

CREATE DATABASE IF NOT EXISTS sales_silver
  LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/silver';

CREATE DATABASE IF NOT EXISTS sales_gold
  LOCATION 'abfss://lake@<storage_account>.dfs.core.windows.net/gold';
