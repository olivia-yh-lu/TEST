CREATE OR REPLACE TABLE `fm-dpa-developer.test_processing.spec` (
  product_key STRING,
  product_id STRING,
  spec_id STRING,
  name STRING,
  updated_at TIMESTAMP,
  deleted_at TIMESTAMP,
  version INT64,
  batch_id STRING,
  batch_channel STRING,
  batch_type INT64,
  batch_created_date_time TIMESTAMP,
  batch_updated_date_time TIMESTAMP,
  batch_expired_date_time TIMESTAMP
)
PARTITION BY TIMESTAMP_TRUNC(batch_expired_date_time, DAY)
	OPTIONS (
		partition_expiration_days = 1
);

CREATE OR REPLACE TABLE `fm-dpa-developer.test_processing.option` (
  option_key STRING,
  option_id STRING,
  spec_id STRING,
  value STRING,
  updated_at TIMESTAMP,
  deleted_at TIMESTAMP,
  version INT64,
  batch_id STRING,
  batch_channel STRING,
  batch_type INT64,
  batch_created_date_time TIMESTAMP,
  batch_updated_date_time TIMESTAMP,
  batch_expired_date_time TIMESTAMP
)
PARTITION BY TIMESTAMP_TRUNC(batch_expired_date_time, DAY)
	OPTIONS (
		partition_expiration_days = 1
);

CREATE OR REPLACE TABLE `fm-dpa-developer.test_processing.spu` (
  product_key STRING,
  product_id STRING,
  title STRING,
  category_id STRING,
  is_active BOOL,
  list_start_at TIMESTAMP,
  list_end_at TIMESTAMP,
  attributes JSON,
  spec_template STRUCT<
    spec_ids ARRAY<STRING>
  >,
  updated_at TIMESTAMP,
  deleted_at TIMESTAMP,
  version INT64,
  batch_id STRING,
  batch_channel STRING,
  batch_type INT64,
  batch_created_date_time TIMESTAMP,
  batch_updated_date_time TIMESTAMP,
  batch_expired_date_time TIMESTAMP
)
PARTITION BY TIMESTAMP_TRUNC(batch_expired_date_time, DAY)
	OPTIONS (
		partition_expiration_days = 1
);

CREATE OR REPLACE TABLE `fm-dpa-developer.test_processing.sku` (
  sku_key STRING,
  sku_id STRING,
  product_id STRING,
  spec_options ARRAY<STRUCT<
    spec_id STRING,
    option_id STRING
  >>,
  sale_price FLOAT64,
  currency STRING,
  is_listed BOOL,
  list_start_at TIMESTAMP,
  list_end_at TIMESTAMP,
  updated_at TIMESTAMP,
  deleted_at TIMESTAMP,
  version INT64,
  batch_id STRING,
  batch_channel STRING,
  batch_type INT64,
  batch_created_date_time TIMESTAMP,
  batch_updated_date_time TIMESTAMP,
  batch_expired_date_time TIMESTAMP
)
PARTITION BY TIMESTAMP_TRUNC(batch_expired_date_time, DAY)
	OPTIONS (
		partition_expiration_days = 1
);

CREATE OR REPLACE TABLE `fm-dpa-developer.test_processing.stock` (
  sku_key STRING,
  sku_id STRING,
  location_id STRING,
  available_qty INT64,
  updated_at TIMESTAMP,
  source_ts TIMESTAMP,
  version INT64,
  batch_id STRING,
  batch_channel STRING,
  batch_type INT64,
  batch_created_date_time TIMESTAMP,
  batch_updated_date_time TIMESTAMP,
  batch_expired_date_time TIMESTAMP
)
PARTITION BY TIMESTAMP_TRUNC(batch_expired_date_time, DAY)
	OPTIONS (
		partition_expiration_days = 1
);

CREATE OR REPLACE TABLE `fm-dpa-developer.test_published.d_spec` (
  product_key STRING,
  product_id STRING,
  spec_id STRING,
  name STRING,
  updated_at TIMESTAMP,
  deleted_at TIMESTAMP,
  version INT64,
  batch_id STRING,
  batch_channel STRING,
  batch_type INT64,
  batch_created_date_time TIMESTAMP,
  batch_updated_date_time TIMESTAMP,
  batch_expired_date_time TIMESTAMP
)
PARTITION BY TIMESTAMP_TRUNC(batch_expired_date_time, DAY)
	OPTIONS (
		partition_expiration_days = 1
);

CREATE OR REPLACE TABLE `fm-dpa-developer.test_published.d_option` (
  option_key STRING,
  option_id STRING,
  spec_id STRING,
  value STRING,
  updated_at TIMESTAMP,
  deleted_at TIMESTAMP,
  version INT64,
  batch_id STRING,
  batch_channel STRING,
  batch_type INT64,
  batch_created_date_time TIMESTAMP,
  batch_updated_date_time TIMESTAMP,
  batch_expired_date_time TIMESTAMP
)
PARTITION BY TIMESTAMP_TRUNC(batch_expired_date_time, DAY)
	OPTIONS (
		partition_expiration_days = 1
);

CREATE OR REPLACE TABLE `fm-dpa-developer.test_published.d_spu` (
  product_key STRING,
  product_id STRING,
  title STRING,
  category_id STRING,
  is_active BOOL,
  list_start_at TIMESTAMP,
  list_end_at TIMESTAMP,
  attributes JSON,
  spec_template STRUCT<
    spec_ids ARRAY<STRING>
  >,
  updated_at TIMESTAMP,
  deleted_at TIMESTAMP,
  version INT64,
  batch_id STRING,
  batch_channel STRING,
  batch_type INT64,
  batch_created_date_time TIMESTAMP,
  batch_updated_date_time TIMESTAMP,
  batch_expired_date_time TIMESTAMP
)
PARTITION BY TIMESTAMP_TRUNC(batch_expired_date_time, DAY)
	OPTIONS (
		partition_expiration_days = 1
);

CREATE OR REPLACE TABLE `fm-dpa-developer.test_published.d_sku` (
  sku_key STRING,
  sku_id STRING,
  product_id STRING,
  spec_options ARRAY<STRUCT<
    spec_id STRING,
    option_id STRING
  >>,
  sale_price FLOAT64,
  currency STRING,
  is_listed BOOL,
  list_start_at TIMESTAMP,
  list_end_at TIMESTAMP,
  updated_at TIMESTAMP,
  deleted_at TIMESTAMP,
  version INT64,
  batch_id STRING,
  batch_channel STRING,
  batch_type INT64,
  batch_created_date_time TIMESTAMP,
  batch_updated_date_time TIMESTAMP,
  batch_expired_date_time TIMESTAMP
)
PARTITION BY TIMESTAMP_TRUNC(batch_expired_date_time, DAY)
	OPTIONS (
		partition_expiration_days = 1
);

CREATE OR REPLACE TABLE `fm-dpa-developer.test_published.d_stock` (
  sku_key STRING,
  sku_id STRING,
  location_id STRING,
  available_qty INT64,
  updated_at TIMESTAMP,
  source_ts TIMESTAMP,
  version INT64,
  batch_id STRING,
  batch_channel STRING,
  batch_type INT64,
  batch_created_date_time TIMESTAMP,
  batch_updated_date_time TIMESTAMP,
  batch_expired_date_time TIMESTAMP
)
PARTITION BY TIMESTAMP_TRUNC(batch_expired_date_time, DAY)
	OPTIONS (
		partition_expiration_days = 1
);