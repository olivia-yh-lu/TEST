CREATE OR REPLACE VIEW `fm-dpa-developer.service.test_output_all` AS
SELECT
  sku.sku_id AS id,
  spu.title AS title,
  [spu.category_id] AS categories,  -- 可改成 ARRAY 形式
  STRUCT(
    sku.sale_price AS price,
    sku.currency AS currencyCode
  ) AS priceInfo,
  CASE
    WHEN sku.sale_price <= 0 THEN 'OUT_OF_STOCK'
    WHEN sku.is_listed = FALSE THEN 'OUT_OF_STOCK'
    WHEN stock.available_qty <= 0 OR stock.available_qty IS NULL THEN 'OUT_OF_STOCK'
    ELSE 'IN_STOCK'
  END AS availability,
  control_center.max_date_time([ sku.batch_created_date_time, spu.batch_created_date_time, stock.batch_created_date_time ]) AS batch_created_date_time,
  control_center.max_date_time([ sku.batch_updated_date_time, spu.batch_updated_date_time, stock.batch_updated_date_time ]) AS  batch_updated_date_time
FROM `fm-dpa-developer.test_published.d_sku` AS sku
LEFT JOIN `fm-dpa-developer.test_published.d_spu` AS spu
  ON sku.product_id = spu.product_id
LEFT JOIN `fm-dpa-developer.test_published.d_stock` AS stock
  ON sku.sku_id = stock.sku_id
WHERE sku.batch_expired_date_time = TIMESTAMP('9999-12-31 15:59:59+0000')
  AND spu.batch_expired_date_time = TIMESTAMP('9999-12-31 15:59:59+0000')
  AND stock.batch_expired_date_time = TIMESTAMP('9999-12-31 15:59:59+0000');

CREATE OR REPLACE VIEW `fm-dpa-developer.service.test_output_change` AS
SELECT
	product.id,
    product.categories,
	product.title,
	product.priceInfo,
	product.availability
FROM service.test_output_all product
CROSS JOIN (
	--
	SELECT
		last_output_time,
		running_time
	FROM (
		--
		SELECT
			1 AS id,
			last_output_time,
			running_time
		FROM service.output_last_time
		WHERE table_name = 'service.test_output_change'
		UNION ALL
		SELECT
			2 AS id,
			TIMESTAMP('2024-01-01') AS last_output_time,
			CURRENT_TIMESTAMP() AS running_time
	)
	ORDER BY id
	LIMIT 1
)
WHERE
	IFNULL(batch_created_date_time, batch_updated_date_time) > last_output_time
    AND IFNULL(batch_created_date_time, batch_updated_date_time) <= running_time




--   SELECT
-- 	CONCAT('product-', sku.sku_id) AS name,
-- 	CONCAT('product-', sku.sku_id) AS id,
-- 	['NA'] as categories,
-- 	'PRIMARY' AS type,
-- 	main.product_name AS title,
-- 	main.description AS description,
-- 	ARRAY(
--     SELECT STRUCT(img_url AS uri)
--     FROM UNNEST(main.img) AS img_url
--   ) AS images,
-- 	[ STRUCT ( 'availableTime' AS key, STRUCT ( [
-- 			FORMAT_DATE('%Y-%m-%dT%H:%M:%SZ', control_center.max_date_time([
-- 					main.on_stock_time
-- 				]))] AS text, NULL AS numbers ) AS value ) ,
-- 		STRUCT ( 'priceRange' AS key, STRUCT ( [CONCAT('$', sku.sku_price)] AS text, NULL AS numbers ) AS value )
-- 		] AS attributes,
-- 	STRUCT ( 'TWD' AS currency_code, sku.sku_price AS price, sku.sku_price AS original_price ) AS priceInfo,
-- 	FORMAT_DATE('%Y-%m-%dT%H:%M:%SZ', main.created_date_time) AS availableTime,
-- 	IF( main.is_active 
-- 		, 'IN_STOCK', 'OUT_OF_STOCK') AS availability,
-- 	FORMAT_TIMESTAMP('%FT%TZ', main.off_stock_time) AS expireTime,
-- 	main.is_active AS is_active,
-- 	main.created_date_time AS created_date_time,
-- 	control_center.max_date_time([ main.created_date_time, main.updated_date_time ]) AS updated_date_time
-- FROM test.olivia_d_product main ,UNNEST(sku) AS sku

-- SELECT
-- 	product.name,
-- 	product.id,
--   product.categories,
-- 	product.type,
-- 	product.title,
-- 	product.description,
-- 	product.images,
-- 	product.attributes,
-- 	product.priceInfo,
-- 	product.availableTime,
-- 	product.availability,
-- 	product.expireTime
-- FROM service.test_output_all product
-- CROSS JOIN (
-- 	--
-- 	SELECT
-- 		last_output_time,
-- 		running_time
-- 	FROM (
-- 		--
-- 		SELECT
-- 			1 AS id,
-- 			last_output_time,
-- 			running_time
-- 		FROM service.output_last_time
-- 		WHERE table_name = 'service.test_output_change'
-- 		UNION ALL
-- 		SELECT
-- 			2 AS id,
-- 			TIMESTAMP('2024-01-01') AS last_output_time,
-- 			CURRENT_TIMESTAMP() AS running_time
-- 	)
-- 	ORDER BY id
-- 	LIMIT 1
-- )
-- WHERE
-- 	IFNULL(updated_date_time, created_date_time) > last_output_time