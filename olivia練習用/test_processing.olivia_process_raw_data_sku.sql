CREATE OR REPLACE PROCEDURE test_processing.olivia_process_raw_data_sku(
    table_name STRING,
    batch_channel STRING,
    batch_type INT64,
    file_name STRING
)
BEGIN
    DECLARE source_select_sql STRING;
    DECLARE source_where_in_sql STRING;

    SET source_select_sql = FORMAT("""
    SELECT
        CAST(SHA256(CONCAT('%s', '_', sku_id)) AS STRING FORMAT 'BASE64M') AS sku_key,
        sku_id AS sku_id,
        product_id AS product_id,
        spec_options AS spec_options,
        sale_price AS sale_price,
        currency AS currency,
        is_listed AS is_listed,
        list_start_at AS list_start_at,
        list_end_at AS list_end_at,
        updated_at AS updated_at,
        deleted_at AS deleted_at,
        '%s' AS batch_id,
        '%s' AS batch_channel,
        %d AS batch_type,
        CURRENT_TIMESTAMP() AS batch_created_date_time,
        CURRENT_TIMESTAMP() AS batch_updated_date_time,
        TIMESTAMP('9999-12-31 15:59:59+0000') AS batch_expired_date_time,
        1 AS version
    FROM %s
    """, batch_channel, file_name, batch_channel, batch_type, table_name);


    IF batch_type = 1 THEN
        -- delta
        SET source_where_in_sql = FORMAT("""
                AND sku_key IN ( SELECT sku_key FROM ( %s ) )
            """, source_select_sql);
    ELSE
        -- full set
        SET source_where_in_sql = '';
    END IF;

    BEGIN
        TRANSACTION;

        -- 更新数据为过期数据
        EXECUTE IMMEDIATE FORMAT("""
        UPDATE test_processing.sku
            SET batch_expired_date_time = CURRENT_TIMESTAMP(),
            batch_updated_date_time = CURRENT_TIMESTAMP()
        WHERE
            batch_expired_date_time = TIMESTAMP('9999-12-31 15:59:59+0000')
            AND batch_channel = '%s'
            %s
        """, batch_channel, source_where_in_sql);

        -- insert 新的数据
        EXECUTE IMMEDIATE FORMAT("""
        INSERT INTO test_processing.sku (
            sku_key,
            sku_id,
            product_id,
            spec_options,
            sale_price,
            currency,
            is_listed,
            list_start_at,
            list_end_at,
            updated_at,
            deleted_at,
            version,
            batch_id,
            batch_channel,
            batch_type,
            batch_created_date_time,
            batch_updated_date_time,
            batch_expired_date_time
        )
        SELECT
            source.sku_key,
            source.sku_id,
            source.product_id,
            source.spec_options,
            source.sale_price,
            source.currency,
            source.is_listed,
            source.list_start_at,
            source.list_end_at,
            source.updated_at,
            source.deleted_at,
            CASE WHEN target.version IS NULL THEN source.version ELSE target.version + 1 END AS version,
            source.batch_id,
            source.batch_channel,
            source.batch_type,
            source.batch_created_date_time,
            source.batch_updated_date_time,
            source.batch_expired_date_time
        FROM (
            %s
        ) source
        LEFT JOIN (
            SELECT sku_key, MAX(version) AS version FROM test_processing.sku
            WHERE batch_channel = '%s' AND DATE(batch_expired_date_time) = CURRENT_DATE()
            GROUP BY sku_key
        ) target ON target.sku_key = source.sku_key
        """, source_select_sql, batch_channel);

        COMMIT
        TRANSACTION;

        CALL control_center.update_data_last_time('test_processing', 'sku', CURRENT_TIMESTAMP());

    EXCEPTION
        WHEN ERROR THEN
        -- Roll back the transaction inside the exception handler.
        ROLLBACK TRANSACTION;

        -- insert error log
        -- 记录错误信息
        CALL control_center.insert_procedure_running_log(
                'test_processing.olivia_process_raw_data_sku',
                @@error.message,
                CONCAT(
                        '{"table_name":"',
                        table_name,
                        '", "batch_channel":"',
                        batch_channel,
                        '", "batch_type":"',
                        batch_type,
                        '", "file_name":"',
                        file_name,
                        '"}'
                )
             );

        -- 执行错误语句，目的是处理完错误后继续抛出异常
        SELECT error;

    END;