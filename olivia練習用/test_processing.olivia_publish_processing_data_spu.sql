CREATE OR REPLACE PROCEDURE test_processing.olivia_publish_processing_data_spu(
    batch_channel STRING,
    batch_type INT64,
    file_name STRING
)
BEGIN
    DECLARE source_select_sql STRING;
    DECLARE source_where_in_sql STRING;

    -- 查詢更新的數據
    --篩選外送組促有且有上架的商品 用最新且是這個批次的數據
    SET source_select_sql = FORMAT("""
    SELECT
        product_key,
        product_id,
        title,
        category_id,
        is_active,
        list_start_at,
        list_end_at,
        attributes,
        spec_template,
        updated_at,
        deleted_at,
        version,
        batch_id,
        batch_channel,
        batch_type,
        CURRENT_TIMESTAMP() AS batch_created_date_time,
        CURRENT_TIMESTAMP() AS batch_updated_date_time, 
        TIMESTAMP('9999-12-31 15:59:59+0000') AS batch_expired_date_time
    FROM test_processing.spu
    WHERE batch_expired_date_time = TIMESTAMP('9999-12-31 15:59:59+0000')
    AND batch_channel = '%s'
    AND batch_type = %d
    AND batch_id = '%s'
    """, batch_channel, batch_type, file_name);

    IF batch_type = 1 THEN
        -- delta
        SET source_where_in_sql = FORMAT("""
                AND product_key IN ( SELECT product_key FROM ( %s ) )
            """, source_select_sql);
    ELSE
        -- full set
        SET source_where_in_sql = '';
    END IF;

    BEGIN
        TRANSACTION;

        -- 更新数据为过期数据 活動
        EXECUTE IMMEDIATE FORMAT("""
        UPDATE test_published.d_spu
            SET batch_expired_date_time = CURRENT_TIMESTAMP(),
            batch_updated_date_time = CURRENT_TIMESTAMP()
        WHERE
            batch_expired_date_time = TIMESTAMP('9999-12-31 15:59:59+0000')
            AND batch_channel = '%s'
            %s
        """, batch_channel, source_where_in_sql);

        -- insert 新的数据 活動
        EXECUTE IMMEDIATE FORMAT("""
        INSERT INTO test_published.d_spu (
            product_key,
            product_id,
            title,
            category_id,
            is_active,
            list_start_at,
            list_end_at,
            attributes,
            spec_template,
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
            source.product_key,
            source.product_id,
            source.title,
            source.category_id,
            source.is_active,
            source.list_start_at,
            source.list_end_at,
            source.attributes,
            source.spec_template,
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
            SELECT product_key, MAX(version) AS version FROM test_published.d_spu
            WHERE batch_channel = '%s' AND DATE(batch_expired_date_time) = CURRENT_DATE()
            GROUP BY product_key
        ) target ON target.product_key = source.product_key
        """, source_select_sql, batch_channel);

        COMMIT
        TRANSACTION;

        CALL control_center.update_data_last_time('test_published', 'd_spu', CURRENT_TIMESTAMP());

    EXCEPTION
        WHEN ERROR THEN
        -- Roll back the transaction inside the exception handler.
        ROLLBACK TRANSACTION;

        -- insert error log
        -- 记录错误信息
        CALL control_center.insert_procedure_running_log(
                'test_processing.olivia_publish_processing_data_spu',
                @@error.message,
                CONCAT('{"batch_channel":"', batch_channel, '"}')
             );

        -- 执行错误语句，目的是处理完错误后继续抛出异常
        SELECT error;

    END;