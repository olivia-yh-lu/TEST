from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from ey.gzdc.common import get_default_args, get_tags
from ey.gzdc.common import get_variable
from ey.gzdc.bigquery_operator import CreateExternalTableOperator
from airflow.utils.log.logging_mixin import LoggingMixin
from ey.gzdc.base_operator import LastDagRunCompletedSensor
from ey.gzdc.bigquery_operator import CallProcedureSensor
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule
logging = LoggingMixin().log

with DAG(
    dag_id="olivia_test_dag_raw2published_sku",
    schedule=None,
    catchup=False,
    tags=get_tags(owner='olivia', process='raw2published'),
) as dag:

    def print_conf(**kwargs):
        """
        Prints dag_run.conf to the logs.
        """
        conf = kwargs.get("dag_run").conf if kwargs.get("dag_run") else {}
        logging.warning(f"dag_run.conf: {conf}")
        print(f"dag_run.conf: {conf}")

    print_conf_task = PythonOperator(
        task_id="print_conf_task",
        python_callable=print_conf,
        provide_context=True,
    )
    # infos: list = get_variable('dpa_process_dag_infos_raw2published', deserialize_json=True)
    # dag_info = {}
    # for info in infos:
    #     if info.get('dag_id') == 'pda_process_raw2published_fami_product_main':
    #         dag_info = info
    #         break
    # if not dag_info:
    #     raise AirflowFailException(f'变量 dpa_process_dag_infos_raw2published 没有对应的 dag_id：{dag_id}')
    # source_format = dag_info.get('source_format', 'JSON')
    # schema_fields = dag_info.get('schema_fields', [])
    source_format = 'NEWLINE_DELIMITED_JSON'
    schema_fields = [
        {"name": "sku_id", "type": "STRING", "mode": "REQUIRED"},
        {"name": "product_id", "type": "STRING", "mode": "REQUIRED"},
        {
            "name": "spec_options",
            "type": "RECORD",
            "mode": "REPEATED",
            "fields": [
                {"name": "spec_id", "type": "STRING", "mode": "NULLABLE"},
                {"name": "option_id", "type": "STRING", "mode": "NULLABLE"}
            ]
        },
        {"name": "sale_price", "type": "FLOAT64", "mode": "NULLABLE"},
        {"name": "currency", "type": "STRING", "mode": "NULLABLE"},
        {"name": "is_listed", "type": "BOOL", "mode": "NULLABLE"},
        {"name": "list_start_at", "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "list_end_at", "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "updated_at", "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "deleted_at", "type": "TIMESTAMP", "mode": "NULLABLE"},
    ]
    options = {}
    # options = dag_info.get('options', {})
    # procedure_query_sqls = []
    procedure_query_sqls = [
        "CALL test_processing.olivia_process_raw_data_sku('<table_name>', '<batch_channel>', <batch_type>, '<file_name>');",
        "CALL test_processing.olivia_publish_processing_data_sku('<batch_channel>', <batch_type>, '<file_name>');",
    ]
    bucket = '{{ dag_run.conf["bucket"] }}'
    file_path = '{{ dag_run.conf["file_path"] }}'
    file_name = '{{ dag_run.conf["file_name"] }}'
    batch_channel = '{{ dag_run.conf["batch_channel"] }}'
    batch_type = '{{ dag_run.conf["batch_type"] }}'
    table_name = '{{ dag_run.conf["table_name"] }}'
    dataset_name = '{{ dag_run.conf["dataset_name"] }}'
    now = '{{ dag_run.conf["now"] }}'
    date = '{{ dag_run.conf["date"] }}'
    year = '{{ dag_run.conf["year"] }}'
    month = '{{ dag_run.conf["month"] }}'
    day = '{{ dag_run.conf["day"] }}'
    dag_setups = []
    start = LastDagRunCompletedSensor(task_id='start', dag_ids=[])
    end = EmptyOperator(task_id='end', trigger_rule=TriggerRule.NONE_FAILED)
    create_table = CreateExternalTableOperator(
        task_id='create_external_table',
        dataset_name=dataset_name,
        table_name=table_name,
        bucket=bucket,
        file_path=file_path,
        file_name=file_name,
        file_format=source_format,
        schema_fields=schema_fields,
        options=options
    )
    create_table.set_upstream(start)
    dag_setups.append(create_table)
    
    if procedure_query_sqls:
        procedure_sqls = []
        for procedure_sql in procedure_query_sqls:
            procedure_sql = procedure_sql.replace('<table_name>', f'{dataset_name}.{table_name}')
            procedure_sql = procedure_sql.replace('<batch_channel>', batch_channel)
            procedure_sql = procedure_sql.replace('<batch_type>', batch_type)
            procedure_sql = procedure_sql.replace('<file_name>', file_name)
            procedure_sqls.append(procedure_sql)

        call_procedure = CallProcedureSensor(
            task_id='call_procedure',
            procedure_sqls=procedure_sqls,
            task_ids=['call_procedure']
        )
        call_procedure.set_upstream(dag_setups[-1])
        dag_setups.append(call_procedure)
    end.set_upstream(dag_setups[-1])