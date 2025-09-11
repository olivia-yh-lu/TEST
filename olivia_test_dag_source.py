from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.transfers.gcs_to_sftp import GCSToSFTPOperator
from airflow.utils.trigger_rule import TriggerRule
from airflow.utils.task_group import TaskGroup
from airflow.utils.helpers import chain

from ey.gzdc.common import get_default_args, get_variable, get_current_datetime, get_tags
from ey.gzdc.bigquery_operator import InsertDagLogOperator, QueryBigQueryToGCSOperator

dag_id = 'olivia_test_dag_source'
with DAG(
        dag_id=dag_id,
        catchup=False,
        schedule_interval='0 15 * * *',
        default_args=get_default_args(),
        params={
            "file_name": "DPA_MTMACMDT_MAIN_2025090714595904.csv",
            "flag_name": "Finished_2025090714595904.log",
        },
        tags=get_tags(owner='olivia', process='source')
) as dag:
    # file_name = 'DPA_MTMACMDT_MAIN_2025090714595904.csv'
    # flag_name = 'Finished_2025090714595904.log'
    sftp_conn_id = 'source_sftp_fami_ga'
    sftp_destination_path = '/FAMI_GA/Incoming/2025/09/08'
    # sftp_destination_path = 'Incoming/2025/9/8'
    # fm-dpa-service-output-dev
    gcs_bucket = 'fm-dpa-raw-dev'
    gcs_folder = 'FAMI_PRODUCT/DPA_MTMACMDT/2025/09'
    gcs_to_sftp1 = GCSToSFTPOperator(
                    task_id=f'transfer_csv_file',
                    sftp_conn_id=sftp_conn_id,
                    source_bucket=gcs_bucket,
                    source_object=f'{gcs_folder}/{{{{ params.file_name }}}}',
                    destination_path=sftp_destination_path,
                    keep_directory_structure=False,
                    move_object=False  # Keep the file in GCS after transfer
                )
    gcs_to_sftp2 = GCSToSFTPOperator(
                    task_id=f'transfer_log_file',
                    sftp_conn_id=sftp_conn_id,
                    source_bucket=gcs_bucket,
                    source_object=f'{gcs_folder}/{{{{ params.flag_name }}}}',
                    destination_path=sftp_destination_path,
                    keep_directory_structure=False,
                    move_object=False  # Keep the file in GCS after transfer
                )
    gcs_to_sftp1 >> gcs_to_sftp2
    # from airflow.providers.sftp.hooks.sftp import SFTPHook

    # def list_files_hook():
    #     hook = SFTPHook(ftp_conn_id='source_sftp_fami_ga')
    #     files = hook.list_directory('/FAMI_GA/Incoming/2025/09/08')
    #     print(files)
    # list_files = PythonOperator(
    #     task_id="list_files",
    #     python_callable=list_files_hook
    # )
    # gcs_to_sftp >> list_files