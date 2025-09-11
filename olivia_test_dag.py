from airflow import DAG
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule
from airflow.operators.python import PythonOperator
from ey.gzdc.base_operator import LastDagRunCompletedSensor
from ey.gzdc.common import get_default_args, get_tags
from ey.gzdc.common import get_variable
from ey.gzdc.sftp_operator import SFTPScanSensor
from airflow.providers.google.cloud.transfers.sftp_to_gcs import SFTPToGCSOperator
from ey.gzdc.pubsub_operator import MessagePublishOperator
from airflow.operators.python import PythonOperator
from airflow.providers.sftp.hooks.sftp import SFTPHook
from airflow.utils.log.logging_mixin import LoggingMixin
from airflow.providers.google.cloud.operators.gcs import GCSDeleteObjectsOperator
from ey.gzdc.sftp_operator import CustomSFTPToGCSOperator
logging = LoggingMixin().log
dag_id = 'olivia_test_dag_source2raw'
with DAG(
        dag_id=dag_id,
        catchup=False,
        schedule_interval=None,
        default_args=get_default_args(priority_weight_dag_id=dag_id),
        tags=get_tags(owner='olivia', process='source2raw'),
        params={
            'scan_date': Param(
                default='2025-09-07',
                type=['null', 'string'],
                title='Scan Date',
                description='Scan Date',
                format='date',
                examples=['2025-09-07']
            )
        }
) as dag:
    # def rename_sftp_file():
    #     logging.info("連線 SFTP 中")
    #     hook = SFTPHook(ssh_conn_id='source_sftp_fami_ga')
    #     conn = hook.get_conn()

    #     source_path = '/FAMI_GA/Incoming/2025/09/08/DPA_MTMACMDT_MAIN_2025090714595904.csv'
    #     target_path = '/FAMI_GA/Incoming/2025/09/08/olivia_2025090714595904.csv'
    #     folder_path = '/FAMI_GA/Incoming/2025/09/08/'

    #     logging.info("檢查目錄內容：")
    #     try:
    #         files = conn.listdir(folder_path)
    #         logging.info(f"現有檔案: {files}")
            
    #     except Exception as e:
    #         logging.info(f"無法列出目錄: {e}")
    #         raise

    #     if source_path.split("/")[-1] not in files:
    #         raise FileNotFoundError(f"找不到來源檔案 {source_path}")

    #     if target_path.split("/")[-1] in files:
    #         logging.info(f"目標檔案已存在: {target_path}，跳過改名")
    #         return

    #     logging.info(f"準備改名: {source_path} -> {target_path}")
    #     try:
    #         conn.rename(source_path, target_path)
    #         logging.info("改名成功")
    #     except Exception as e:
    #         logging.info(f"改名失敗: {e}")
    #         raise

    # rename_task = PythonOperator(
    #     task_id='rename_sftp_file',
    #     python_callable=rename_sftp_file
    # )
    batch_channel = 'mock'
    sftp_conn_id = 'source_sftp_fami_ga'
    scan_roots = [""] 
    finished_file_pattern = "Finished_(\\d+).log"
    file_format = 'csv'
    external_dag_ids = []

    start = LastDagRunCompletedSensor(task_id='start', dag_ids=external_dag_ids)
    end = EmptyOperator(task_id='end', trigger_rule=TriggerRule.NONE_FAILED)

    scan_files = SFTPScanSensor(
        task_id='scan_files',
        sftp_conn_id=sftp_conn_id,
        scan_roots=scan_roots,
        batch_channel=batch_channel,
        pending_file_pattern=finished_file_pattern,
        file_format=file_format,
        is_transforming=True
    )
    sftp_to_gcs = CustomSFTPToGCSOperator(
        task_id='sftp_to_gcs',
        ssh_conn_id=sftp_conn_id,
        target_bucket='fm-dpa-raw-dev',
        file_infos=scan_files.output
    )
    def my_task_function(**context):
        file_info = context['ti'].xcom_pull(task_ids='sftp_to_gcs')
        for file in file_info:
            for name, value in vars(file).items():
                logging.info(f"**{name}: {value}")

    my_python_task = PythonOperator(
        task_id="print_file_info",
        python_callable=my_task_function,
        provide_context=True
    )
    pubsub_topic = get_variable('dpa_pubsub_info', 'topic')
    publish_messages = MessagePublishOperator(
        task_id='publish_messages',
        process_type='raw2published',
        topic=pubsub_topic,
        message=sftp_to_gcs.output
    )
    delete_gcs_file1 = GCSDeleteObjectsOperator(
        task_id="delete_gcs_file1",
        bucket_name="fm-dpa-composer-dev2",
        objects=["logs/mock/2025/09/Transforming_2025090714595904.log"],
        gcp_conn_id="google_cloud_storage_default",  # 依你的 Composer 設定調整
    )
    delete_gcs_file2 = GCSDeleteObjectsOperator(
        task_id="delete_gcs_file2",
        bucket_name="fm-dpa-composer-dev2",
        objects=["logs/mock/2025/09/Transforming_2025090799999999.log"],
        gcp_conn_id="google_cloud_storage_default",  # 依你的 Composer 設定調整
    )

    start >> scan_files >>  sftp_to_gcs >> my_python_task >> publish_messages >> [delete_gcs_file1.as_teardown(setups=start),delete_gcs_file2.as_teardown(setups=start)] >> end
