from airflow import DAG
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule
from airflow.operators.python import PythonOperator
from ey.gzdc.base_operator import LastDagRunCompletedSensor
from ey.gzdc.common import get_default_args, get_tags
from ey.gzdc.sftp_operator import SFTPScanSensor
from airflow.providers.google.cloud.transfers.sftp_to_gcs import SFTPToGCSOperator
from airflow.operators.python import PythonOperator
from airflow.providers.sftp.hooks.sftp import SFTPHook
import stat
from airflow.utils.log.logging_mixin import LoggingMixin

logging = LoggingMixin().log
dag_id = 'olivia_test_dag_remove_transforming'
with DAG(
        dag_id=dag_id,
        catchup=False,
        schedule_interval=None,
        default_args=get_default_args(priority_weight_dag_id=dag_id),
        tags=get_tags(owner='olivia', process='source2raw'),
        params={
            'scan_date': Param(
                default=None,
                type=['null', 'string'],
                title='Scan Date',
                description='Scan Date',
                format='date',
                examples=['2024-01-01']
            )
        }
) as dag:
    def list_sftp_files():
        hook = SFTPHook(ssh_conn_id='source_sftp_fami_ga')
        conn = hook.get_conn()

        remote_path = "/FAMI_GA/Incoming/2025/09/08"
        files = conn.listdir_attr(remote_path)

        # 過濾只列出檔案，不列資料夾
        file_names = [f.filename for f in files if not stat.S_ISDIR(f.st_mode)]
        # print("檔案列表：", file_names)
        logging.info("檔案列表：%s", file_names)
        conn.close()
    list_files_task = PythonOperator(
        task_id='list_fami_files',
        python_callable=list_sftp_files
    )
    sftp_to_gcs = SFTPToGCSOperator(
        task_id="sftp_to_gcs",
        sftp_conn_id="source_sftp_fami_ga",
        source_path=r"/FAMI_GA/Incoming/2025/09/08/olivia_2025090714595904.csv",
        destination_bucket="fm-dpa-raw-dev",
        destination_path="FAMI_PRODUCT/DPA_MTMACMDT/2025/09/",
        move_object=True,
    )
    list_files_task >> sftp_to_gcs