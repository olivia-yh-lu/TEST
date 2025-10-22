from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule

from ey.gzdc.bigquery_operator import InsertDagLogOperator
from ey.gzdc.common import get_default_args, get_tags, get_variable
from ey.gzdc.pubsub_operator import MessagePublishOperator

dag_id = 'olivia_test_dag_source2raw_spec'
with DAG(
        dag_id=dag_id,
        catchup=False,
        schedule_interval='0 14 * * *',
        default_args=get_default_args(priority_weight_dag_id=dag_id),
        tags=get_tags(owner='olivia', process='source2raw')
) as dag:
    batch_channel = 'MOCK'

    pubsub_topic = get_variable('dpa_pubsub_info', 'topic')

    start = EmptyOperator(task_id='start')
    end = EmptyOperator(task_id='end', trigger_rule=TriggerRule.NONE_FAILED)

    message = {
        'batch_channel': batch_channel,
        'batch_type': 0,
        'file_name': 'spec_202510201137_4cf00f79f61c421c897902bf898f8964.jsonl',
        'bucket':'fm-dpa-raw-dev',
        'file_path':'Test',
    }

    publish_messages = MessagePublishOperator(
        task_id='publish_messages',
        process_type='raw2published',
        topic=pubsub_topic,
        message=message
    )