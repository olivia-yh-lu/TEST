import json
import os
import re
from datetime import datetime, timedelta
from typing import Set

from airflow.models import Variable
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.smtp.notifications.smtp import SmtpNotifier
from airflow.utils import timezone


class SendEmail(SmtpNotifier):

    def __init__(self, filters, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.filters = filters

    def notify(self, context):
        exception: Exception = context.get('exception')

        print(str(exception))
        is_in_filters = False
        # 沒有filters 則不過濾
        if len(self.filters) == 0:
            return super().notify(context)

        # 有filters 則過濾
        for filter in self.filters:
            if filter in str(exception):
                is_in_filters = True
                break
        if not is_in_filters:
            return None
        return super().notify(context)


def save_notification_to_mysql(context):
    dag_id = context['ti'].dag_id
    task_id = context['ti'].task_id
    log_url = str(context['ti'].log_url) or ""
    message = str(context['exception']) + ' url:' + log_url
    error_datetime = timezone.utcnow()
    source_name = ''

    # 尋找batch__channel
    match = re.search(r'\[\{.*\}\]', message, re.DOTALL)
    if match:
        json_str = match.group(0)
        try:
            # 2. 清理格式錯誤並解析 JSON
            json_data = json.loads(json_str)

            # 3. 提取 batch_channel
            for item in json_data:
                source_name = item.get("batch_channel")
                print("batch_channel:", item.get("batch_channel"))
        except json.JSONDecodeError as e:
            print("JSON 解析失敗:", e)
    else:
        print("找不到 JSON 格式的資料")

    sql = '''
    INSERT control_center.error_record (service_name, dag_id, task_name, source_name, error_message, error_datetime) values ('Composer', '{dag_id}', '{task_id}', '{source_name}', "{message}", '{error_datetime}')
    '''

    sql = sql.format(
        dag_id=dag_id, task_id=task_id, source_name=source_name, message=message, error_datetime=error_datetime
    )

    notification_data = SQLExecuteQueryOperator(
        task_id="save_notification_info_to_mysql",
        conn_id='control_center_mysql',
        database='control_center',
        sql=sql
    )
    try:
        notification_data.execute(context)
        # self.write_log(logging.INFO, f'MySql Delete Data 成功')
    except Exception as e:
        message = f'MySql Delete Data 失败：{sql}\n{e}'
        print(message)
        # self.write_log(logging.ERROR, message, graylog=True)
        # raise AirflowFailException(message)


def send_skype_notification(context):
    infos = {
        '警报来源': 'Airflow',
        '警报時間': timezone.utcnow().strftime('%Y-%m-%d %H:%M:%S'),
        '警报事件': "DAG 執行狀態 ：" + context['ti'].state,
        '項目    ID': context['dag'].default_args['project_id'],
        'DAG    ID': context['ti'].dag_id,
        '任務    ID': context['ti'].task_id,
    }
    try:
        infos['警报信息'] = str(context['exception'])
    except Exception as e:
        print(str(e))
    try:
        infos['地址'] = str(context['ti'].log_url)
    except Exception as e:
        print(str(e))

    send_fail_skype_notification = HttpOperator(
        task_id="send_fail_skype_notification",
        http_conn_id="gzdc_skype_alert",
        headers={'Content-Type': 'application/json'},
        method="POST",
        data=json.dumps(infos),
    )

    send_fail_skype_notification.execute(context)


def send_email_notification():
    email_info = get_variable('dpa_process_send_email', deserialize_json=True)
    if not email_info:
        return None
    from_email = email_info.get('from_email')
    emergent_list = email_info.get('to').get('emergent', [])
    normal_list = email_info.get('to').get('normal', [])
    emergent_filters = email_info.get('emergent_filters')
    normal_filters = email_info.get('normal_filters')
    subject = email_info.get('subject')
    html_content = email_info.get('html_content')
    cc = email_info.get('cc')
    bcc = email_info.get('bcc')
    smtp_conn_id = email_info.get('smtp_conn_id')

    emergent_email = SendEmail(
        filters=emergent_filters,
        from_email=from_email,
        to=emergent_list,
        subject=subject,
        html_content=html_content,
        cc=cc,
        bcc=bcc,
        smtp_conn_id=smtp_conn_id
    )

    normal_email = SendEmail(
        filters=normal_filters,
        from_email=from_email,
        to=normal_list,
        subject=subject,
        html_content=html_content,
        cc=cc,
        bcc=bcc,
        smtp_conn_id=smtp_conn_id
    )

    return [emergent_email, normal_email]


def get_variable(var_name: str, key_name: str = None, deserialize_json: bool = False, default=None):
    if var_name in ['dpa_dag', 'dpa_graylog_info', 'dpa_process_send_email', 'dpa_project_info', 'dpa_pubsub_info', 'dpa_cleanup_airflow_database_days', 'dpa_version', 'dpa_process_dag_priority_weight', 'test_dpa_process_send_email']:
        if key_name is None:
            value = Variable.get(var_name, default_var=default, deserialize_json=deserialize_json)
        else:
            value = Variable.get(var_name, default_var={}, deserialize_json=True).get(key_name, default)
    else:
        if key_name is None:
            value = __read_variable(var_name, default_var=default, deserialize_json=deserialize_json)
        else:
            value = __read_variable(var_name, default_var={}, deserialize_json=True).get(key_name, default)
    print(f"get_variable: {value}")
    return value



def __read_variable(var_name: str, default_var: None, deserialize_json: bool ):

    AIRFLOW_GCS_HOME = '/home/airflow/gcs/'
    JSON_FILE_PATH = os.path.join(AIRFLOW_GCS_HOME, "plugins",  "ey", "variable", f"{var_name}.json")

    if not os.path.exists(JSON_FILE_PATH):
        raise FileNotFoundError(f"File not found: {JSON_FILE_PATH}")

    with open(JSON_FILE_PATH, "r", encoding="utf-8") as f:
        data = json.load(f)
    if data:
        if not deserialize_json:
            return f
        else:
            return data
    else:
        return default_var






def get_secret(secret_key: str) -> str:
    secret = Variable.get_variable_from_secrets(secret_key)
    return secret


def get_default_args(
        email_on_failure=True,
        on_failure_callback=send_skype_notification,
        on_success_callback=None,
        retries=2,
        retry_delay=timedelta(seconds=15),
        retry_exponential_backoff=True,
        priority_weight_dag_id=None
) -> dict:
    """
    默认参数
    :param email_on_failure:
    :param on_failure_callback:
    :param on_success_callback:
    :param retries:
    :param retry_delay:
    :param retry_exponential_backoff:
    :param priority_weight_dag_id:
    :return:
    """
    callbacks = []
    if on_failure_callback:
        callbacks.append(on_failure_callback)
        callbacks.append(save_notification_to_mysql)
    # if email_on_failure:
    #     email_notifications = send_email_notification()
    #     if email_notifications:
    #         callbacks.extend(item for item in email_notifications if item is not None)
    if len(callbacks) == 0:
        callbacks = None

    project_info = get_variable('dpa_project_info', deserialize_json=True)
    project_id = project_info.get('project_id')
    location = project_info.get('project_location')
    infos = {
        'start_date': timezone.datetime(2024, 5, 1),
        'on_failure_callback': callbacks,
        'on_success_callback': on_success_callback,
        'retries': retries,
        'retry_delay': retry_delay,
        'retry_exponential_backoff': retry_exponential_backoff,
        'project_id': project_id,
        'location': location
    }
    if priority_weight_dag_id:
        priority_weight = get_priority_weight(priority_weight_dag_id)
        if priority_weight > 1:
            infos['priority_weight'] = priority_weight

    return infos


def get_current_datetime(**kwargs) -> dict:
    """
    dag task
    获取当前时区当前时间
    Returns:

    """
    local_now = get_local_now()
    infos = {
        'now': local_now.strftime('%Y-%m-%dT%H:%M:%S%z'),
        'date': local_now.strftime('%Y-%m-%d'),
        'year': f'{local_now.year}',
        'month': f'{local_now.month:02d}',
        'day': f'{local_now.day:02d}'
    }
    return infos


def get_local_now() -> datetime:
    try:
        from airflow.settings import TIMEZONE as tz

        print('timezone', tz)
        local_now = datetime.now(tz)
    except:
        from pytz import timezone as tz
        local_now = datetime.now(tz('Asia/Taipei'))
    print('local_now', local_now)
    return local_now


def check_params_values(**kwargs) -> dict:
    """
    dag task
    检查参数值是否为空并返回，为空这抛异常
    PythonOperator(
        task_id='check_required_conf_parameters',
        python_callable=check_params_values,
        op_kwargs={'keys': ['bucket', 'file_path', 'file_name', 'batch_channel', 'batch_type']}
    )
    Returns:

    """
    print('kwargs', kwargs)
    keys = kwargs['keys']
    params = kwargs['params']
    conf_params = {}
    print('keys', keys)
    print('params', params)
    if keys:
        for key in keys:
            value = params.get(key)
            if value is None or value == '':
                raise ValueError('参数的值不能为空！')
            conf_params[key] = str(value)
    else:
        conf_params.update(params)
    return conf_params


def get_scan_dates(scan_date, date_format) -> list[dict]:
    scan_dates = []
    if not scan_date or scan_date == '' or scan_date == 'None':
        scan_date = get_current_datetime().get('date')
        today = datetime.strptime(scan_date, date_format)
        yesterday = today - timedelta(days=1)
        year = f'{yesterday.year}'
        month = f'{yesterday.month:02d}'
        day = f'{yesterday.day:02d}'
        scan_dates.append({'year': year, 'month': month, 'day': day})
        year = f'{today.year}'
        month = f'{today.month:02d}'
        day = f'{today.day:02d}'
        scan_dates.append({'year': year, 'month': month, 'day': day})
    else:
        scan_date = datetime.strptime(scan_date, date_format)
        year = f'{scan_date.year}'
        month = f'{scan_date.month:02d}'
        day = f'{scan_date.day:02d}'
        scan_dates.append({'year': year, 'month': month, 'day': day})

    return scan_dates


def get_priority_weight(dag_id: str) -> int:
    weight = get_variable('dpa_process_dag_priority_weight', key_name=dag_id)
    return weight or 1


def get_tags(
        owner: str = 'Zhenhui Jin',
        purpose: str = None,
        process: str = None,
        raw: str = None,
        processing: str = None,
        published: str = None,
        service: str = None,
        mysql: str = None
) -> list:
    tags = [
        f'Owner : {owner}',
        'Project : DPA',
        f'Version : {get_variable("dpa_version", default="1.0.0")}'
    ]
    if purpose:
        tags.append(f'Purpose : {purpose}')
    if process:
        tags.append(f'Process : {process}')
    if raw:
        tags.append(f'Raw : {raw}')
    if processing:
        tags.append(f'Processing : {processing}')
    if published:
        tags.append(f'Published : {published}')
    if service:
        tags.append(f'Service : {service}')
    if mysql:
        tags.append(f'MySQL : {mysql}')

    return tags


def get_last_time_scan_message(**kwargs):
    print('kwargs', kwargs)
    # 获取时间间隔（单位：分钟）
    batch_type = kwargs.get('batch_type', 1)
    process_type = kwargs.get('process_type', 'raw2published')
    last_time_interval = kwargs.get('last_time_interval', 0)
    try:
        scan_time = kwargs.get('params', {}).get('scan_time')
    except Exception as e:
        scan_time = None
    print('scan_time', scan_time)
    if not scan_time or scan_time == '' or scan_time == 'None':
        now = get_current_datetime().get('now')
        scan_time = datetime.strptime(now, '%Y-%m-%dT%H:%M:%S%z')
        scan_time = scan_time.astimezone(timezone.utc)
    else:
        scan_time = datetime.strptime(scan_time, '%Y-%m-%dT%H:%M:%S%z')
        scan_time = scan_time.astimezone(timezone.utc)
    scan_time = scan_time - timedelta(seconds=scan_time.second, microseconds=scan_time.microsecond)
    # 如果有时间间隔，则计算回溯到最近的时间点
    if last_time_interval > 0:
        # 计算当前时间的总分钟数
        total_minutes = scan_time.hour * 60 + scan_time.minute
        # 计算最近的时间间隔点
        interval = total_minutes // last_time_interval * last_time_interval
        # 回溯到最近的时间点
        delta = timedelta(minutes=total_minutes - interval)
        last_time = scan_time - delta
        start_time = last_time - timedelta(minutes=last_time_interval)
        end_time = last_time
    else:
        last_time = scan_time
        start_time = last_time
        end_time = last_time

    print('scan_time', scan_time)
    print('last_time', last_time)
    print('start_time', start_time)
    print('end_time', end_time)
    year = f'{start_time.year}'
    month = f'{start_time.month:02d}'
    day = f'{start_time.day:02d}'
    hour = f'{start_time.hour:02d}'

    batch_channel = kwargs.get('batch_channel')
    bucket = kwargs.get('bucket')

    return {
        'process_type': process_type,
        'bucket': bucket,
        'file_path': f'{batch_channel}/',
        'file_name': f'{year}/{month}/{day}/{hour}/*.jsonl',
        'batch_channel': batch_channel,
        'batch_type': batch_type,
        'table_name': f'{batch_channel}_{year}{month}{day}{hour}',
        'year': year,
        'month': month,
        'day': day,
        'hour': hour,
        'start_time': start_time.strftime('%Y-%m-%dT%H:%M:%S%z'),
        'end_time': end_time.strftime('%Y-%m-%dT%H:%M:%S%z'),
    }


def get_data_save_directory(batch_channel, file_name, file_path: str = ''):
    directory = ''
    if batch_channel == 'FAMI_PRODUCT':
        directory = file_name.strip().upper()[:-21]
    elif batch_channel == 'MOCK':
        directory = file_name.strip().upper().split('_')[0]
    elif batch_channel == 'DAYBOOK':
        if file_name.startswith('COMPANY_UNIFORM_NUMBER'):
            directory = 'COMPANY_UNIFORM_NUMBER'
        elif file_name.startswith('COMPANY'):
            directory = 'COMPANY'
        elif file_name.startswith('INVOICE_DETAIL_EXTERNAL'):
            directory = 'INVOICE_DETAIL_EXTERNAL'
        elif file_name.startswith('INVOICE_DETAIL_OFFLINE'):
            directory = 'INVOICE_DETAIL_OFFLINE'
        elif file_name.startswith('INVOICE_DETAIL_ONLINE'):
            directory = 'INVOICE_DETAIL_ONLINE'
        elif file_name.startswith('INVOICE_EXTERNAL'):
            directory = 'INVOICE_EXTERNAL'
        elif file_name.startswith('INVOICE_OFFLINE'):
            directory = 'INVOICE_OFFLINE'
        elif file_name.startswith('INVOICE_ONLINE'):
            directory = 'INVOICE_ONLINE'
        elif file_name.startswith('UNIFORM_NUMBER'):
            directory = 'UNIFORM_NUMBER'
        elif file_name.startswith('MOBILE_CARRIER'):
            directory = 'MOBILE_CARRIER'
        elif file_name.startswith('PAYBILL'):
            directory = 'PAY_BILL'
        elif file_name.startswith('DAILY_UPDATE'):
            directory = 'DAILY_UPDATE'
    elif batch_channel == 'FABLE':
        directory = file_name.strip().upper()[:-17]
    elif batch_channel == 'ACCUDATA':
        if file_name.startswith('SOCIAL_MEDIA'):
            directory = 'SOCIAL_MEDIA'
        elif file_name.startswith('OFFICIAL_WEBSITE'):
            directory = 'OFFICIAL_WEBSITE'
    elif batch_channel == 'FAMINOW':
        if file_name.startswith('PRODUCT') or str(file_path).startswith('FAMINOW/PRODUCT'):
            directory = 'PRODUCT'
        elif file_name.startswith('STORE') or str(file_path).startswith('FAMINOW/STORE'):
            directory = 'STORE'
        elif file_name.startswith('PROMOTION') or str(file_path).startswith('FAMINOW/PROMOTION'):
            directory = 'PROMOTION'
    return directory


def get_failed_upstreams(**kwargs):
    # 拿到当前的 dag_run 和 本 task 的 TaskInstance
    from airflow.operators.python import get_current_context
    context = get_current_context()
    dag_run = context['dag_run']
    ti = context['ti']

    # 取得所有直接或间接上游的 task_id
    upstream_ids = ti.task.get_flat_relative_ids(upstream=True)

    # 从当前 run 拿所有失败的实例
    failed_tis = dag_run.get_task_instances(state='failed')

    # 交集出既是上游又失败的那些 task_id
    failed_upstreams: Set[str] = upstream_ids.intersection({t.task_id for t in failed_tis})

    return failed_upstreams
