import ast
import hashlib
import json
import logging
import os
from hashlib import md5

from airflow.config_templates.airflow_local_settings import BASE_LOG_FOLDER
from airflow.exceptions import AirflowFailException
from airflow.exceptions import AirflowSkipException
from airflow.models import DagRun, TaskInstance
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sensors.base import BaseSensorOperator, PokeReturnValue
from airflow.utils.log.logging_mixin import LoggingMixin
from airflow.utils.session import provide_session
from airflow.utils.state import DagRunState
from airflow.utils.state import TaskInstanceState
from graypy import GELFUDPHandler

from ey.gzdc.common import get_current_datetime
from ey.gzdc.common import get_data_save_directory
from ey.gzdc.common import get_variable
from datetime import datetime


class FileInfo:
    def __init__(
            self,
            source_file: str = None,
            source_log: str = None,
            source_flag: str = None,
            local_log: str = None,
            batch_channel: str = None,
            batch_type: int = 0,
            year: str = None,
            month: str = None,
            day: str = None
    ):
        """
        文件信息
        Args:
            source_file:
            source_log:
            source_flag:
            local_log:
            batch_channel:
            batch_type:
            year:
            month:
            day:
        """
        self.source_file: str = source_file
        self.target_bucket: str = None
        self.target_file: str = None
        self.target_log: str = None
        self.unzip_files: list = None
        self.source_log: str = source_log
        self.source_flag: str = source_flag
        self.local_log: str = local_log
        self.batch_channel: str = batch_channel
        self.year: str = year
        self.month: str = month
        self.day: str = day
        self.batch_type: int = batch_type

    def __str__(self):
        return json.dumps(self.__dict__, sort_keys=True, ensure_ascii=False)


class WriteLog(LoggingMixin):
    init_logger = False

    @staticmethod
    def init_graylog_logger():
        logger_names = [
            'airflow.task',
            'airflow.processor',
            'taskinstance.py',
            'dag.py',
            'dag_run.py',
            'base.py',
            'sql.py',
            'ssh.py'
        ]
        for logger_name in logger_names:
            logger = WriteLog.set_graylog_logger(logging.getLogger(logger_name))

    @staticmethod
    def set_graylog_logger(logger: logging.Logger) -> logging.Logger:
        is_graylog = False
        if logger is None:
            logger = logging.getLogger()
        for handler in logger.handlers:
            if isinstance(handler, GELFUDPHandler):
                is_graylog = True
        if not is_graylog:
            host = get_variable('dpa_graylog_info', 'host')
            port = get_variable('dpa_graylog_info', 'port')
            handler = GELFUDPHandler(host, int(port))
            handler.setLevel(logging.WARNING)
            logger.addHandler(handler)
        return logger

    @property
    def log(self) -> logging.Logger:
        # if not WriteLog.init_logger:
        #     WriteLog.init_logger = True
        #     WriteLog.init_graylog_logger()
        logger = self.set_graylog_logger(super().log)
        return logger

    def write_log(self, message_type: int, message, project_id=None, extra=None, graylog: bool = False):
        if isinstance(message, list):
            try:
                message = json.dumps(message, ensure_ascii=False)
            except:
                pass

        message = f'[{logging.getLevelName(message_type)}][{self.__class__.__name__}] {message}'

        extra = {
            'project': project_id,
            'source_type': 'dag',
            'extra_info': extra
        }
        self.log.log(message_type, message, extra=extra)


class CustomBaseOperator(WriteLog, PythonOperator):
    def __init__(self, python_callable, op_kwargs=None, **kwargs):
        op_kwargs = op_kwargs or {}
        super().__init__(python_callable=python_callable, op_kwargs=op_kwargs, provide_context=True, **kwargs)

    def write_log(self, message_type: int, message, project_id=None, extra=None, graylog: bool = False):
        super().write_log(
            message_type=message_type,
            message=message,
            project_id=project_id or self.dag.default_args.get('project_id'),
            extra=extra or self.op_kwargs,
            graylog=graylog
        )


class CustomTriggerDagRunOperator(CustomBaseOperator):

    def __init__(self, confs, process_type=None, trigger_dag_id=None, **kwargs):
        """
        自定义触发DAG
        Args:
            confs:
            process_type:
            trigger_dag_id:
        """

        op_kwargs = {'confs': confs, 'process_type': process_type, 'trigger_dag_id': trigger_dag_id}
        super().__init__(python_callable=self.trigger, op_kwargs=op_kwargs, **kwargs)

    def trigger(self, confs, process_type, trigger_dag_id, **kwargs):
        self.write_log(logging.INFO, [process_type, trigger_dag_id, confs])

        if not isinstance(confs, list):
            confs = [ast.literal_eval(confs)]

        task_id = f'trigger_dag_{trigger_dag_id}'
        trigger_id = trigger_dag_id
        # 记录失败的id
        failed_ids = []
        for idx, conf in enumerate(confs):
            if not isinstance(conf, dict):
                conf = ast.literal_eval(conf)
            if not trigger_id:
                trigger_dag_id = self.get_dag_mapping_id(conf, process_type)
                task_id = f'trigger_dag_{trigger_dag_id}'
            conf = self.set_conf(conf, process_type)
            self.write_log(logging.INFO, [idx, trigger_dag_id, conf])

            log_name = self.trigger_log(trigger_dag_id, conf.copy())

            trigger_dag = TriggerDagRunOperator(
                task_id=task_id,
                trigger_dag_id=trigger_dag_id,
                conf=conf
            )
            try:
                trigger_dag.execute(kwargs)
                self.write_log(logging.INFO, f'Trigger DAG 成功：{trigger_dag_id}')
                with open(log_name, 'w', encoding='utf-8') as f:
                    f.write(json.dumps(conf, ensure_ascii=False))
            except Exception as e:
                failed_ids.append((trigger_dag_id, str(e)))
                message = f'Trigger DAG 失败：{trigger_dag_id}\n{e}'
                self.write_log(logging.ERROR, message, graylog=True)

        if failed_ids:
            message = f'Trigger DAG 失败：\n'
            for (dag_id, error) in failed_ids:
                message += f'{dag_id}: {error}\n'
            raise AirflowFailException(message)
        return True

    def trigger_log(self, dag_id: str, conf: dict) -> (str, dict):
        text = json.dumps(conf, sort_keys=True, ensure_ascii=False)
        file_name = hashlib.md5(text.encode('utf-8')).hexdigest()
        log_path = os.path.join(
            BASE_LOG_FOLDER,
            'TRIGGER_DAG_LOG',
            conf['year'],
            conf['month'],
            conf['day'],
            dag_id
        )
        os.makedirs(log_path, exist_ok=True)

        log_name = os.path.join(log_path, f'{file_name}.log')
        self.write_log(logging.INFO, log_path)
        self.write_log(logging.INFO, log_name)
        if os.path.exists(log_name):
            self.write_log(logging.INFO, f'文件已存在，说明已触发过')
            message = f'Trigger DAG 失败：{dag_id} 重复触发参数 {conf}'
            self.write_log(logging.ERROR, message, graylog=True)
            raise AirflowFailException(message)

        log_names = os.listdir(log_path)
        log_names = list(filter(lambda x: x.endswith('.log'), log_names))
        self.write_log(logging.INFO, [len(log_names), log_names])
        dag_max_trigger_count = get_variable('dpa_process_dag_max_trigger_count', deserialize_json=True)
        max_trigger_count = dag_max_trigger_count.get(dag_id, -1)

        if -1 < max_trigger_count < len(log_names):
            message = f'Trigger DAG 失败：{dag_id} 超出最大触发次数 {max_trigger_count}'
            self.write_log(logging.ERROR, message, graylog=True)
            raise AirflowFailException(message)

        return log_name

    def save_trigger_log(self, log_name: str, run_log: dict):
        self.write_log(logging.INFO, ['開始保存觸發日誌', run_log])
        with open(log_name, 'w', encoding='utf-8') as f:
            f.write(json.dumps(run_log, ensure_ascii=False))
        self.write_log(logging.INFO, ['完成保存觸發日誌', run_log])

    def set_conf(self, conf: dict, process_type):
        info = conf.copy()
        if process_type:
            info['process_type'] = process_type

        now = info.get('now')
        dataset_name = info.get('dataset_name')
        table_name = info.get('table_name')
        process_type = info.get('process_type')
        file_name = info.get('file_name')

        if all([table_name, now]):
            return conf
        if not table_name:
            if process_type == 'raw2published':
                dataset_name = 'raw'
            if file_name and file_name.find('.') > 0:
                table_name = file_name.split('.')[0]
            info['dataset_name'] = dataset_name
            info['table_name'] = table_name

        if not dataset_name:
            if process_type == 'raw2published':
                dataset_name = 'raw'
                info['dataset_name'] = dataset_name

        if not now:
            date_infos = get_current_datetime()
            info |= date_infos
        self.write_log(logging.INFO, ['new conf', info])
        return info

    def get_dag_mapping_id(self, conf: dict, process_type: str) -> str:
        """
        根据process_type、batch_channel和file_name获取相应的dag_id
        Returns:

        """
        if not process_type:
            process_type = conf.get('process_type')

        batch_channel = conf.get('batch_channel')
        file_name = conf.get('file_name')
        file_path = conf.get('file_path')
        dag_mapping = get_variable('dpa_process_dag_mapping', deserialize_json=True)
        dag_mapping = dag_mapping.get(process_type, {})

        batch_channel = batch_channel.strip().upper()
        if batch_channel in ['FAMI_PRODUCT', 'DAYBOOK', 'FABLE', 'ACCUDATA', 'FAMINOW', 'MOCK']:
            dag_ids = dag_mapping.get(batch_channel, {})
            self.write_log(logging.INFO, dag_ids)
            dag_key = get_data_save_directory(batch_channel, file_name, file_path)
            trigger_dag_id = dag_ids.get(dag_key)
        else:
            trigger_dag_id = dag_mapping.get(batch_channel)

        if not trigger_dag_id:
            message = f'没有对应的DAG，process_type={process_type}, batch_channel={batch_channel}, file_name={file_name}'
            self.write_log(logging.WARNING, message)
            raise AirflowSkipException(message)
        return trigger_dag_id


class LocalRemoveOperator(CustomBaseOperator):
    def __init__(self, file_infos: list[FileInfo], is_success: bool, **kwargs):
        """
        SFTP文件复制
        Args:
            file_infos:
            is_success:
        """
        if not file_infos:
            raise AirflowFailException('參數{file_infos}不能為空')
        if not is_success:
            raise AirflowFailException('參數{is_success}不能為空')

        op_kwargs = {'file_infos': file_infos, 'is_success': is_success}

        super().__init__(python_callable=self.remove, op_kwargs=op_kwargs, **kwargs)

    def remove(self, file_infos: list[FileInfo], is_success: bool):
        if is_success:
            self.write_log(logging.INFO, f'不删除本地Log文件')
            return True
        for file_info in file_infos:
            try:
                os.remove(file_info.local_log)
                self.write_log(logging.INFO, f'删除本地Log文件：{file_info.local_log}')
            except Exception as e:
                pass
        return True


class LastDagRunCompletedSensor(WriteLog, BaseSensorOperator):

    def __init__(self, dag_ids: list, mode='reschedule', **kwargs):
        """
        自定义Sensor，用于检查给定DAG的最后一个实例是否已经结束。
        Args:
            dag_ids:
            mode:
        """
        super().__init__(mode=mode, **kwargs)
        self.dag_ids = dag_ids

    @provide_session
    def poke(self, context, session=None):
        last_dag_runs = []
        for dag_id in self.dag_ids:
            # 查询DAG的最后一个实例
            dag_run = (
                session
                .query(DagRun)
                .filter(DagRun.dag_id == dag_id)
                .order_by(DagRun.execution_date.desc())
                .first()
            )
            if dag_run:
                last_dag_runs.append(dag_run)

            self.write_log(
                message_type=logging.INFO,
                message=f'{dag_id} is not None : {dag_run is not None}',
                project_id=self.dag.default_args.get('project_id')
            )

        # 检查DAG实例是否已经结束（非运行状态）
        for dag_run in last_dag_runs:
            state = dag_run.get_state()
            self.write_log(
                message_type=logging.INFO,
                message=f'Dag : {dag_run.dag_id}, State : {state}',
                project_id=self.dag.default_args.get('project_id')
            )
            if state == DagRunState.RUNNING or state == DagRunState.QUEUED:
                return False

        return True


class DagTaskCompletedSensor(WriteLog, BaseSensorOperator):

    def __init__(self, dag_ids: list = None, task_ids: list = None, mode='reschedule', **kwargs):
        """
        自定义Sensor，用于检查给定DagId和TaskId在是否已经结束。
        Args:
            dag_ids:
            task_ids:
            mode:
        """
        super().__init__(mode=mode, **kwargs)
        self.dag_ids = dag_ids or []
        self.task_ids = task_ids or []

    @provide_session
    def poke(self, context, session=None):
        return_value = True
        if self.task_ids:
            if self.dag_ids:
                task_runs = (
                    session
                    .query(TaskInstance)
                    .filter(TaskInstance.dag_id != self.dag_id)
                    .filter(TaskInstance.dag_id.in_(self.dag_ids))
                    .filter(TaskInstance.task_id.in_(self.task_ids))
                    .filter(TaskInstance.state.in_([TaskInstanceState.QUEUED, TaskInstanceState.RUNNING]))
                    .all()
                )
            else:
                task_runs = (
                    session
                    .query(TaskInstance)
                    .filter(TaskInstance.dag_id != self.dag_id)
                    .filter(TaskInstance.task_id.in_(self.task_ids))
                    .filter(TaskInstance.state.in_([TaskInstanceState.QUEUED, TaskInstanceState.RUNNING]))
                    .all()
                )
            self.write_log(
                message_type=logging.INFO,
                message=f'running tasks : {task_runs}',
                project_id=self.dag.default_args.get('project_id')
            )

            if task_runs:
                return_value = False
            else:
                return_value = True

        elif self.dag_ids:
            dag_runs = (
                session
                .query(DagRun)
                .filter(TaskInstance.dag_id != self.dag_id)
                .filter(DagRun.dag_id.in_(self.dag_ids))
                .filter(DagRun.state.in_([DagRunState.QUEUED, DagRunState.RUNNING]))
                .all()
            )

            self.write_log(
                message_type=logging.INFO,
                message=f'running dags : {dag_runs}',
                project_id=self.dag.default_args.get('project_id')
            )

            if dag_runs:
                return_value = False
            else:
                return_value = True

        return PokeReturnValue(return_value, return_value)
