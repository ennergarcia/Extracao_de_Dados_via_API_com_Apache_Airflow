# coffee 2 - Extração de Dados via API com Apache Airflow

# Imports
import datetime as dt
from datetime import timedelta
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from datetime import datetime
from airflow.utils.dates import days_ago
from coffee2_etl import coffee_processo_etl

# Argumentos
default_args ={
    'owner':'Enner Sebastiao Garcia',
    'depends_on_past':False,
    'start_date':dt.datetime.today(),
    'email':['ennergarcia@gmail.com'],
    'email_on_failure':False,
    'email_on_retry':False,
    'retries':1,
    'retry_delay':timedelta(minutes=1)
}

# DAG
coffee_dag = DAG('coffee2_dag',
              default_args = default_args,
              description = 'coffee 2',
              schedule_interval = timedelta(minutes=60)
)

# PythonOperator
executa_etl = PythonOperator(task_id = 'coffee2_etl_api',
                             python_callable = coffee_processo_etl,
                             dag = coffee_dag
)

# Envia a tarefa para execução
executa_etl