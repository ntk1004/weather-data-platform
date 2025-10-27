from asyncio import tasks
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator 
from airflow.operators.bash import BashOperator
import os
import sys

# Ensure Airflow can import local packages when running inside the container
sys.path.append("/opt/airflow/task")
from bronze import bronze
from silver_Dim import silver_Dim
from silver_Fact import silver_Fact
from gold_Dim import gold_Dim
from gold_Fact import gold_Fact
from api import api
from flink import flink
# Lazy-import wrappers to avoid import errors at DAG parse time

default_args = {
    'owner': 'airscholar',
    'start_date': datetime(2023, 9, 3, 10, 00)
}


   
with DAG('user_automation',
         default_args=default_args,
         schedule_interval='@daily',
         catchup=False) as dag:
   
   
    create_connector = BashOperator(
        task_id="create_pg_cdc_connector",
        bash_command="bash /opt/airflow/script/run.sh register_connector /opt/airflow/config/postgresql-cdc.json"
    )
    
    flink_task = PythonOperator(
        task_id='flink',
        python_callable=flink,
        dag=dag,
    )
   
    api_task = PythonOperator(
        task_id='api',
        python_callable=api,
        dag=dag,
    )
   
    bronze_task = PythonOperator(
        task_id='bronze',
        python_callable=bronze,
        dag=dag,
    )
    
    silver_Dim_task = PythonOperator(
        task_id ='silver_Dim',
        python_callable=silver_Dim,
        dag=dag
    )
    
    silver_Fact_task = PythonOperator(
        task_id ='silver_Fact',
        python_callable=silver_Fact,
        dag=dag
    )
    gold_Dim_task = PythonOperator(
        task_id ='gold_Dim',
        python_callable=gold_Dim,
        dag=dag
    )
    gold_Fact_task = PythonOperator(
        task_id ='gold_Fact',
        python_callable=gold_Fact,
        dag=dag
    )
    create_connector >> api_task >> flink_task >> bronze_task >> silver_Dim_task >> silver_Fact_task >> gold_Dim_task >>gold_Fact_task
