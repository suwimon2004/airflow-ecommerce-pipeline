import sys
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

sys.path.append('/opt/airflow/api-requests/')

def main_callable():
    from insert_record import main
    return main()

default_args = {
    'description': 'A simple DAG to run the weather data insertion script',
    'start_date': datetime(2026, 1, 1),
    'catchup': False,
}

dag = DAG(
    dag_id='weather-api-orchestration',
    default_args=default_args,    
    schedule=timedelta(minutes=5),
)

with dag:
    task1 = PythonOperator(
        task_id='run_weather_data_insertion',
        python_callable=main_callable,
    )