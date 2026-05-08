from airflow import DAG
from airflow.providers.http.operators.http import SimpleHttpOperator
from datetime import datetime

with DAG('env_data_pipeline', start_date=datetime(2026, 2, 17), schedule_interval='@hourly', catchup=False) as dag:

    # สั่งให้ NiFi ตัวดึงข้อมูล (InvokeHTTP) เริ่มทำงาน
    trigger_nifi = SimpleHttpOperator(
        task_id='trigger_nifi_ingestion',
        http_conn_id='nifi_api', # ต้องไป Create Connection ใน Airflow UI
        # ตัวอย่างโค้ดในไฟล์ Python ของคุณ
        endpoint='/nifi-api/processors/87f3a84b5a450ce2ff15e9f417155267be32616901e66295d1fbe3f90e2e9d7f/status',
        method='PUT',
        data='{"revision": {"version": 0}, "state": "RUNNING"}',
        headers={"Content-Type": "application/json"}
    )