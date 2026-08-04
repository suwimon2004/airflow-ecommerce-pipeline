from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime, timedelta
import pandas as pd
import os

INPUT_PATH = '/opt/airflow/data/Ecommerce_Sales_Data_2024_2025.csv'
CLEANED_OUTPUT_PATH = '/opt/airflow/data/Cleaned_Ecommerce_Sales_Data.csv'
SUMMARY_REPORT_PATH = '/opt/airflow/dags/final_report_summary.txt'

# ==========================================
# 🧠 Data Cleaning & Transformation Logics
# ==========================================

def extract_raw_data():
    if not os.path.exists(INPUT_PATH):
        raise FileNotFoundError(f"หาไฟล์ข้อมูลไม่เจอที่: {INPUT_PATH}")
    df = pd.read_csv(INPUT_PATH)
    print(f"📥 อ่านข้อมูล Raw Data สำเร็จ: ทั้งหมด {len(df):,} รายการ")

def clean_sales_data():
    df = pd.read_csv(INPUT_PATH)
    print(f"🧹 เริ่มต้นกระบวนการ Clean ข้อมูล (ตั้งต้น {len(df)} รายการ)...")
    
    # 1. จัดการค่าว่าง (Missing Values)
    df = df.dropna(subset=['Order ID', 'Sales', 'Customer Name'])
    
    # 2. ลบข้อมูลซ้ำ (Duplicates)
    df = df.drop_duplicates(subset=['Order ID'])
    
    # 3. จัดรูปแบบชนิดข้อมูล (Data Types Conversion)
    df['Order Date'] = pd.to_datetime(df['Order Date'])
    df['Sales'] = pd.to_numeric(df['Sales'], errors='coerce')
    df['Profit'] = pd.to_numeric(df['Profit'], errors='coerce')
    
    # 4. ลบข้อมูลผิดปกติ (Outliers / Invalid Data) เช่น Sales หรือ Quantity ติดลบ
    df = df[(df['Sales'] >= 0) & (df['Quantity'] > 0)]
    
    # 5. บันทึกไฟล์ข้อมูลที่คลีนแล้ว
    df.to_csv(CLEANED_OUTPUT_PATH, index=False)
    print(f"✅ คลีนข้อมูลสำเร็จ! คงเหลือข้อมูลสมบูรณ์ {len(df):,} รายการ")
    print(f"📁 บันทึกไฟล์ที่คลีนแล้วไว้ที่: {CLEANED_OUTPUT_PATH}")

def transform_and_summarize():
    df = pd.read_csv(CLEANED_OUTPUT_PATH)
    
    # คำนวณยอดขายและกำไรหลังคลีนข้อมูล
    total_sales = df['Sales'].sum()
    total_profit = df['Profit'].sum()
    sales_by_category = df.groupby('Category')['Sales'].sum().to_dict()
    
    print(f"📊 สรุปหลังคลีน -> ยอดขายรวม: {total_sales:,.2f} | กำไรรวม: {total_profit:,.2f}")
    return total_sales, total_profit

def export_final_report():
    df = pd.read_csv(CLEANED_OUTPUT_PATH)
    total_sales = df['Sales'].sum()
    total_profit = df['Profit'].sum()
    
    report_content = f"""
    ===========================================
    📊 รายงานผลการคลีนและประมวลผลข้อมูล (Airflow Only)
    ===========================================
    วันที่ประมวลผล: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
    จำนวนรายการข้อมูลหลังคลีน: {len(df):,} รายการ
    -------------------------------------------
    💰 ยอดขายรวมสุทธิ (Total Sales): {total_sales:,.2f} บาท
    📈 กำไรรวมสุทธิ (Total Profit): {total_profit:,.2f} บาท
    ===========================================
    """
    with open(SUMMARY_REPORT_PATH, 'w', encoding='utf-8') as f:
        f.write(report_content)
    print("📝 ออกรายงานสรุปผลเรียบร้อยแล้ว!")

# ==========================================
# ⚙️ Airflow DAG Setup
# ==========================================

default_args = {
    'owner': 'student_nu',
    'start_date': datetime(2026, 2, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    'ecommerce_sales_pipeline',
    default_args=default_args,
    description='Pipeline สำหรับดึง คลีน และสรุปผลข้อมูลยอดขายด้วย Airflow เท่านั้น',
    schedule=None,
    catchup=False,
    tags=['data_cleaning', 'ecommerce']
) as dag:

    start_node = EmptyOperator(task_id='1_Start_Pipeline')
    
    extract_task = PythonOperator(
        task_id='2_Extract_Raw_CSV',
        python_callable=extract_raw_data
    )
    
    clean_task = PythonOperator(
        task_id='3_Clean_Data_Quality',
        python_callable=clean_sales_data
    )
    
    summarize_task = PythonOperator(
        task_id='4_Transform_And_Summarize',
        python_callable=transform_and_summarize
    )
    
    export_task = PythonOperator(
        task_id='5_Export_Cleaned_Report',
        python_callable=export_final_report
    )
    
    end_node = EmptyOperator(task_id='6_End_Pipeline')

    # ลำดับการทำงาน
    start_node >> extract_task >> clean_task >> summarize_task >> export_task >> end_node