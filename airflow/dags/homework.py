from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime, timedelta
import pandas as pd
import os

# --- 1. กำหนดที่อยู่ไฟล์ (Path) ---
# ไฟล์ที่ใช้อ่านข้อมูล
INPUT_PATH = '/opt/airflow/data/Ecommerce_Sales_Data_2024_2025.csv'
# ไฟล์ที่จะเขียนผลลัพธ์ออกไปให้เห็นใน VS Code (จะอยู่ในโฟลเดอร์ dags)
OUTPUT_PATH = '/opt/airflow/dags/final_report_summary.txt'

# --- 2. ส่วนของ Logic ฟังก์ชัน ---

def read_csv_logic():
    if not os.path.exists(INPUT_PATH):
        raise FileNotFoundError(f"หาไฟล์ไม่เจอที่: {INPUT_PATH}")
    df = pd.read_csv(INPUT_PATH)
    print(f"✅ โหลดข้อมูลสำเร็จ! พบ {len(df)} แถว")
    return len(df)

def validate_logic():
    df = pd.read_csv(INPUT_PATH)
    null_count = df.isnull().sum().sum()
    print(f"✅ ตรวจสอบข้อมูลแล้ว: พบค่าว่าง {null_count} จุด")

def sum_sales_logic():
    df = pd.read_csv(INPUT_PATH)
    total_sales = df['Sales'].sum()
    print(f"💰 ยอดขายรวมทั้งหมด: {total_sales:,.2f} บาท")

def sum_profit_logic():
    df = pd.read_csv(INPUT_PATH)
    total_profit = df['Profit'].sum()
    print(f"📈 กำไรรวมทั้งหมด: {total_profit:,.2f} บาท")

def region_analysis_logic():
    df = pd.read_csv(INPUT_PATH)
    region_sum = df.groupby('Region')['Sales'].sum()
    print("🌍 ยอดขายแยกตามภูมิภาค:")
    print(region_sum)

def category_analysis_logic():
    df = pd.read_csv(INPUT_PATH)
    cat_sum = df.groupby('Category')['Sales'].sum()
    print("📦 ยอดขายแยกตามหมวดหมู่:")
    print(cat_sum)

def load_to_postgres_logic():
    # จำลองการส่งข้อมูล
    print("🚀 กำลังส่งข้อมูลไปยัง PostgreSQL...")
    print("✅ จำลองการทำงานสำเร็จ!")

def export_to_vscode_logic():
    # อ่านข้อมูลมาสรุปผลลงไฟล์ txt เพื่อให้โชว์ใน VS Code
    df = pd.read_csv(INPUT_PATH)
    total_sales = df['Sales'].sum()
    total_profit = df['Profit'].sum()
    
    report_content = f"""
    ===========================================
    รายงานสรุปผลจาก Pipeline (10 โหนด)
    ===========================================
    วันที่ประมวลผล: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
    จำนวนรายการข้อมูล: {len(df):,} รายการ
    -------------------------------------------
    ยอดขายรวม (Total Sales): {total_sales:,.2f} บาท
    กำไรรวม (Total Profit): {total_profit:,.2f} บาท
    สถานะการทำงาน: สำเร็จครบทุกขั้นตอน (10/10 โหนด)
    ===========================================
    """
    
    with open(OUTPUT_PATH, 'w', encoding='utf-8') as f:
        f.write(report_content)
    print(f"✅ เขียนไฟล์รายงานสำเร็จที่: {OUTPUT_PATH}")

# --- 3. ตั้งค่า DAG ---

default_args = {
    'owner': 'student_nu',
    'depends_on_past': False,
    'start_date': datetime(2026, 2, 11),
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    'final_super_sales_pipeline_v3',
    default_args=default_args,
    description='การบ้าน Pipeline ยอดขาย 10 โหนด แบบมี Logic จริงและส่งออกไฟล์',
    schedule=None, # แก้เป็น None สำหรับ Airflow เวอร์ชั่นใหม่
    catchup=False,
    tags=['homework', 'nu']
) as dag:

    # --- 4. การสร้างโหนดทั้ง 10 ---

    t1 = EmptyOperator(task_id='1_Start_Pipeline')

    t2 = PythonOperator(
        task_id='2_Extract_CSV_Data',
        python_callable=read_csv_logic
    )

    t3 = PythonOperator(
        task_id='3_Data_Quality_Check',
        python_callable=validate_logic
    )

    t4 = PythonOperator(task_id='4_Sum_Total_Sales', python_callable=sum_sales_logic)
    t5 = PythonOperator(task_id='5_Sum_Total_Profit', python_callable=sum_profit_logic)
    t6 = PythonOperator(task_id='6_Analyze_By_Region', python_callable=region_analysis_logic)
    t7 = PythonOperator(task_id='7_Analyze_By_Category', python_callable=category_analysis_logic)

    t8 = EmptyOperator(task_id='8_Merge_Analysis_Results')

    t9 = PythonOperator(
        task_id='9_Load_to_PostgreSQL',
        python_callable=load_to_postgres_logic
    )

    # โหนดที่ 10 เปลี่ยนจาก Empty เป็นการเขียนไฟล์ออก VS Code
    t10 = PythonOperator(
        task_id='10_Export_Summary_Report',
        python_callable=export_to_vscode_logic
    )

    # --- 5. การกำหนดลำดับ (Dependencies) ---
    t1 >> t2 >> t3
    t3 >> [t4, t5, t6, t7] >> t8
    t8 >> t9 >> t10