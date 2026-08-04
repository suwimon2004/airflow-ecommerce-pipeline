# E-commerce Sales Data Pipeline (Apache Airflow)

โปรเจกต์ Data Pipeline สำหรับดึง ทำความสะอาด (Data Cleaning) และสรุปผลข้อมูลยอดขาย E-commerce แบบอัตโนมัติด้วย Apache Airflow

## โครงสร้างการทำงาน (Pipeline Architecture)

ระบบประกอบด้วย 6 ขั้นตอนหลัก:
1. **1_Start_Pipeline**: เริ่มต้นกระบวนการ
2. **2_Extract_Raw_CSV**: อ่านข้อมูลตั้งต้นจากไฟล์ `Ecommerce_Sales_Data_2024_2025.csv`
3. **3_Clean_Data_Quality**: จัดการค่าว่าง (Missing Values), ตัดข้อมูลซ้ำ (Duplicates), และกรองยอดขายที่ไม่สมบูรณ์
4. **4_Transform_And_Summarize**: สรุปยอดขายรวม กำไรรวม และประมวลผลข้อมูล
5. **5_Export_Cleaned_Report**: ส่งออกไฟล์รายงานสรุปผล `final_report_summary.txt`
6. **6_End_Pipeline**: สิ้นสุดกระบวนการทำงาน

---

## ผลลัพธ์การทำงานของระบบ (Pipeline Results)

### 1. หน้าจอการรัน DAG บน Airflow UI
![Airflow DAG Result](images/pipeline_success.png)
> **สถานะการทำงาน:** สำเร็จครบถ้วนทุก Task (Success - สีเขียว)

### 2. รายงานสรุปผลลัพธ์ข้อมูลที่ได้ (Output Report)
![Data Cleaning Output Report](images/report_summary.png)
> **ผลลัพธ์:** ข้อมูลผ่านการคลีน 5,000 รายการ คำนวณยอดขายรวมสุทธิและกำไรรวมส่งออกเป็นไฟล์รายงานเรียบร้อย

---

## เทคโนโลยีที่ใช้ (Tech Stack)
* **Orchestration:** Apache Airflow
* **Data Processing:** Python, Pandas
* **Containerization:** Docker & Docker Compose