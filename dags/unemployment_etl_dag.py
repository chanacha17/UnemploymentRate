from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import pandas as pd
from sqlalchemy import create_engine, text

# ---------------------------
# ฟังก์ชัน Extract
# ---------------------------
def extract_data(**kwargs):
    url = "https://opend.data.go.th/get-ckan/datastore_search"
    headers = {
        "api-key": "gurjNCixBL69NthvsELNt1XPJt8c1xZJ"
    }
    params = {
        "resource_id": "657d0681-9538-4ac8-92ac-6ad48c13c5bb",
        "limit": 3240
    }
    response = requests.get(url, headers=headers, params=params)
    data = response.json()
    
    # Extract only the records data from the response
    if data.get('success') and 'result' in data and 'records' in data['result']:
        records_data = data['result']['records']
        kwargs['ti'].xcom_push(key='uni_data', value=records_data)
        print(f"✅ Extracted {len(records_data)} records successfully")
    else:
        raise Exception(f"Failed to extract data: {data}")

# ---------------------------
# ฟังก์ชัน Transform
# ---------------------------
def transform_data(**kwargs):
    records_data = kwargs['ti'].xcom_pull(key='uni_data', task_ids='extract')
    df = pd.DataFrame(records_data)

    # เก็บ columns ทั้งหมดที่มีอยู่ในข้อมูล
    # Based on the API response: _id, YEAR, QUARTER, REGION, SEX, AGE_GROUP, VALUE, UNIT, SOURCE
    
    # Clean and transform data if needed
    # Convert VALUE to numeric if it's not already
    if 'VALUE' in df.columns:
        df['VALUE'] = pd.to_numeric(df['VALUE'], errors='coerce')

    # Convert YEAR to integer if it's not already
    if 'YEAR' in df.columns:
        df['YEAR'] = pd.to_numeric(df['YEAR'], errors='coerce').astype('Int64')

    # Data Cleansing: Remove leading numbers and symbols from REGION
    import re
    if 'REGION' in df.columns:
        # ตัวอย่าง: '5) ภาคใต้' -> 'ภาคใต้'
        df['REGION'] = df['REGION'].apply(lambda x: re.sub(r'^\s*\d+\)?\s*', '', str(x)))

    # Remove SOURCE column if exists
    if 'SOURCE' in df.columns:
        df = df.drop('SOURCE', axis=1)
        print("✅ Removed SOURCE column")

    # บันทึก CSV
    output_path = '/opt/airflow/data/thailand_statistics.csv'
    df.to_csv(output_path, index=False)
    kwargs['ti'].xcom_push(key='transformed_data_path', value=output_path)
    print(f"✅ Transformed data saved to {output_path} with {len(df)} records")

# ---------------------------
# ฟังก์ชัน Load (สร้าง schema อัตโนมัติ)
# ---------------------------
def load_to_db(db_host, db_name, db_user, db_pswd, db_port, data_path):
    df = pd.read_csv(data_path)
    df['data_ingested_at'] = datetime.now()

    engine = create_engine(f"postgresql+psycopg2://{db_user}:{db_pswd}@{db_host}:{db_port}/{db_name}")

    # สร้าง schema 'data' ถ้ายังไม่มี
    with engine.begin() as conn:  # ใช้ begin() จะ handle transaction ให้เอง
        conn.execute(text("CREATE SCHEMA IF NOT EXISTS data"))

    # โหลดข้อมูลลงตาราง thailand_statistics ใน schema data
    df.to_sql('thailand_statistics', con=engine, schema='data', if_exists='replace', index=False)

    print(f"✅ Loaded {len(df)} records into {db_name}.data.thailand_statistics")

# ---------------------------
# Default args
# ---------------------------
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 9, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# ---------------------------
# DAG definition
# ---------------------------
dag = DAG(
    'Unemployment_StatisticsRate_ETL',
    default_args=default_args,
    description='ETL pipeline for Thailand statistics data into PostgreSQL with auto schema',
    schedule_interval=timedelta(days=1),  # รันทุกวัน
    catchup=False,
)

# ---------------------------
# Tasks
# ---------------------------
extract = PythonOperator(
    task_id='extract',
    python_callable=extract_data,
    provide_context=True,
    dag=dag,
)

transform = PythonOperator(
    task_id='transform',
    python_callable=transform_data,
    provide_context=True,
    dag=dag,
)

load = PythonOperator(
    task_id='load',
    python_callable=load_to_db,
    op_kwargs={
        'db_host': 'recalls_db',   # เปลี่ยนตาม config DB ของคุณ
        'db_name': 'recalls_db',
        'db_user': 'admin',
        'db_pswd': 'admin',
        'db_port': 5432,
        'data_path': '/opt/airflow/data/thailand_statistics.csv'
    },
    dag=dag,
)

# ---------------------------
# Workflow
# ---------------------------
extract >> transform >> load