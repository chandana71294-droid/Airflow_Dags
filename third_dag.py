from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime

# ---- Define task functions ----
def start_task():
    print("Pipeline started successfully!")

def extract_data(**kwargs):
    data = {"value": 100}
    print("Extracted data:", data)
    # Push to XCom
    kwargs['ti'].xcom_push(key='data', value=data)

def transform_data(**kwargs):
    # Pull data from XCom
    data = kwargs['ti'].xcom_pull(task_ids='extract', key='data')
    data["value"] = data["value"] * 2
    print("Transformed data:", data)
    kwargs['ti'].xcom_push(key='transformed_data', value=data)

def load_data(**kwargs):
    data = kwargs['ti'].xcom_pull(task_ids='transform', key='transformed_data')
    print("Loaded data:", data)

# ---- Define the DAG ----
default_args = {
    'owner': 'airflow',
    'start_date': datetime(2025, 11, 4),
    'retries': 1
}

with DAG(
    dag_id='sample_4task_dag',
    default_args=default_args,
    schedule_interval=None,  # Manual trigger
    catchup=False,
    tags=['example'],
) as dag:

    start = PythonOperator(
        task_id='start',
        python_callable=start_task
    )

    extract = PythonOperator(
        task_id='extract',
        python_callable=extract_data,
        provide_context=True
    )

    transform = PythonOperator(
        task_id='transform',
        python_callable=transform_data,
        provide_context=True
    )

    load = PythonOperator(
        task_id='load',
        python_callable=load_data,
        provide_context=True
    )

    # ---- Define dependencies ----
    start >> extract >> transform >> load
