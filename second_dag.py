from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.trigger_rule import TriggerRule

# Default arguments
default_args = {
    'owner': 'chandana',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

# DAG definition
with DAG(
    dag_id='branch_xcom_test_dag',
    default_args=default_args,
    description='Test DAG demonstrating XComs, trigger rules, and branching',
    schedule_interval=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['test', 'xcom', 'branch'],
) as dag:

    # Task 1: Push a random value using XCom
    def push_xcom_value(**context):
        import random
        value = random.choice(['success', 'failure'])
        context['ti'].xcom_push(key='result', value=value)
        print(f"Pushed value: {value}")

    push_task = PythonOperator(
        task_id='push_xcom_value',
        python_callable=push_xcom_value,
        provide_context=True,
    )

    # Task 2: Branch based on XCom value
    def branch_decision(**context):
        value = context['ti'].xcom_pull(task_ids='push_xcom_value', key='result')
        if value == 'success':
            return 'success_task'
        else:
            return 'failure_task'

    branch_task = BranchPythonOperator(
        task_id='branch_decision',
        python_callable=branch_decision,
        provide_context=True,
    )

    # Task 3: Run if success
    success_task = BashOperator(
        task_id='success_task',
        bash_command='echo "Task succeeded ✅"',
    )

    # Task 4: Run if failure
    failure_task = BashOperator(
        task_id='failure_task',
        bash_command='echo "Task failed ❌"',
    )

    # Task 5: Always runs, no matter success/failure
    final_task = BashOperator(
        task_id='final_task',
        bash_command='echo "Pipeline complete 🚀"',
        trigger_rule=TriggerRule.ALL_DONE,
    )

    # DAG order
    push_task >> branch_task >> [success_task, failure_task] >> final_task
