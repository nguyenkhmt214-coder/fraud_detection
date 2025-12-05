from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

default_args = {"start_date": datetime(2024, 1, 1)}

with DAG("monthly_retrain_report", schedule_interval="@monthly", default_args=default_args, catchup=False) as dag:
    
    # Task 1: Chạy retrain (Giả lập gọi script python)
    retrain_task = BashOperator(
        task_id="retrain_model",
        bash_command="python /opt/workspace/app/retrain_job.py"
    )

    # Task 2: Gửi báo cáo (Ví dụ echo ra log)
    report_task = BashOperator(
        task_id="send_report",
        bash_command="echo 'Report sent to manager!'"
    )

    retrain_task >> report_task