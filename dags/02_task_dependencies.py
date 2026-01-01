"""
STEP 2: Task Dependencies and Workflow

This DAG demonstrates:
- Creating multiple tasks
- Setting up task dependencies
- Parallel execution
- Sequential execution
- Visualizing workflow structure

Dependencies determine the order in which tasks run.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator


def download_data():
    """Simulates downloading data from a source"""
    print("Downloading data from source...")
    print("Data downloaded successfully!")


def clean_data():
    """Simulates cleaning the downloaded data"""
    print("Cleaning data...")
    print("Data cleaned successfully!")


def analyze_data():
    """Simulates analyzing the data"""
    print("Analyzing data...")
    print("Analysis complete!")


def generate_report():
    """Simulates generating a report"""
    print("Generating final report...")
    print("Report generated!")


def send_email():
    """Simulates sending an email notification"""
    print("Sending email notification...")
    print("Email sent!")


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    dag_id='02_task_dependencies',
    default_args=default_args,
    description='Understanding task dependencies and workflow',
    schedule_interval=None,
    catchup=False,
    tags=['learning', 'step-2', 'dependencies'],
)

# Create all tasks
download_task = PythonOperator(
    task_id='download_data',
    python_callable=download_data,
    dag=dag,
)

clean_task = PythonOperator(
    task_id='clean_data',
    python_callable=clean_data,
    dag=dag,
)

analyze_task = PythonOperator(
    task_id='analyze_data',
    python_callable=analyze_data,
    dag=dag,
)

report_task = PythonOperator(
    task_id='generate_report',
    python_callable=generate_report,
    dag=dag,
)

email_task = PythonOperator(
    task_id='send_email',
    python_callable=send_email,
    dag=dag,
)

# Define dependencies - this creates the workflow structure
# The >> operator means "then" (downstream)
# The << operator means "is preceded by" (upstream)

# Linear flow: download -> clean -> analyze
download_task >> clean_task >> analyze_task

# After analysis, both report and email can run in parallel
analyze_task >> report_task
analyze_task >> email_task

# Alternative syntax (does the same thing):
# download_task.set_downstream(clean_task)
# clean_task.set_downstream(analyze_task)
# analyze_task.set_downstream([report_task, email_task])

# You can also chain multiple tasks:
# download_task >> clean_task >> analyze_task >> [report_task, email_task]

"""
WORKFLOW VISUALIZATION:

    download_data
         |
         v
    clean_data
         |
         v
    analyze_data
       /    \
      v      v
  generate  send
  _report   _email

Notice that generate_report and send_email run in parallel
because they both depend on analyze_data but not on each other.

HOW TO RUN:
1. Enable this DAG in the Airflow UI
2. Trigger it manually
3. Click "Graph" view to see the workflow structure
4. Watch tasks turn from white -> yellow -> green as they execute
5. Yellow = running, Green = success, Red = failed

THINGS TO TRY:
- Change the dependencies and see how the graph changes
- Make report_task depend on email_task
- Add a new task that runs after both report and email
- Try: [report_task, email_task] >> new_final_task

KEY CONCEPTS:
- Tasks run in the order specified by dependencies
- Multiple tasks can run in parallel if they have no dependencies
- The Graph view shows your workflow visually
- Dependencies ensure data processing happens in the right order
"""
