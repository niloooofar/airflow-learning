"""
STEP 1: Your First Airflow DAG

This is the simplest possible Airflow DAG. It introduces:
- How to import Airflow modules
- How to define a DAG
- How to create a basic task
- Default arguments and their purpose

After starting Airflow, you'll see this DAG in the UI.
Toggle it ON and click "Trigger DAG" to run it manually.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator


# This function will be executed as a task
def print_hello():
    """A simple Python function that prints a message"""
    print("Hello! Welcome to Apache Airflow!")
    print("This is your first successful Airflow task!")
    return "Task completed successfully"


# Default arguments that apply to all tasks in this DAG
default_args = {
    'owner': 'airflow',                    # Who owns this DAG
    'depends_on_past': False,              # Task doesn't depend on past runs
    'start_date': datetime(2024, 1, 1),    # When this DAG becomes active
    'email_on_failure': False,             # Don't email on failure
    'email_on_retry': False,               # Don't email on retry
    'retries': 1,                          # Retry failed tasks once
    'retry_delay': timedelta(minutes=5),   # Wait 5 minutes before retrying
}

# Define the DAG
dag = DAG(
    dag_id='01_basic_dag',                     # Unique identifier for this DAG
    default_args=default_args,                 # Apply default args to all tasks
    description='A simple introductory DAG',   # Description shown in UI
    schedule_interval=None,                    # Run only when manually triggered
    catchup=False,                             # Don't run for past dates
    tags=['learning', 'step-1', 'basics'],     # Tags for organization
)

# Create a task using PythonOperator
# This task will execute the print_hello function
hello_task = PythonOperator(
    task_id='print_hello',          # Unique identifier for this task
    python_callable=print_hello,    # The function to execute
    dag=dag,                        # Which DAG this task belongs to
)

# Since we only have one task, there are no dependencies to define
# The task will run immediately when the DAG is triggered

"""
HOW TO RUN THIS:
1. Make sure Airflow is running (docker-compose up -d)
2. Go to http://localhost:8080
3. Find '01_basic_dag' in the list
4. Toggle it ON (unpause it)
5. Click the "Play" button to trigger it manually
6. Click on the task to see logs and output

THINGS TO TRY:
- Click on the Graph view to see task visualization
- Click on the task square and view logs
- Try changing the print message and re-trigger
- Add another print statement in the function
"""
