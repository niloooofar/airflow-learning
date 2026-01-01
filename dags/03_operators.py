"""
STEP 3: Different Types of Operators

This DAG demonstrates:
- BashOperator: Run bash commands
- PythonOperator: Run Python functions
- Passing parameters to tasks
- Using op_kwargs to pass arguments
- Task context and metadata

Operators are templates for tasks. Each operator defines what type of work to do.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.models.baseoperator import cross_downstream


def greet(name, age):
    """Python function that accepts parameters"""
    print(f"Hello, {name}!")
    print(f"You are {age} years old.")
    return f"Greeted {name}"


def print_context(**context):
    """
    Access Airflow context information
    **context contains metadata about the task execution
    """
    print("Execution Date:", context['execution_date'])
    print("DAG:", context['dag'])
    print("Task:", context['task'])
    print("Run ID:", context['run_id'])

    # You can access many built-in variables
    print("\nTask Instance Key:", context['task_instance_key_str'])
    return "Context printed"


def calculate(x, y, operation='add'):
    """Function with default parameters"""
    if operation == 'add':
        result = x + y
        print(f"{x} + {y} = {result}")
    elif operation == 'multiply':
        result = x * y
        print(f"{x} * {y} = {result}")
    else:
        result = 0
        print("Unknown operation")

    return result


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    dag_id='03_operators',
    default_args=default_args,
    description='Exploring different Airflow operators',
    schedule_interval=None,
    catchup=False,
    tags=['learning', 'step-3', 'operators'],
)

# BashOperator - Run shell commands
bash_task1 = BashOperator(
    task_id='print_date',
    bash_command='date',  # Simple bash command
    dag=dag,
)

bash_task2 = BashOperator(
    task_id='print_working_directory',
    bash_command='pwd && ls -la',  # Multiple commands with &&
    dag=dag,
)

bash_task3 = BashOperator(
    task_id='echo_message',
    bash_command='echo "Hello from Bash! Task executed at $(date)"',
    dag=dag,
)

# PythonOperator - Run Python functions
python_task1 = PythonOperator(
    task_id='simple_python',
    python_callable=greet,
    op_kwargs={'name': 'Alice', 'age': 30},  # Pass arguments to function
    dag=dag,
)

python_task2 = PythonOperator(
    task_id='print_airflow_context',
    python_callable=print_context,
    dag=dag,
)

python_task3 = PythonOperator(
    task_id='add_numbers',
    python_callable=calculate,
    op_kwargs={'x': 10, 'y': 5, 'operation': 'add'},
    dag=dag,
)

python_task4 = PythonOperator(
    task_id='multiply_numbers',
    python_callable=calculate,
    op_kwargs={'x': 10, 'y': 5, 'operation': 'multiply'},
    dag=dag,
)

# Create a workflow
# First, run all bash tasks in parallel
# Then, run all python tasks in parallel
bash_tasks = [bash_task1, bash_task2, bash_task3]
python_tasks = [python_task1, python_task2, python_task3, python_task4]

# All bash tasks run first, then all python tasks
# cross_downstream connects each task in first list to each task in second list
cross_downstream(bash_tasks, python_tasks)

# This syntax means: when ALL bash tasks complete,
# THEN start ALL python tasks in parallel

"""
WORKFLOW:

  print_date    print_working_dir    echo_message
       \              |              /
        \             |             /
         \            |            /
          \           |           /
           v          v          v
        simple_python | print_context | add_numbers | multiply_numbers

HOW TO RUN:
1. Enable and trigger this DAG
2. Watch the Graph view to see parallel execution
3. Click on each task to view its logs
4. Notice how bash and python tasks work differently

THINGS TO TRY:
- Change the bash commands to run different shell commands
- Modify the op_kwargs to pass different values
- Add a new Python function with different parameters
- Try creating a bash task that creates a file

AVAILABLE OPERATORS:
- BashOperator: Run bash/shell commands
- PythonOperator: Run Python functions
- EmailOperator: Send emails
- SQLOperator: Execute SQL queries
- HttpOperator: Make HTTP requests
- And many more!

KEY CONCEPTS:
- Operators define what type of task to run
- op_kwargs passes arguments to Python functions
- **context gives access to Airflow metadata
- Different operators for different types of work
"""
