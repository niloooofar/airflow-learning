"""
STEP 5: Branching and Conditional Logic

This DAG demonstrates:
- BranchPythonOperator for conditional workflows
- Choosing different execution paths based on logic
- Trigger rules for handling branching
- Dynamic task selection

Branching allows your workflow to take different paths based on conditions.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
import random


def check_value(**context):
    """
    Decide which branch to take based on a random number
    Returns the task_id of the next task to execute
    """
    value = random.randint(1, 100)
    print(f"Generated value: {value}")

    # Store value in XCom for later use
    context['ti'].xcom_push(key='random_value', value=value)

    # Return the task_id of the branch to follow
    if value > 70:
        print("Value is high! Going to high_value_task")
        return 'high_value_task'  # Task ID to execute
    elif value > 30:
        print("Value is medium! Going to medium_value_task")
        return 'medium_value_task'
    else:
        print("Value is low! Going to low_value_task")
        return 'low_value_task'


def check_day_of_week(**context):
    """
    Branch based on the day of the week
    """
    day = datetime.now().weekday()  # 0 = Monday, 6 = Sunday
    day_names = ['Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday', 'Sunday']

    print(f"Today is {day_names[day]}")

    if day < 5:  # Weekday
        return 'weekday_task'
    else:  # Weekend
        return 'weekend_task'


def multiple_branches(**context):
    """
    Return multiple task_ids to run multiple branches
    """
    value = random.choice([1, 2, 3])

    if value == 1:
        return ['branch_a', 'branch_b']  # Run both tasks
    elif value == 2:
        return 'branch_a'  # Run only branch_a
    else:
        return 'branch_c'  # Run only branch_c


def high_value_processing():
    print("Processing HIGH value data...")
    print("Applying premium features")


def medium_value_processing():
    print("Processing MEDIUM value data...")
    print("Applying standard features")


def low_value_processing():
    print("Processing LOW value data...")
    print("Applying basic features")


def weekday_processing():
    print("It's a weekday! Processing business data...")


def weekend_processing():
    print("It's the weekend! Processing leisure data...")


def branch_a_processing():
    print("Executing Branch A")


def branch_b_processing():
    print("Executing Branch B")


def branch_c_processing():
    print("Executing Branch C")


def join_branches(**context):
    """
    This task runs after any branch completes
    Note the trigger_rule parameter in the task definition
    """
    ti = context['ti']
    value = ti.xcom_pull(task_ids='branch_on_value', key='random_value')
    print(f"Joining after branching. Original value was: {value}")
    print("Finalizing workflow...")


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    dag_id='05_branching',
    default_args=default_args,
    description='Conditional workflows with branching',
    schedule_interval=None,
    catchup=False,
    tags=['learning', 'step-5', 'branching'],
)

# EXAMPLE 1: Branch based on random value
branch_task1 = BranchPythonOperator(
    task_id='branch_on_value',
    python_callable=check_value,
    dag=dag,
)

high_task = PythonOperator(
    task_id='high_value_task',
    python_callable=high_value_processing,
    dag=dag,
)

medium_task = PythonOperator(
    task_id='medium_value_task',
    python_callable=medium_value_processing,
    dag=dag,
)

low_task = PythonOperator(
    task_id='low_value_task',
    python_callable=low_value_processing,
    dag=dag,
)

# Join task that runs after ANY branch
# trigger_rule='none_failed_min_one_success' means:
# - Run if at least one upstream task succeeded
# - Don't fail if some upstream tasks were skipped
join_task = PythonOperator(
    task_id='join_after_branching',
    python_callable=join_branches,
    trigger_rule='none_failed_min_one_success',
    dag=dag,
)

# EXAMPLE 2: Branch based on day of week
branch_task2 = BranchPythonOperator(
    task_id='branch_on_day',
    python_callable=check_day_of_week,
    dag=dag,
)

weekday_task = PythonOperator(
    task_id='weekday_task',
    python_callable=weekday_processing,
    dag=dag,
)

weekend_task = PythonOperator(
    task_id='weekend_task',
    python_callable=weekend_processing,
    dag=dag,
)

# EXAMPLE 3: Multiple branches
branch_task3 = BranchPythonOperator(
    task_id='branch_multiple',
    python_callable=multiple_branches,
    dag=dag,
)

branch_a = PythonOperator(
    task_id='branch_a',
    python_callable=branch_a_processing,
    dag=dag,
)

branch_b = PythonOperator(
    task_id='branch_b',
    python_callable=branch_b_processing,
    dag=dag,
)

branch_c = PythonOperator(
    task_id='branch_c',
    python_callable=branch_c_processing,
    dag=dag,
)

# Define workflow
# Example 1: Value-based branching
branch_task1 >> [high_task, medium_task, low_task] >> join_task

# Example 2: Day-based branching (runs independently)
branch_task2 >> [weekday_task, weekend_task]

# Example 3: Multiple branches (runs independently)
branch_task3 >> [branch_a, branch_b, branch_c]

"""
WORKFLOW STRUCTURE:

Example 1:
                    ┌─→ high_value_task ─┐
branch_on_value ────┼─→ medium_value_task├─→ join_after_branching
                    └─→ low_value_task ──┘
                    (only one path executes)

Example 2:
                  ┌─→ weekday_task
branch_on_day ────┤
                  └─→ weekend_task

Example 3:
                     ┌─→ branch_a
branch_multiple ─────┼─→ branch_b
                     └─→ branch_c
                     (one or more execute)

HOW TO RUN:
1. Enable and trigger this DAG multiple times
2. Each run will take different paths based on random values
3. Check Graph view to see which tasks ran (green) vs skipped (pink)
4. Pink/skipped tasks are branches that weren't chosen

THINGS TO TRY:
- Run the DAG 5-10 times and see different branches execute
- Modify check_value() to use different thresholds
- Add a new branch for values exactly equal to 50
- Try different trigger_rules on the join task

TRIGGER RULES:
- all_success: (default) All upstream tasks succeeded
- all_failed: All upstream tasks failed
- all_done: All upstream tasks finished (success or fail)
- one_success: At least one upstream task succeeded
- one_failed: At least one upstream task failed
- none_failed: No upstream task failed (some may be skipped)
- none_failed_min_one_success: Like none_failed but at least one succeeded

KEY CONCEPTS:
- BranchPythonOperator returns the task_id to execute next
- Only the selected branch(es) execute; others are skipped
- Use trigger_rules to handle joins after branching
- Skipped tasks show in pink in the UI
- Great for conditional workflows (weekday vs weekend, high vs low priority, etc.)
"""
