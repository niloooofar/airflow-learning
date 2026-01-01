"""
STEP 6: Scheduling and Sensors

This DAG demonstrates:
- Different schedule_interval options
- Cron expressions for scheduling
- Sensors for waiting on external events
- TimeSensor, FileSensor concepts
- Understanding execution_date vs actual run time

Scheduling controls WHEN your DAG runs automatically.
Sensors wait for something to happen before continuing.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor
from airflow.operators.bash import BashOperator
import os


def print_execution_info(**context):
    """
    Print information about when this DAG is running
    """
    print("=" * 50)
    print("EXECUTION INFORMATION")
    print("=" * 50)
    print(f"Execution Date: {context['execution_date']}")
    print(f"Logical Date: {context['logical_date']}")
    print(f"Next Execution: {context['next_execution_date']}")
    print(f"Previous Execution: {context['prev_execution_date']}")
    print(f"Current Time: {datetime.now()}")
    print("=" * 50)


def check_condition(**context):
    """
    Sensor function - returns True when condition is met
    This example checks if current second is divisible by 10
    """
    current_second = datetime.now().second
    print(f"Checking condition... Current second: {current_second}")

    if current_second % 10 == 0:
        print("✓ Condition met! Second is divisible by 10")
        return True
    else:
        print("✗ Condition not met yet. Will retry...")
        return False


def check_file_exists(filepath):
    """
    Check if a file exists
    """
    exists = os.path.exists(filepath)
    if exists:
        print(f"✓ File found: {filepath}")
    else:
        print(f"✗ File not found: {filepath}")
    return exists


def process_after_sensor():
    """
    This runs after the sensor condition is met
    """
    print("Sensor condition was satisfied!")
    print("Now processing the data...")


def demonstrate_schedule_patterns():
    """
    Show different scheduling patterns
    """
    print("""
    COMMON SCHEDULE PATTERNS:
    ========================

    None or False          → Manual trigger only (no automatic runs)
    '@once'               → Run once, then never again
    '@hourly'             → Every hour (0 * * * *)
    '@daily'              → Every day at midnight (0 0 * * *)
    '@weekly'             → Every Sunday at midnight (0 0 * * 0)
    '@monthly'            → First of the month at midnight (0 0 1 * *)
    '@yearly'             → Jan 1st at midnight (0 0 1 1 *)

    CUSTOM CRON:
    '0 * * * *'           → Every hour at minute 0
    '30 2 * * *'          → Every day at 2:30 AM
    '0 9 * * 1-5'         → 9 AM on weekdays
    '*/15 * * * *'        → Every 15 minutes
    '0 */2 * * *'         → Every 2 hours

    TIMEDELTA:
    timedelta(hours=1)    → Every hour
    timedelta(days=1)     → Every day
    timedelta(minutes=30) → Every 30 minutes
    """)


# =============================================================================
# DAG WITH DAILY SCHEDULE
# =============================================================================

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# This DAG runs daily at midnight
dag_daily = DAG(
    dag_id='06_scheduling_daily',
    default_args=default_args,
    description='DAG that runs daily',
    schedule_interval='@daily',  # Runs every day at midnight
    catchup=False,  # Don't run for past dates
    tags=['learning', 'step-6', 'scheduling'],
)

daily_task = PythonOperator(
    task_id='print_daily_info',
    python_callable=print_execution_info,
    dag=dag_daily,
)

# =============================================================================
# DAG WITH HOURLY SCHEDULE
# =============================================================================

dag_hourly = DAG(
    dag_id='06_scheduling_hourly',
    default_args=default_args,
    description='DAG that runs every hour',
    schedule_interval='@hourly',  # Runs every hour
    catchup=False,
    tags=['learning', 'step-6', 'scheduling'],
)

hourly_task = PythonOperator(
    task_id='print_hourly_info',
    python_callable=print_execution_info,
    dag=dag_hourly,
)

# =============================================================================
# DAG WITH CUSTOM CRON
# =============================================================================

dag_custom = DAG(
    dag_id='06_scheduling_custom_cron',
    default_args=default_args,
    description='Custom schedule: Every 30 minutes',
    schedule_interval='*/30 * * * *',  # Every 30 minutes
    catchup=False,
    tags=['learning', 'step-6', 'scheduling'],
)

custom_task = PythonOperator(
    task_id='print_custom_schedule_info',
    python_callable=print_execution_info,
    dag=dag_custom,
)

# =============================================================================
# DAG WITH TIMEDELTA
# =============================================================================

dag_timedelta = DAG(
    dag_id='06_scheduling_timedelta',
    default_args=default_args,
    description='Schedule with timedelta: Every 2 hours',
    schedule_interval=timedelta(hours=2),  # Every 2 hours
    catchup=False,
    tags=['learning', 'step-6', 'scheduling'],
)

timedelta_task = PythonOperator(
    task_id='print_timedelta_info',
    python_callable=print_execution_info,
    dag=dag_timedelta,
)

# =============================================================================
# DAG WITH SENSORS
# =============================================================================

dag_sensors = DAG(
    dag_id='06_sensors_example',
    default_args=default_args,
    description='Using sensors to wait for conditions',
    schedule_interval=None,  # Manual trigger only
    catchup=False,
    tags=['learning', 'step-6', 'sensors'],
)

# Print schedule patterns
info_task = PythonOperator(
    task_id='show_schedule_patterns',
    python_callable=demonstrate_schedule_patterns,
    dag=dag_sensors,
)

# PythonSensor - waits until the Python function returns True
wait_for_condition = PythonSensor(
    task_id='wait_for_condition',
    python_callable=check_condition,
    poke_interval=5,  # Check every 5 seconds
    timeout=60,  # Give up after 60 seconds
    mode='poke',  # 'poke' keeps the task running, 'reschedule' frees up a slot
    dag=dag_sensors,
)

# Task that runs after sensor succeeds
process_task = PythonOperator(
    task_id='process_after_sensor',
    python_callable=process_after_sensor,
    dag=dag_sensors,
)

# Define workflow
info_task >> wait_for_condition >> process_task

"""
SCHEDULING CONCEPTS:

1. schedule_interval:
   - Defines HOW OFTEN the DAG runs
   - Can be cron expression, preset (@daily), or timedelta

2. start_date:
   - The date from which the DAG is active
   - DAG won't run before this date

3. catchup:
   - If True: Run for all past intervals since start_date
   - If False: Only run for current and future intervals
   - Usually set to False for new DAGs

4. execution_date:
   - The logical date for this run
   - For daily DAG, it's the start of the day
   - Might be different from actual run time

SENSOR CONCEPTS:

1. PythonSensor:
   - Waits for a Python function to return True
   - Useful for custom conditions

2. FileSensor:
   - Waits for a file to appear
   - Useful for file-based workflows

3. Parameters:
   - poke_interval: How often to check (seconds)
   - timeout: How long to wait before failing
   - mode: 'poke' (occupy worker) or 'reschedule' (free worker between checks)

HOW TO TEST:

For Scheduled DAGs (don't enable unless you want them running):
1. These DAGs will run automatically if enabled
2. Check the "Next Run" time in the UI
3. View past runs in the DAG detail page

For Sensor DAG:
1. Enable and manually trigger '06_sensors_example'
2. Watch the sensor task poke every 5 seconds
3. It will succeed when current second is divisible by 10
4. Try modifying the check_condition logic

THINGS TO TRY:
- Change schedule_interval to different cron expressions
- Modify sensor poke_interval and timeout
- Create a sensor that checks for a specific time
- Write a sensor that waits for a file you manually create

CRON FORMAT:
* * * * *
│ │ │ │ │
│ │ │ │ └─── Day of week (0-6, Sunday = 0)
│ │ │ └───── Month (1-12)
│ │ └─────── Day of month (1-31)
│ └───────── Hour (0-23)
└─────────── Minute (0-59)

KEY CONCEPTS:
- Schedule determines automatic DAG runs
- Sensors wait for external conditions
- Use catchup=False for most cases
- execution_date is logical date, not actual time
- Test sensors with manual triggers first
"""
