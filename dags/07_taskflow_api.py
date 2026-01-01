"""
STEP 7: TaskFlow API - The Modern Way

This DAG demonstrates:
- Using @task decorator (Airflow 2.0+)
- Automatic XCom handling
- Cleaner, more Pythonic syntax
- Type hints for better code clarity
- Comparison with traditional approach

TaskFlow API is the recommended way to write new DAGs.
It's cleaner, easier to read, and handles XComs automatically.
"""

from datetime import datetime, timedelta
import random

from airflow.decorators import dag, task
from typing import Any, Dict, List


# =============================================================================
# MODERN APPROACH: TaskFlow API
# =============================================================================

@dag(
    dag_id='07_taskflow_modern',
    description='Modern TaskFlow API approach',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['learning', 'step-7', 'taskflow', 'modern'],
)
def modern_taskflow_dag():
    """
    Define a DAG using the TaskFlow API
    Notice: No explicit DAG object, no PythonOperator
    """

    @task
    def extract_data() -> Dict[str, Any]:
        """
        Extract data from a source
        The return value is automatically pushed to XCom
        """
        print("Extracting data from source...")

        data = {
            'customers': 1500,
            'orders': 3200,
            'revenue': 45000.50,
            'date': str(datetime.now().date())
        }

        print(f"Extracted: {data}")
        return data  # Automatically pushed to XCom!

    @task
    def transform_data(data: Dict[str, Any]) -> Dict[str, Any]:
        """
        Transform the extracted data
        Input parameter automatically pulls from XCom!
        """
        print(f"Transforming data: {data}")

        # Perform some transformations
        transformed = {
            'total_customers': data['customers'],
            'total_orders': data['orders'],
            'average_order_value': data['revenue'] / data['orders'],
            'processed_date': data['date']
        }

        print(f"Transformed: {transformed}")
        return transformed  # Automatically pushed to XCom!

    @task
    def load_data(transformed_data: Dict[str, Any]) -> str:
        """
        Load the transformed data to destination
        """
        print(f"Loading data: {transformed_data}")
        print("Data loaded to database successfully!")

        return f"Loaded {transformed_data['total_orders']} orders"

    @task
    def generate_report(summary: str, data: Dict[str, Any]) -> None:
        """
        Generate a report using multiple inputs
        Can accept multiple parameters from different tasks!
        """
        print("=" * 50)
        print("FINAL REPORT")
        print("=" * 50)
        print(summary)
        print(f"Average Order Value: ${data['average_order_value']:.2f}")
        print(f"Total Customers: {data['total_customers']}")
        print("=" * 50)

    # Define the workflow - much cleaner than traditional!
    # No need for >> operators, just call functions
    raw_data = extract_data()
    transformed = transform_data(raw_data)
    summary = load_data(transformed)
    generate_report(summary, transformed)

# Instantiate the DAG
modern_dag = modern_taskflow_dag()


# =============================================================================
# TASKFLOW WITH MULTIPLE OUTPUTS
# =============================================================================

@dag(
    dag_id='07_taskflow_multiple_outputs',
    description='TaskFlow with multiple return values',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['learning', 'step-7', 'taskflow'],
)
def multiple_outputs_dag():
    """
    Demonstrate returning multiple values from a task
    """

    @task(multiple_outputs=True)
    def process_and_split() -> Dict[str, Any]:
        """
        Process data and return multiple outputs
        Each key in the dict becomes a separate XCom value
        """
        return {
            'sales_data': [100, 200, 150, 300],
            'customer_count': 45,
            'region': 'North America'
        }

    @task
    def analyze_sales(sales: List[int]) -> float:
        """Use only the sales_data"""
        avg = sum(sales) / len(sales)
        print(f"Average sales: {avg}")
        return avg

    @task
    def analyze_customers(count: int, region: str) -> str:
        """Use customer_count and region"""
        print(f"Analyzing {count} customers in {region}")
        return f"{region}: {count} customers"

    # Get the multiple outputs
    outputs = process_and_split()

    # Access individual outputs
    avg_sales = analyze_sales(outputs['sales_data'])
    customer_info = analyze_customers(outputs['customer_count'], outputs['region'])

# Instantiate the DAG
multiple_outputs = multiple_outputs_dag()


# =============================================================================
# TASKFLOW WITH BRANCHING
# =============================================================================

@dag(
    dag_id='07_taskflow_branching',
    description='TaskFlow with conditional logic',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['learning', 'step-7', 'taskflow', 'branching'],
)
def branching_taskflow_dag():
    """
    Branching with TaskFlow API
    """

    @task
    def get_value() -> int:
        """Get a value to check"""
        value = random.randint(1, 100)
        print(f"Generated value: {value}")
        return value

    @task.branch
    def check_value(value: int) -> str:
        """
        Branch based on value
        @task.branch decorator makes this a branching task
        """
        if value > 50:
            return 'high_value'
        else:
            return 'low_value'

    @task
    def high_value() -> None:
        print("Processing HIGH value!")

    @task
    def low_value() -> None:
        print("Processing LOW value!")

    @task(trigger_rule='none_failed_min_one_success')
    def final_task() -> None:
        """Runs after either branch"""
        print("Workflow complete!")

    # Define workflow with branching
    value = get_value()
    branch = check_value(value)

    # Set up branches
    high = high_value()
    low = low_value()
    final = final_task()

    # Define dependencies
    branch >> [high, low] >> final

# Instantiate the DAG
branching_dag = branching_taskflow_dag()


# =============================================================================
# COMPARISON: Traditional vs TaskFlow
# =============================================================================

"""
TRADITIONAL APPROACH:
=====================

from airflow import DAG
from airflow.operators.python import PythonOperator

def extract():
    data = {'value': 100}
    return data

def transform(**context):
    ti = context['ti']
    data = ti.xcom_pull(task_ids='extract')  # Manual XCom pull
    transformed = data['value'] * 2
    return transformed

dag = DAG(...)

extract_task = PythonOperator(
    task_id='extract',
    python_callable=extract,
    dag=dag
)

transform_task = PythonOperator(
    task_id='transform',
    python_callable=transform,
    dag=dag
)

extract_task >> transform_task


TASKFLOW APPROACH:
==================

from airflow.decorators import dag, task

@dag(...)
def my_dag():

    @task
    def extract():
        data = {'value': 100}
        return data  # Automatically pushed to XCom

    @task
    def transform(data):  # Automatically pulled from XCom
        transformed = data['value'] * 2
        return transformed

    # Simple, clean workflow
    data = extract()
    transform(data)

my_dag()

BENEFITS:
- Less boilerplate code
- Automatic XCom handling
- More Pythonic and readable
- Type hints for better IDE support
- Easier to test
"""

# =============================================================================
# TASKFLOW WITH EXTERNAL PYTHON
# =============================================================================

@dag(
    dag_id='07_taskflow_advanced',
    description='Advanced TaskFlow features',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['learning', 'step-7', 'taskflow', 'advanced'],
)
def advanced_taskflow():
    """
    Advanced TaskFlow features
    """

    @task
    def start() -> str:
        print("Starting workflow...")
        return "initialized"

    @task(retries=3, retry_delay=timedelta(minutes=1))
    def task_with_retries(status: str) -> str:
        """
        Task with custom retry settings
        """
        print(f"Status: {status}")
        print("This task will retry 3 times if it fails")
        return "processed"

    @task(task_id="custom_task_id")
    def custom_id_task(data: str) -> str:
        """
        You can still override task_id
        """
        print(f"Processing: {data}")
        return "completed"

    @task
    def finish(result: str) -> None:
        print(f"Workflow finished with result: {result}")

    # Build the workflow
    status = start()
    processed = task_with_retries(status)
    result = custom_id_task(processed)
    finish(result)

# Instantiate the DAG
advanced = advanced_taskflow()

"""
HOW TO RUN:
1. Enable any of these DAGs in the UI
2. Trigger manually
3. Notice how clean the code is compared to traditional DAGs
4. Check Graph view - still visualizes the same way
5. XComs are still used, but handled automatically

THINGS TO TRY:
- Modify the data transformations
- Add your own tasks to the workflow
- Try chaining more tasks together
- Experiment with multiple_outputs
- Add type hints to see IDE autocomplete

KEY CONCEPTS:
- @dag decorator defines the DAG
- @task decorator defines tasks
- Return values automatically go to XCom
- Function parameters automatically pull from XCom
- Much cleaner than traditional PythonOperator
- @task.branch for conditional logic
- multiple_outputs=True for dict outputs

BEST PRACTICES:
✅ Use TaskFlow API for new DAGs
✅ Add type hints for clarity
✅ Keep task functions focused and simple
✅ Use multiple_outputs for complex returns
✅ Traditional operators still work alongside TaskFlow

WHEN TO USE TRADITIONAL:
- Working with non-Python operators (Bash, SQL, etc.)
- Maintaining existing legacy DAGs
- Specific operator features not in TaskFlow

This is the modern, recommended way to write Airflow DAGs!
"""
