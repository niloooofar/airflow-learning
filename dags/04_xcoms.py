"""
STEP 4: XComs - Cross-Communication Between Tasks

This DAG demonstrates:
- How to share data between tasks using XComs
- Pushing values to XComs
- Pulling values from XComs
- Using task instance (ti) to access XComs
- XCom limitations and best practices

XComs (Cross-Communications) allow tasks to exchange small amounts of data.
They're stored in Airflow's metadata database.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator


def generate_random_number(**context):
    """
    Generate a random number and push it to XCom
    Return value is automatically pushed to XCom
    """
    import random
    number = random.randint(1, 100)
    print(f"Generated random number: {number}")

    # Method 1: Return value (automatically pushed to XCom with key 'return_value')
    return number


def push_multiple_values(**context):
    """
    Push multiple values to XComs explicitly
    """
    # Access the task instance
    ti = context['ti']

    # Method 2: Explicitly push to XCom with custom keys
    ti.xcom_push(key='username', value='john_doe')
    ti.xcom_push(key='email', value='john@example.com')
    ti.xcom_push(key='score', value=95)

    print("Pushed multiple values to XCom:")
    print("- username: john_doe")
    print("- email: john@example.com")
    print("- score: 95")


def pull_and_use_values(**context):
    """
    Pull values from XComs and use them
    """
    ti = context['ti']

    # Pull the random number from the first task
    # By default, pulls the return_value from the specified task
    random_num = ti.xcom_pull(task_ids='generate_number')
    print(f"Retrieved random number: {random_num}")

    # Pull specific keys from the second task
    username = ti.xcom_pull(task_ids='push_values', key='username')
    email = ti.xcom_pull(task_ids='push_values', key='email')
    score = ti.xcom_pull(task_ids='push_values', key='score')

    print(f"\nRetrieved user data:")
    print(f"Username: {username}")
    print(f"Email: {email}")
    print(f"Score: {score}")

    # Use the values in some calculation
    final_score = score + random_num
    print(f"\nFinal score (score + random): {final_score}")

    return final_score


def process_data(**context):
    """
    Pull values from XCom and do complex processing
    """
    ti = context['ti']

    # Pull from previous task
    final_score = ti.xcom_pull(task_ids='calculate_result')

    # Pull from multiple tasks
    random_num = ti.xcom_pull(task_ids='generate_number')

    print(f"Processing data...")
    print(f"Random Number: {random_num}")
    print(f"Final Score: {final_score}")

    if final_score > 100:
        result = "HIGH SCORE!"
    else:
        result = "Normal score"

    print(f"Result: {result}")
    return result


def demonstrate_list_xcom(**context):
    """
    Show that you can push/pull lists and dictionaries
    """
    ti = context['ti']

    # Push a list
    data_list = [1, 2, 3, 4, 5]
    ti.xcom_push(key='my_list', value=data_list)

    # Push a dictionary
    data_dict = {
        'name': 'Alice',
        'scores': [85, 90, 95],
        'passed': True
    }
    ti.xcom_push(key='my_dict', value=data_dict)

    print("Pushed list:", data_list)
    print("Pushed dict:", data_dict)


def retrieve_list_xcom(**context):
    """
    Retrieve and use list/dict from XCom
    """
    ti = context['ti']

    # Pull the list
    my_list = ti.xcom_pull(task_ids='push_collections', key='my_list')
    print("Retrieved list:", my_list)
    print("Sum of list:", sum(my_list))

    # Pull the dictionary
    my_dict = ti.xcom_pull(task_ids='push_collections', key='my_dict')
    print("\nRetrieved dict:", my_dict)
    print("Name:", my_dict['name'])
    print("Average score:", sum(my_dict['scores']) / len(my_dict['scores']))


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    dag_id='04_xcoms',
    default_args=default_args,
    description='Learning XComs for task communication',
    schedule_interval=None,
    catchup=False,
    tags=['learning', 'step-4', 'xcoms'],
)

# Create tasks
task1 = PythonOperator(
    task_id='generate_number',
    python_callable=generate_random_number,
    dag=dag,
)

task2 = PythonOperator(
    task_id='push_values',
    python_callable=push_multiple_values,
    dag=dag,
)

task3 = PythonOperator(
    task_id='calculate_result',
    python_callable=pull_and_use_values,
    dag=dag,
)

task4 = PythonOperator(
    task_id='process_final_data',
    python_callable=process_data,
    dag=dag,
)

task5 = PythonOperator(
    task_id='push_collections',
    python_callable=demonstrate_list_xcom,
    dag=dag,
)

task6 = PythonOperator(
    task_id='pull_collections',
    python_callable=retrieve_list_xcom,
    dag=dag,
)

# Define workflow
# First branch: number generation and calculation
task1 >> task2 >> task3 >> task4

# Second branch: collection examples
task5 >> task6

"""
WORKFLOW:

generate_number → push_values → calculate_result → process_final_data

push_collections → pull_collections

HOW TO RUN:
1. Enable and trigger this DAG
2. View the logs for each task
3. See how data flows from one task to another
4. Check the XCom view in Airflow UI (Admin → XComs)

VIEWING XCOMs IN UI:
1. Go to Admin → XComs in the top menu
2. Search for this DAG's execution
3. See all the key-value pairs stored

THINGS TO TRY:
- Run the DAG multiple times and see different random numbers
- Check the XCom admin page to see stored values
- Try pushing/pulling your own custom data
- Modify the calculations to use different XCom values

XCOM BEST PRACTICES:
- ✅ Use for small data (KB, not MB)
- ✅ Use for metadata, IDs, small results
- ✅ Use for passing configuration between tasks
- ❌ Don't use for large datasets
- ❌ Don't use for files (use file storage instead)
- ❌ Don't use as a general database

KEY CONCEPTS:
- Return values are automatically pushed to XCom
- Use ti.xcom_pull() to retrieve values
- Use ti.xcom_push() to explicitly push with custom keys
- XComs are stored in Airflow's metadata database
- XComs are scoped to a DAG run (execution_date)
"""
