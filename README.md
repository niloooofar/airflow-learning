# Apache Airflow Learning Project

Welcome to your step-by-step Apache Airflow learning journey! This project contains progressive examples to help you master Airflow.

## What is Apache Airflow?

Apache Airflow is an open-source platform for programmatically authoring, scheduling, and monitoring workflows. It allows you to define workflows as code (Python), making them maintainable, versionable, and testable.

## Prerequisites

- Docker and Docker Compose installed
- Basic Python knowledge
- Text editor or IDE

## Quick Start

1. Start Airflow using Docker Compose:
```bash
docker-compose up -d
```

2. Wait for all services to start (about 30-60 seconds)

3. Access Airflow UI:
   - URL: http://localhost:8080
   - Username: `airflow`
   - Password: `airflow`

4. Enable and trigger DAGs from the UI to see them in action!

## Learning Path

### Step 1: Basic DAG (01_basic_dag.py)
**Concepts:** DAG definition, basic structure, default arguments

Learn how to create your first DAG with a simple task. Understand:
- What a DAG is
- How to define default arguments
- Basic task creation
- DAG scheduling basics

### Step 2: Task Dependencies (02_task_dependencies.py)
**Concepts:** Task ordering, multiple tasks, dependency chains

Learn how to create workflows with multiple tasks:
- Creating multiple tasks
- Setting task dependencies with `>>` and `<<` operators
- Parallel vs sequential execution
- Dependency visualization

### Step 3: Different Operators (03_operators.py)
**Concepts:** BashOperator, PythonOperator, task parameters

Explore the most common Airflow operators:
- BashOperator for shell commands
- PythonOperator for Python functions
- Passing parameters to tasks
- Task return values

### Step 4: XComs - Task Communication (04_xcoms.py)
**Concepts:** Data sharing between tasks, XComs

Learn how tasks can share data:
- Pushing data to XComs
- Pulling data from XComs
- Use cases and limitations
- Best practices

### Step 5: Branching and Conditional Logic (05_branching.py)
**Concepts:** BranchPythonOperator, conditional workflows

Create dynamic workflows:
- Conditional task execution
- Branching based on logic
- Different execution paths
- Trigger rules

### Step 6: Scheduling and Sensors (06_scheduling_sensors.py)
**Concepts:** Cron expressions, sensors, intervals

Master scheduling and waiting:
- Schedule intervals
- Cron expressions
- FileSensor and other sensors
- Waiting for external events

### Step 7: TaskFlow API (Modern Approach) (07_taskflow_api.py)
**Concepts:** @task decorator, simplified syntax

Learn the modern way to write DAGs:
- Using the @task decorator
- Automatic XCom handling
- Cleaner, more Pythonic code
- Type hints and dependencies

## Key Airflow Concepts

### DAG (Directed Acyclic Graph)
A workflow definition that contains tasks and their dependencies. It's "directed" (has flow direction) and "acyclic" (no loops).

### Task
A single unit of work in a DAG. Each task is an instance of an Operator.

### Operator
A template for a specific type of task (e.g., BashOperator, PythonOperator).

### Task Instance
A specific run of a task for a particular execution date.

### XCom
Short for "cross-communication" - allows tasks to share small amounts of data.

### Schedule Interval
Defines how often a DAG should run (e.g., daily, hourly, custom cron).

## Airflow CLI Commands

```bash
# List all DAGs
docker-compose exec airflow-webserver airflow dags list

# Trigger a DAG manually
docker-compose exec airflow-webserver airflow dags trigger <dag_id>

# Test a specific task
docker-compose exec airflow-webserver airflow tasks test <dag_id> <task_id> <execution_date>

# View task logs
docker-compose exec airflow-webserver airflow tasks logs <dag_id> <task_id> <execution_date>
```

## Troubleshooting

### DAGs not appearing in UI?
- Check that your DAG file has no syntax errors
- Ensure the file is in the `dags/` folder
- Wait 30-60 seconds for Airflow to scan for new DAGs
- Check logs: `docker-compose logs airflow-scheduler`

### Task failed?
- Click on the task in the UI
- View logs to see error messages
- Common issues: incorrect file paths, missing dependencies

### Reset everything?
```bash
docker-compose down -v
docker-compose up -d
```

## Project Structure

```
airflow-learning/
├── dags/                          # Your DAG files go here
│   ├── 01_basic_dag.py
│   ├── 02_task_dependencies.py
│   ├── 03_operators.py
│   ├── 04_xcoms.py
│   ├── 05_branching.py
│   ├── 06_scheduling_sensors.py
│   └── 07_taskflow_api.py
├── logs/                          # Airflow logs (auto-created)
├── plugins/                       # Custom plugins (optional)
├── docker-compose.yaml            # Airflow setup
└── README.md                      # This file
```

## Next Steps

1. Start with `01_basic_dag.py` and work through each example
2. Read the code comments carefully
3. Modify the examples and see what happens
4. Check the Airflow UI to visualize your workflows
5. Experiment with your own DAGs!

## Resources

- [Official Airflow Documentation](https://airflow.apache.org/docs/)
- [Airflow Best Practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html)
- [Common Operators](https://airflow.apache.org/docs/apache-airflow/stable/operators.html)

Happy Learning! 🚀
