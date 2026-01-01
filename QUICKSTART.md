# Quick Start Guide

Get started with Apache Airflow in 5 minutes!

## Step 1: Start Airflow

Open terminal in this directory and run:

```bash
docker-compose up -d
```

Wait about 30-60 seconds for services to start.

## Step 2: Access Airflow UI

Open your browser and go to: http://localhost:8080

Login with:
- Username: `airflow`
- Password: `airflow`

## Step 3: Run Your First DAG

1. Find `01_basic_dag` in the DAG list
2. Click the toggle to **unpause** it (left side)
3. Click the **Play button** (▶) to trigger it
4. Click on the DAG name to see details
5. Watch the task turn green (success!)
6. Click on the task square and then "Log" to see output

## Step 4: Explore More DAGs

Work through the examples in order:
1. `01_basic_dag` - Your first DAG
2. `02_task_dependencies` - Multiple tasks working together
3. `03_operators` - Different types of tasks
4. `04_xcoms` - Sharing data between tasks
5. `05_branching` - Conditional workflows
6. `06_scheduling_*` - Automated scheduling (be careful enabling these!)
7. `07_taskflow_*` - Modern way to write DAGs

## Step 5: View Task Logs

1. Click on any green/red task square in the Graph view
2. Click "Log" button
3. See the output from your Python functions

## Common Commands

```bash
# View logs
docker-compose logs -f airflow-scheduler

# Stop Airflow
docker-compose down

# Stop and remove all data (fresh start)
docker-compose down -v

# Restart Airflow
docker-compose restart
```

## Troubleshooting

**DAGs not showing?**
- Wait 30 seconds for Airflow to scan the dags/ folder
- Check `docker-compose logs airflow-scheduler` for errors

**Task failed?**
- Click the red task square
- View logs to see the error
- Fix the code in the dags/ folder
- DAG will auto-reload in 30 seconds

**Need to reset everything?**
```bash
docker-compose down -v
docker-compose up -d
```

## Next Steps

1. Read the code in each DAG file (dags/ folder)
2. Read the comments - they explain everything!
3. Modify the examples and see what happens
4. Create your own DAG following the examples
5. Check out the full README.md for detailed explanations

Happy learning! 🚀
