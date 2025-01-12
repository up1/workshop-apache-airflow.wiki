## Run every day
* Start date
* End date

```
import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator 
 
with DAG(
    dag_id="demo_daily_schedule",
    schedule="@daily",                
    start_date=datetime(2025, 1, 10),
    end_date=datetime(2025, 1, 15)
):
    bash_task = BashOperator(
        task_id="bash_task",
        bash_command="echo 'Hello World'",
    )

    bash_task
```

## Run every 3 days
```
from airflow import DAG
import pendulum
import datetime
from airflow.operators.bash import BashOperator 
 
with DAG(
    dag_id="03_timedelta",
    schedule=datetime.timedelta(days=3),
    start_date=pendulum.datetime(2025, 1, 1),
    end_date=pendulum.datetime(2025, 1, 10),
):
    bash_task = BashOperator(
        task_id="bash_task",
        bash_command="echo 'Hello World'",
    )

    bash_task
```

## Config [Time zone](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/timezone.html) in file `airflow.cfg`

```
dag = DAG("my_dag", start_date=pendulum.datetime(2024, 1, 1, tz="Asia/Bangkok"))
```