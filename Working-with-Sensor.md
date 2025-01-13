# Working with [Sensor](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/sensors.html)
* Sensors are a special type of Operator that are designed to do exactly one thing - wait for something to occur.

## Example with PostgreSQL Sensor

### 1. Create first DAG file `demo-sql-sensor.py`
```
from airflow.decorators import task, dag
from airflow.sensors.sql import SqlSensor

from typing import Dict
from datetime import datetime

def _success_criteria(record):
    return record

def _failure_criteria(record):
    return True if not record else False

@dag(dag_id='partner_v4',
     description='DAG in charge of processing partner data',
     start_date=datetime(2025, 1, 1), 
     schedule_interval='@daily',
     catchup=False)

def partner():
    waiting_for_partner = SqlSensor(
        task_id='waiting_for_partner',
        conn_id='postgres',
        sql='sql/check.sql',
        parameters={
            'name': 'partner_a'
        },
        success=_success_criteria,
        failure=_failure_criteria,
        fail_on_empty=False,
        poke_interval=20, # check every 20 seconds
        mode='reschedule',
        timeout=60 * 5
    )
    
    @task
    def validation() -> Dict[str, str]:
        return {'partner_name': 'partner_a', 'partner_validation': True}
    
    @task
    def storing(**context):
        context = context['task_instance']
        partner_name = context.xcom_pull(task_ids='validation')['partner_name']
        partner_validation = context.xcom_pull(task_ids='validation')['partner_validation']
        print(f"Storing partner {partner_name} with validation {partner_validation}")
        
    
    waiting_for_partner >> validation() >> storing()
    
dag = partner()
```

### 2. Create connection in Airflow UI
* conn_id='postgres' ?
* Go to menu `Admin -> Connection`
  * Connection id = postgres
  * Connection Type = Postgres
  * Host = postgres
  * Database = airflow
  * User = airflow
  * Password = airflow
  * Port = 5432

### 3. Create file `sql/check.sql`
```
SELECT processed FROM partners WHERE name=%(name)s AND execution_date='{{ ds }}'
```

### 4. Create second DAG file to create and insert data for test

File `demo-sql-insert.py`
```
from airflow.decorators import task, dag
from airflow.providers.postgres.operators.postgres import PostgresOperator
from datetime import datetime


@dag(dag_id='partner_insert',
     description='Insert partner data to database',
     start_date=datetime(2025, 1, 1), 
     schedule_interval='@daily')

def initial_data():
    drop_table = PostgresOperator(
        task_id='drop_table',
        sql='sql/drop_table.sql',
        postgres_conn_id='postgres'
    )
    create_table = PostgresOperator(
        task_id='create_table',
        sql='sql/create_table.sql',
        postgres_conn_id='postgres'
    )

    insert_data = PostgresOperator(
        task_id='insert_data',
        sql='sql/insert_data.sql',
        postgres_conn_id='postgres'
    )

    drop_table >> create_table >> insert_data
    
dag = initial_data()
```

### 4. Create files 
File `sql/create_table.sql`
```
CREATE TABLE IF NOT EXISTS partners (
    name TEXT,
    execution_date DATE,
    description TEXT,
    processed BOOLEAN,
    PRIMARY KEY(name, execution_date)
);
```

File `sql/drop_table.sql`
```
DROP TABLE IF EXISTS partners;
```

File `sql/insert_data.sql.sql`
```
INSERT INTO partners (name, execution_date, description, processed) VALUES ('partner_a', now()::date-1, 'Data from partner A', true);
```