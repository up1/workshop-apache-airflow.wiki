# Communication between tasks

## 1. XCom (Cross Communication)

```
from datetime import datetime
import uuid
from airflow import DAG
from airflow.operators.python import PythonOperator

def _called_task_a(**context):
    product_id = str(uuid.uuid4())
    context["task_instance"].xcom_push(key="product_id", value=product_id)
 
def _called_task_b(**context):
    product_id = context["task_instance"].xcom_pull(key="product_id")
    print(product_id)

with DAG(
    dag_id='demo_xcom_v3',
    start_date=datetime(2025, 1, 1),
    schedule_interval='* * * * *',
    catchup=False,
) as dag:

    task_a = PythonOperator(
        task_id="task_a", 
        python_callable=_called_task_a,
    )

    task_b = PythonOperator(
        task_id="task_b",
        python_callable=_called_task_b,
    )
    
    task_a >> task_b
```

## 2 XCom with Taskflow API decorator
```
import uuid
import pendulum
from airflow.decorators import task, dag

@dag( 
    dag_id="demo_dag_decorator_v2",
    start_date=pendulum.today("UTC").add(days=-3),
    schedule="@daily",
)
def taskflow_api_decorator(): 

    @task 
    def task_a():
        product_id = str(uuid.uuid4())
        return product_id

    @task 
    def task_b(product_id: str):
        print(f"Data of product id = {product_id}")

    product_id = task_a()
    task_b(product_id)

taskflow_api_decorator()
```