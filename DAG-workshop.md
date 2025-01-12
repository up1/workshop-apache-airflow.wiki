# Workshop

## 1. Hello DAG
```
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator


default_args = {
    'owner': 'demo-01',
    'retries': 5,
    'retry_delay': timedelta(minutes=2)
}


with DAG(
    dag_id='hello_dag_v3',
    default_args=default_args,
    description='This is our first dag that we write',
    start_date=datetime(2024, 12, 31),
    schedule_interval='@daily'
) as dag:
    task1 = BashOperator(
        task_id='first_task',
        bash_command="echo hello world, this is the first task!"
    )

    task2 = BashOperator(
        task_id='second_task',
        bash_command="echo hey, I am task2 and will be running after task1!"
    )

    task3 = BashOperator(
        task_id='thrid_task',
        bash_command="echo hey, I am task3 and will be running after task1 at the same time as task2!"
    )

    # Task dependency method 1
    # task1.set_downstream(task2)
    # task1.set_downstream(task3)

    # Task dependency method 2
    # task1 >> task2
    # task1 >> task3

    # Task dependency method 3
    task1 >> [task2, task3]
```

## 2. Simple tasks and dependencies
```
import pendulum
from airflow import DAG
from airflow.operators.empty import EmptyOperator

with DAG(
    dag_id="demo01_v2",
    description="Example with EmptyOperators.",
    start_date=pendulum.today("UTC").add(days=-5),
    schedule="@daily",
):
    fetch_weather_forecast = EmptyOperator(task_id="fetch_weather_forecast")
    fetch_sales_data = EmptyOperator(task_id="fetch_sales_data")
    clean_forecast_data = EmptyOperator(task_id="clean_forecast_data")
    clean_sales_data = EmptyOperator(task_id="clean_sales_data")
    join_datasets = EmptyOperator(task_id="join_datasets")
    train_ml_model = EmptyOperator(task_id="train_ml_model")
    deploy_ml_model = EmptyOperator(task_id="deploy_ml_model")

    # Set dependencies between all tasks
    fetch_weather_forecast >> clean_forecast_data
    fetch_sales_data >> clean_sales_data
    [clean_forecast_data, clean_sales_data] >> join_datasets
    join_datasets >> train_ml_model >> deploy_ml_model
```

## 3. DAG Workshop :: API + Download
* Fetch data from API
  * https://jsonplaceholder.typicode.com/albums
  * Save to json file
* Fetch and download image from API
  * https://jsonplaceholder.typicode.com/albums/1/photos
* Save image to local disk
* Send notification

Example code
```
import json
from airflow import DAG
from airflow.utils import dates
from airflow.operators.bash import BashOperator
from airflow.decorators import task
import requests

dag = DAG(
    dag_id='workshop-01-v16',
    description='First workshop',
    schedule='@hourly',
    start_date=dates.days_ago(1),
)

fetch_albums_to_file = BashOperator(
    task_id="download_albums_to_file",
    bash_command="curl -o /opt/airflow/data/albums.json -L 'https://jsonplaceholder.typicode.com/albums'",
    dag=dag,
)

@task(dag=dag)
def fetch_image_from_file():
    with open('/opt/airflow/data/albums.json') as f:
        albums = json.load(f)
        # slice only 1 album
        albums = albums[:1]
        for album in albums:
            print(f"Downloading for album {album['id']}")
            download_image_from_albums(album['id'])

def download_image_from_albums(album_id) -> str:
    response = requests.get(f'https://jsonplaceholder.typicode.com/albums/{album_id}/photos')
    with open(f'/opt/airflow/data/{album_id}.json', 'w') as f:
        json.dump(response.json(), f)
    return f'/opt/airflow/data/{album_id}.json'

@task(dag=dag)
def download_image(file):
    with open(file) as f:
        images = json.load(f)
        # slice  only 2 images
        images = images[:2]
        for image in images:
            url = image['url']
            image_id = image['id']
            print(f"Downloading image {image_id} from {url}")
            response = requests.get(url)
            with open(f"/opt/airflow/data/images/{image_id}.jpg", 'wb') as f:
                f.write(response.content)


notify = BashOperator(
    task_id="notify",
    bash_command='echo "There are now $(ls /opt/airflow/data/images/ | wc -l) images."',
    dag=dag,
)

# Relationship between tasks
fetch_albums_to_file >> fetch_image_from_file() >> download_image('/opt/airflow/data/1.json') >> notify
    

```
