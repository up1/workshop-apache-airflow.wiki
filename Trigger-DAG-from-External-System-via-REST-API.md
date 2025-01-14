# Trigger DAG from External System via REST API
* [Airflow REST API](https://airflow.apache.org/docs/apache-airflow/stable/stable-rest-api-ref.html)

## 0. DAG file
```
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.decorators import task
from datetime import datetime

dag = DAG(
    'trigger_dag_with_params_v2',
    schedule_interval='@daily', 
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["example"],
    params={
        "param1": "Hello",
        "param2": "Airflow!",
    },
)

task1 = EmptyOperator(task_id='task1', dag=dag)

@task
def task2(**context):
    print(context["params"]["param1"], context["params"]["param2"])

task1 >> task2()
```

## 1. Call from curl
```
$curl --location 'http://localhost:8080/api/v1/dags/trigger_dag_with_params_v2/dagRuns' \
--header 'Content-Type: application/json' \
-u 'airflow:airflow' \
--data '{
    "conf": {
        "param1": "External API",
        "param2": "From postman"
    }
}'
```

## 2. Call from NodeJS

Create project
```
$npm init -y
$npm install -S axios
```

Create file `demo.js`
```
const axios = require('axios');
let data = JSON.stringify({
  "conf": {
    "param1": "External API",
    "param2": "From postman"
  }
});

let config = {
    method: 'post',
    url: 'http://localhost:8080/api/v1/dags/trigger_dag_with_params_v2/dagRuns',
    headers: { 
        'Content-Type': 'application/json',
        'Authorization': 'Basic ' + Buffer.from('airflow:airflow').toString('base64')
    },
    data : data
};

axios.request(config)
.then((response) => {
  console.log(JSON.stringify(response.data));
})
.catch((error) => {
  console.log(error);
});
```

Run code
```
$node demo.js
```

## 3. Postman's Collection
```
{
	"info": {
		"_postman_id": "71eb057f-bab7-4b28-91f9-a7dc91f1cd7f",
		"name": "airflow-api",
		"schema": "https://schema.getpostman.com/json/collection/v2.0.0/collection.json",
		"_exporter_id": "1453931",
		"_collection_link": "https://red-firefly-245852.postman.co/workspace/demo02~cc40cde2-3061-4770-b952-5ef75179acce/collection/1453931-71eb057f-bab7-4b28-91f9-a7dc91f1cd7f?action=share&source=collection_link&creator=1453931"
	},
	"item": [
		{
			"name": "Run Dag",
			"request": {
				"auth": {
					"type": "basic",
					"basic": {
						"password": "airflow",
						"username": "airflow"
					}
				},
				"method": "POST",
				"header": [],
				"body": {
					"mode": "raw",
					"raw": "{\n    \"conf\": {\n        \"param1\": \"External API\",\n        \"param2\": \"From postman\"\n    }\n}",
					"options": {
						"raw": {
							"language": "json"
						}
					}
				},
				"url": "http://localhost:8080/api/v1/dags/trigger_dag_with_params_v2/dagRuns"
			},
			"response": []
		}
	]
}
```
