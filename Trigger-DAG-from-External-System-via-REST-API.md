# Trigger DAG from External System via REST API
* [Airflow REST API](https://airflow.apache.org/docs/apache-airflow/stable/stable-rest-api-ref.html)

## 1. Call from curl
```
$curl --location 'http://localhost:8080/api/v1/dags/trigger_dag_with_params_v2/dagRuns' \
--header 'Content-Type: application/json' \
--header 'Authorization: ••••••' \
--data '{
    "conf": {
        "param1": "External API",
        "param2": "From postman"
    }
}'
```