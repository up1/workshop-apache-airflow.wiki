# Trigger DAG from External System via REST API
* [Airflow REST API](https://airflow.apache.org/docs/apache-airflow/stable/stable-rest-api-ref.html)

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
