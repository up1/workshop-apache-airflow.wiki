# Installation
* Start Apache Airflow with Docker
  * Local Executor
  * Celery Executor
* Create basic DAG 


## 1. [Standalone](https://airflow.apache.org/docs/apache-airflow/stable/start.html)
* Airflow version 2.10.4
* Database = SQLite
* Python 3.12

Install
```
$pip install "apache-airflow==2.10.4" --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.4/constraints-3.12.txt"
```

Start Airflow in standalone mode
```
$export AIRFLOW_HOME=$(pwd)/demo01
$airflow standalone --port 8080
...
standalone | Airflow is ready
standalone | Login with username: admin  password: wZtFBCgRhxmEKcGS
standalone | Airflow Standalone is for development purposes only.
...
```

Access to Airflow UI
* http://localhost:8080
  * user=admin
* Configuration file
  * airflow.cfg

Start with separate processes
```
$airflow db init
$airflow webserver --port 8080
$airflow scheduler

// Create user with Admin role
$airflow create_user -r Admin -u new_user -e new_user@example.com -f New -l User -p my_password
```

## 2. Install with Docker
* [Local executor](https://github.com/up1/workshop-apache-airflow/tree/main/workshop/basic-local)
* [Celery executor](https://github.com/up1/workshop-apache-airflow/tree/main/workshop/basic-celery)
* Database = PostgreSQL


### Reference websites
* [Airflow Production Deployment](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/production-deployment.html)
* [Provider packages](https://airflow.apache.org/docs/apache-airflow-providers/packages-ref.html)
* [Operators and Hooks](https://airflow.apache.org/docs/apache-airflow-providers/operators-and-hooks-ref/index.html)

