# Working with Google Sheets

## 1. Enable API in Google Cloud Console
* Google Drive API
* Google Sheets API

## 2. Manage Service Account for Google Sheets API
* Generate JSON Keyfile
* Copy email and shared in Google Spreadsheet file

## 3. Airflow UI :: Create connection to Google Cloud
* Connection Id=google_conn_id
* Connection Type=Google Cloud
* Project Id = <your project id>
* Keyfile JSON
* Scopes=`https://www.googleapis.com/auth/drive`

## 4. Custom Dockerfile for Airflow
* [gspread library](https://docs.gspread.org/en/v6.1.3/)

Dockerfile
```
FROM apache/airflow:2.10.4
USER airflow
RUN pip install gspread
```

Try to build and use this Docker's image

## 5. Create DAG file
* Write and Read data
* Create Google Sheet
  * file name = tasks-list-2025
  * 2 columns
    * Tasks
    * Created date

```
from airflow import DAG
from airflow.providers.google.common.hooks.base_google import GoogleBaseHook
import pandas as pd
from pendulum import now
import gspread
from datetime import datetime


with DAG(
    dag_id="save_data_to_spreadsheet_v1",
    start_date=datetime.now(),
    schedule_interval="@daily",
) as dag:

    @dag.task
    def data_to_spreadsheet_task():
        data = {
            "tasks": ["task 01", "task 02", "task 03"],
            "date": ["2025-01-01", "2025-01-02", "2025-01-03"],
        }

        df = pd.DataFrame(data)

        # Hook to Google Sheets in order to get connection from Airflow
        hook = GoogleBaseHook(gcp_conn_id="google_conn_id")
        credentials = hook.get_credentials()
        google_credentials = gspread.Client(auth=credentials)

        # Reading a spreadsheet by its title
        sheet = google_credentials.open("tasks-list-2025")

        # Defining the worksheet to manipulate
        worksheet = sheet.worksheet("tasks")

        # Sending data from df to the worksheet and appending it
        worksheet.append_rows(df.values.tolist())

    @dag.task
    def read_spreadsheet_task():
        hook = GoogleBaseHook(gcp_conn_id="google_conn_id")
        credentials = hook.get_credentials()
        google_credentials = gspread.Client(auth=credentials)

        # Reading a spreadsheet by its title
        sheet = google_credentials.open("tasks-list-2025")

        # Defining the worksheet to manipulate
        worksheet = sheet.worksheet("tasks")

        # Reading data from the worksheet
        data = worksheet.get_all_values()
        print(data)

    data_to_spreadsheet_task() >> read_spreadsheet_task()
```


### Reference
* [Airflow google cloud](https://airflow.apache.org/docs/apache-airflow-providers-google/stable/connections/gcp.html)
* https://medium.com/@camila-marquess/gspread-in-airflow-3728abe4b617