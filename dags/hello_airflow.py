
from datetime import datetime

from airflow.sdk import dag, task


@dag(
    dag_id="hello_airflow",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["test"],
)
def hello_airflow():

    @task
    def test_pipeline():
        print("Data Black Box Airflow is working!")

    test_pipeline()


hello_airflow()
