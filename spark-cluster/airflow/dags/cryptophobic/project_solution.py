# /opt/airflow/dags/cryptophobic/project_solution.py
from airflow import DAG
from airflow.utils.dates import days_ago
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

DL_ROOT = "/opt/bitnami/spark/data/dl"  # спільна для Airflow і Spark volume

default_args = {"owner": "cryptophobic", "retries": 0}

common_kwargs = dict(
    conn_id="spark_default",                          # підкреслення!
    # spark_binary="/opt/spark/bin/spark-submit",
    verbose=True,
    # conf={"spark.master": "spark://spark-master:7077"},
    env_vars={"PATH": "/opt/spark/bin:/usr/local/bin:/usr/bin:/bin"         },
)


with DAG(
    "cryptophobic_batch_datalake",
    start_date=days_ago(1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["batch","datalake"],
) as dag:

    landing_to_bronze = SparkSubmitOperator(
        task_id="landing_to_bronze",
        application="dags/cryptophobic/landing_to_bronze.py",
        application_args=["--root", DL_ROOT],
        **common_kwargs,
    )

    bronze_to_silver = SparkSubmitOperator(
        task_id="bronze_to_silver",
        application="dags/cryptophobic/bronze_to_silver.py",
        application_args=["--root", DL_ROOT],
        **common_kwargs,
    )

    silver_to_gold = SparkSubmitOperator(
        task_id="silver_to_gold",
        application="dags/cryptophobic/silver_to_gold.py",
        application_args=["--root", DL_ROOT],
        **common_kwargs,
    )

    landing_to_bronze >> bronze_to_silver >> silver_to_gold
