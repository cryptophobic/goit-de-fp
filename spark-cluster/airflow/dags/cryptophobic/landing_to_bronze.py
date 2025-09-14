# /opt/airflow/dags/cryptophobic/landing_to_bronze.py
import argparse, os, urllib.request
from pyspark.sql import SparkSession

BASE = "https://ftp.goit.study/neoversity"

def download_csv(name: str, dst_csv: str):
    url = f"{BASE}/{name}.csv"
    os.makedirs(os.path.dirname(dst_csv), exist_ok=True)
    urllib.request.urlretrieve(url, dst_csv)

def main(root: str):
    spark = (SparkSession.builder.appName("landing_to_bronze").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    landing = os.path.join(root, "landing")
    bronze  = os.path.join(root, "bronze")
    os.makedirs(landing, exist_ok=True)

    # 1) завантажуємо сирі CSV
    bio_csv   = os.path.join(landing, "athlete_bio.csv")
    res_csv   = os.path.join(landing, "athlete_event_results.csv")
    download_csv("athlete_bio", bio_csv)
    download_csv("athlete_event_results", res_csv)

    # 2) читаємо CSV і пишемо parquet у bronze
    (spark.read.option("header", True).csv(bio_csv)
         .write.mode("overwrite").parquet(os.path.join(bronze, "athlete_bio")))
    (spark.read.option("header", True).csv(res_csv)
         .write.mode("overwrite").parquet(os.path.join(bronze, "athlete_event_results")))

    spark.stop()

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--root", required=True)
    main(p.parse_args().root)
