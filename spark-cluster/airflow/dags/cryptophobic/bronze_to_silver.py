# bronze_to_silver.py
import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, regexp_replace

PATTERN = "[^A-Za-z0-9,\\.\\\"']"   # те саме, що було у вашому re.sub

def clean_all_string_cols(df):
    for c, t in df.dtypes:
        if t == "string":
            df = df.withColumn(c, regexp_replace(col(c), PATTERN, ""))
    return df

def main(root: str):
    spark = (SparkSession.builder
             .appName("bronze_to_silver")
             .getOrCreate())

    # athlete_bio
    bio = spark.read.parquet(f"{root}/bronze/athlete_bio")
    bio = clean_all_string_cols(bio).dropDuplicates()
    bio.write.mode("overwrite").parquet(f"{root}/silver/athlete_bio")

    # athlete_event_results
    ev = spark.read.parquet(f"{root}/bronze/athlete_event_results")
    ev = clean_all_string_cols(ev).dropDuplicates()
    ev.write.mode("overwrite").parquet(f"{root}/silver/athlete_event_results")

    spark.stop()

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--root", required=True)
    main(p.parse_args().root)
