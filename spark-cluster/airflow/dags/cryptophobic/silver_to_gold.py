#!/usr/bin/env python3
import os, argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import (col, regexp_replace, when, avg,
                                   current_timestamp)
from pyspark.sql.types import DoubleType, LongType

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", default=os.getenv("DATA_LAKE_ROOT", "/opt/bitnami/spark/data/lake"))
    parser.add_argument("--gold_name", default="athlete_enriched_agg")
    args = parser.parse_args()

    spark = (SparkSession.builder.appName("silver_to_gold").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    bio  = spark.read.parquet(f"{args.root}/silver/athlete_bio") \
        .select(
            col("athlete_id").cast(LongType()).alias("athlete_id"),
            col("sex"), col("country_noc"),
            # normalize commas to dots, cast to double
            when(regexp_replace(col("height"), ",", ".").rlike(r"^\d+(\.\d+)?$"),
                 regexp_replace(col("height"), ",", ".").cast(DoubleType())).alias("height"),
            when(regexp_replace(col("weight"), ",", ".").rlike(r"^\d+(\.\d+)?$"),
                 regexp_replace(col("weight"), ",", ".").cast(DoubleType())).alias("weight"),
        ) \
        .where(col("height").isNotNull() & col("weight").isNotNull() &
               (col("height") > 0) & (col("weight") > 0))

    res  = spark.read.parquet(f"{args.root}/silver/athlete_event_results") \
        .select(
            col("athlete_id").cast(LongType()).alias("athlete_id"),
            col("sport"), col("medal")
        ).where(col("athlete_id").isNotNull() & col("sport").isNotNull())

    joined = res.join(bio, on="athlete_id", how="inner") \
                .select("sport","medal","sex","country_noc","height","weight")

    agg = joined.groupBy("sport","medal","sex","country_noc") \
                .agg(avg("height").alias("avg_height"),
                     avg("weight").alias("avg_weight")) \
                .withColumn("timestamp", current_timestamp())

    out_dir = f"{args.root}/gold/{args.gold_name}"
    agg.write.mode("overwrite").parquet(out_dir)
    print(f"[gold] wrote -> {out_dir}")

    spark.stop()

if __name__ == "__main__":
    main()
