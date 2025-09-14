# Spark 3.3.0|Kafka sink: org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0
# Джерела:
#   - MySQL: olympic_dataset.athlete_bio, athlete_event_results
# Синки:
#   - Kafka: athlete_event_results (raw), athlete_enriched_agg (aggregates)
#   - MySQL: <schema>.athlete_enriched_agg (append)

import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, to_json, struct, current_timestamp, broadcast,
    from_json, to_timestamp, coalesce, avg
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, LongType, BooleanType, DoubleType
)

# -------- CONFIG (замініть/перекиньте в ENV за бажання) --------
JDBC_URL   = os.getenv("JDBC_URL",   "jdbc:mysql://217.61.57.46:3306/olympic_dataset")
JDBC_USER  = os.getenv("JDBC_USER",  "neo_data_admin")
JDBC_PASS  = os.getenv("JDBC_PASS",  "Proyahaxuqithab9oplp")
JDBC_DRV   = "com.mysql.cj.jdbc.Driver"
DB_SCHEMA  = os.getenv("DB_SCHEMA",  "olympic_dataset")  # напр. olympic_dataset або oleksiy

IN_TABLE_BIO    = f"{DB_SCHEMA}.athlete_bio"
IN_TABLE_RESULT = f"{DB_SCHEMA}.athlete_event_results"

TOPIC_RESULTS_IN   = os.getenv("TOPIC_RESULTS_IN",   "cryptophobic_athlete_event_results")
TOPIC_AGG_OUT      = os.getenv("TOPIC_AGG_OUT",      "cryptophobic_athlete_enriched_agg")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "77.81.230.104:9092")
KAFKA_USERNAME  = os.getenv("KAFKA_USERNAME",  "admin")
KAFKA_PASSWORD  = os.getenv("KAFKA_PASSWORD",  "VawEzo1ikLtrA8Ug8THa")
KAFKA_SECURITY  = os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT")
KAFKA_MECH      = os.getenv("KAFKA_SASL_MECHANISM",   "PLAIN")

kafka_opts = {
    "kafka.bootstrap.servers": KAFKA_BOOTSTRAP,
    "kafka.security.protocol": KAFKA_SECURITY,
    "kafka.sasl.mechanism":    KAFKA_MECH,
    "kafka.sasl.jaas.config":
        f"org.apache.kafka.common.security.plain.PlainLoginModule required "
        f"username='{KAFKA_USERNAME}' password='{KAFKA_PASSWORD}';"
}
CHECKPOINT = os.getenv("CHECKPOINT_DIR", "/opt/bitnami/spark/data/checkpoints/ml-agg-01")
import os; os.makedirs(CHECKPOINT, exist_ok=True)
print("CHECKPOINT =", CHECKPOINT)

# -------- SPARK --------
spark = (
    SparkSession.builder
    .appName("Betting-ML-Features-Streaming")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "UTC")

# -------- 1) BIO з MySQL + фільтр валідних height/weight --------
bio_df = (
    spark.read.format("jdbc")
      .option("url", JDBC_URL)
      .option("dbtable", f"{DB_SCHEMA}.athlete_bio")
      .option("user", JDBC_USER)
      .option("password", JDBC_PASS)
      .option("driver", "com.mysql.cj.jdbc.Driver")
      .load()
      .select(
          col("athlete_id").cast("long").alias("athlete_id"),
          col("sex"),
          col("country_noc"),
          col("height").cast(DoubleType()).alias("height"),
          col("weight").cast(DoubleType()).alias("weight"),
      )
)

bio_df = bio_df.where(col("height").isNotNull()) \
               .where(col("weight").isNotNull()) \
               .where(col("height") > 0) \
               .where(col("weight") > 0)

bio_df = broadcast(bio_df)

# -------- 3) Seed: MySQL athlete_event_results -> Kafka (разово) --------
# Виконуйте, коли треба “залити” вхідний топік референсними даними.
def seed_results_to_kafka():
    res_df = (
        spark.read.format("jdbc")
            .option("url", JDBC_URL)
            .option("dbtable", IN_TABLE_RESULT)
            .option("user", JDBC_USER)
            .option("password", JDBC_PASS)
            .option("driver", JDBC_DRV)
            .load()
    )
    payload = res_df.select(to_json(struct(*[col(c) for c in res_df.columns])).alias("value"))
    (payload.write
        .format("kafka")
        .options(**kafka_opts)
        .option("topic", TOPIC_RESULTS_IN)
        .save())

# Розкоментуйте один раз, щоб засіяти топік і одразу закоміть:
if os.getenv("SEED", "0") == "1":
    seed_results_to_kafka()
    spark.stop(); raise SystemExit(0)

# -------- 3) STREAM: читаємо результати з Kafka, парсимо JSON --------
result_schema = StructType([
    StructField("edition",      StringType(), True),
    StructField("edition_id",   IntegerType(), True),
    StructField("country_noc",  StringType(), True),   # не обов'язково, та не завадить
    StructField("sport",        StringType(), True),
    StructField("event",        StringType(), True),
    StructField("result_id",    LongType(),   True),
    StructField("athlete",      StringType(), True),
    StructField("athlete_id",   LongType(),   True),
    StructField("pos",          StringType(), True),
    StructField("medal",        StringType(), True),
    StructField("isTeamSport",  BooleanType(), True),
    StructField("timestamp",    StringType(), True),   # буває у джерелі — ігноруємо
])

raw_kafka = (
    spark.readStream.format("kafka")
        .options(**kafka_opts)
        .option("subscribe", TOPIC_RESULTS_IN)
        .option("startingOffsets", "earliest")
        #.option("startingOffsets", "latest")  # на дебазі можна 'earliest'
        .load()
)

events = (
    raw_kafka
    .select(from_json(col("value").cast("string"), result_schema).alias("js"),
            col("timestamp").alias("kafka_ts"))
    .select(
        col("js.athlete_id").alias("athlete_id"),
        col("js.sport").alias("sport"),
        col("js.medal").alias("medal"),
        # якщо у JSON є власний ts у мікро/мілісекундах — можна спробувати спарсити й coalesce з kafka_ts
        coalesce(
            to_timestamp(col("js.timestamp"), "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"),
            to_timestamp(col("js.timestamp"), "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"),
            to_timestamp(col("js.timestamp"), "yyyy-MM-dd'T'HH:mm:ssXXX"),
            col("kafka_ts")
        ).alias("event_time"),
    )
    .where(col("athlete_id").isNotNull() & col("sport").isNotNull())
)

# -------- 4–5) foreachBatch: join + агрегація + два синки --------
def process_batch(batch_df, batch_id: int):
    if batch_df.rdd.isEmpty():
        return

    # JOIN із біоданими
    joined = (
        batch_df.join(bio_df, on="athlete_id", how="inner")
                .select("sport", "medal", "sex", "country_noc", "height", "weight")
    )

    if joined.rdd.isEmpty():
        return

    agg = (
        joined.groupBy("sport", "medal", "sex", "country_noc")
              .agg(
                  avg("height").alias("avg_height"),
                  avg("weight").alias("avg_weight"),
              )
              .withColumn("timestamp", current_timestamp())
    )

    # ---- (a) Kafka sink: athlete_enriched_agg ----
    kafka_payload = agg.select(
        to_json(struct(
            col("sport"), col("medal"), col("sex"), col("country_noc"),
            col("avg_height"), col("avg_weight"),
            col("timestamp")
        )).alias("value")
    )
    (kafka_payload.write
        .format("kafka")
        .options(**kafka_opts)
        .option("topic", TOPIC_AGG_OUT)
        .save())

    # ---- (b) MySQL sink: <schema>.cryptophobic_athlete_enriched_agg ----
    (agg.write
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", f"{DB_SCHEMA}.cryptophobic_athlete_enriched_agg")
        .option("user", JDBC_USER)
        .option("password", JDBC_PASS)
        .option("driver", JDBC_DRV)
        .mode("append")
        .save())

query = (
    events.writeStream
          .foreachBatch(process_batch)
          .option("checkpointLocation", CHECKPOINT)
          .outputMode("update")   # будь-який, бо foreachBatch ігнорує
          .start()
)

query.awaitTermination()
