# Частина 1. Building an End-to-End Streaming Pipeline

## 1. Зчитати дані фізичних показників атлетів за допомогою Spark з MySQL таблиці olympic_dataset.athlete_bio (база даних і Credentials до неї вам будуть надані).

```aiignore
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
```

## 2. Відфільтрувати дані, де показники зросту та ваги є порожніми або не є числами. Можна це зробити на будь-якому етапі вашої програми.
```
bio_df = bio_df.where(col("height").isNotNull()) \
               .where(col("weight").isNotNull()) \
               .where(col("height") > 0) \
               .where(col("weight") > 0)

bio_df = broadcast(bio_df)

```
## 3. Зчитати дані з mysql таблиці athlete_event_results і записати в кафка топік athlete_event_results. Зчитати дані з результатами змагань з Kafka-топіку athlete_event_results. Дані з json-формату необхідно перевести в dataframe-формат, де кожне поле json є окремою колонкою.

```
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

```

## 4. Об’єднати дані з результатами змагань з Kafka-топіку з біологічними даними з MySQL таблиці за допомогою ключа athlete_id.
```
      .load()
      .select(
          col("athlete_id").cast("long").alias("athlete_id"),
```

## 5. Знайти середній зріст і вагу атлетів індивідуально для кожного виду спорту, типу медалі або її відсутності, статі, країни (country_noc). Додайте також timestamp, коли розрахунки були зроблені.
## 6. Зробіть стрим даних (за допомогою функції forEachBatch) у:

Все зроблено, див. скріншоти та сирцевий код.


<a href="spark-cluster/airflow/kafka.png">
  <img src="spark-cluster/airflow/kafka.png" width="300" />
</a>



<a href="spark-cluster/airflow/table.png">
  <img src="spark-cluster/airflow/table.png" width="300" />
</a>



# Частина 2. Building an End-to-End Batch Data Lake

> Проєкт: **cryptophobic_batch_datalake**  
> Технології: **Docker Compose, Airflow 2.9.3, Spark 3.3.0 (standalone), Python 3.11, Postgres (Airflow DB)**  
> Дані: `athlete_bio.csv`, `athlete_event_results.csv` → **landing → bronze → silver → gold**

---

## 1) Що було виконано

- **Локальний кластер**: `spark-master`, `spark-worker-1`, `airflow-webserver`, `airflow-scheduler`, `postgres`.
- **Кастомний образ Airflow** з попередньо встановленим Spark **/opt/spark** і правильним `PATH` (щоб використовувався `/opt/spark/bin/spark-submit`, а не pip-овий).
- **DAG з трьома Spark-jobs**:
  1. `landing_to_bronze`: качає CSV з FTP → зберігає як Parquet у *bronze*.
  2. `bronze_to_silver`: чистить текстові колонки й дедуплікує → *silver*.
  3. `silver_to_gold`: join + агрегації/перетворення → *gold*.
- **Сховище** (volume): `/opt/bitnami/spark/data/dl/{landing,bronze,silver,gold}`.

---

## 2) Архітектура пайплайна

```
FTP (CSV)
   │
   ▼  landing_to_bronze
landing/athlete_*.csv
   │                Spark (read.csv → write.parquet)
   ▼
bronze/athlete_*.parquet
   │
   ▼  bronze_to_silver
silver/athlete_*.parquet   (regexp_replace в усіх string-колонках + dropDuplicates)
   │
   ▼  silver_to_gold
gold/athlete_enriched_agg.parquet (join + cast чисел + групові метрики)
```

---

## 3) Ключові налаштування та інфраструктура

### Docker (спрощено)
- **Airflow Postgres**: зберігає метадані.
- **Airflow Webserver & Scheduler**: використовують *LocalExecutor*.
- **Spark master/worker**: standalone кластер.
- **Volumes**:
  - `/opt/airflow/dags` → ваші DAG-и та скрипти.
  - `/opt/bitnami/spark/data` → lake (`/dl` всередині).

### Важливі env
- `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://airflow:airflow@postgres/airflow`
- `AIRFLOW__CORE__FERNET_KEY` — валідний ключ.
- `AIRFLOW__WEBSERVER__SECRET_KEY` — UUID/секрет.

### Airflow Connection `spark_default`
- **Conn Type**: Spark  
- **Host**: `spark://spark-master:7077`  ← (без дублю `spark://spark://`)  
- **Extra (JSON)**:
  ```json
  {
    "deploy-mode": "client",
    "spark-binary": "/opt/spark/bin/spark-submit"
  }
  ```
- Так ми усунули:
  - дефолт до `yarn`,
  - неправильний шлях до `spark-submit`,
  - та помилку зі схемою у host.

---

## 4) Зламане → Полагоджене (основні нюанси)

1. **Порт 8080 зайнятий** → пересунули webserver на інший порт (напр. 8082).  
2. **`airflow: command not found`** при старті — добудували образ з Airflow & залежностями (`psycopg2` тощо).  
3. **База не ініціалізувалася** — підняли `postgres`, перевірили network, виконали `airflow db init` (через `airflow-init`).  
4. **PATH / spark-submit** — гарантовано використовуємо **/opt/spark/bin/spark-submit** (а не `/usr/local/bin/spark-submit` з pip).  
5. **`spark://spark://...` у Connection** — виправили на **`spark://spark-master:7077`**.  
6. **UDF падав з `IndexError: tuple index out of range`** (Spark 3.3.0 + Py 3.11 + cloudpickle):  
   замінили Python UDF на **Spark SQL вирази (`regexp_replace`)** — JVM-виконання, стабільно.

---

## 5) Скрипти (уривки)

### 5.1 `landing_to_bronze.py` (CSV → Parquet)

```python
import argparse, requests
from pyspark.sql import SparkSession

def download_data(local_file_path):
    url = "https://ftp.goit.study/neoversity/"
    r = requests.get(url + local_file_path + ".csv")
    if r.status_code != 200:
        raise SystemExit(f"Download failed: {r.status_code}")
    with open(local_file_path + ".csv", "wb") as f:
        f.write(r.content)

def main(root: str):
    spark = SparkSession.builder.appName("landing_to_bronze").getOrCreate()
    # 1) качаємо CSV у landing
    for name in ["athlete_bio", "athlete_event_results"]:
        path = f"{root}/landing/{name}"
        download_data(path)                      # створює {path}.csv
        df = spark.read.option("header", True).csv(path + ".csv")
        df.write.mode("overwrite").parquet(f"{root}/bronze/{name}")
    spark.stop()

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--root", required=True)
    main(p.parse_args().root)
```

### 5.2 `bronze_to_silver.py` (чистка + дедуплікація, **без UDF**)

```python
import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, regexp_replace

PATTERN = r"[^A-Za-z0-9,\.\"']"

def cleanse(df):
    for c, t in df.dtypes:
        if t == "string":
            df = df.withColumn(c, regexp_replace(col(c), PATTERN, ""))
    return df.dropDuplicates()

def main(root: str):
    spark = SparkSession.builder.appName("bronze_to_silver").getOrCreate()

    bio = spark.read.parquet(f"{root}/bronze/athlete_bio")
    bio = cleanse(bio)
    bio.write.mode("overwrite").parquet(f"{root}/silver/athlete_bio")

    ev = spark.read.parquet(f"{root}/bronze/athlete_event_results")
    ev = cleanse(ev)
    ev.write.mode("overwrite").parquet(f"{root}/silver/athlete_event_results")

    spark.stop()

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--root", required=True)
    main(p.parse_args().root)
```

### 5.3 `silver_to_gold.py` (join + метрики)

```python
import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg

def main(root: str):
    spark = SparkSession.builder.appName("silver_to_gold").getOrCreate()

    bio = spark.read.parquet(f"{root}/silver/athlete_bio")
    ev  = spark.read.parquet(f"{root}/silver/athlete_event_results")

    # приклад: приведення висоти/ваги до числового типу
    bio = (bio
           .withColumn("height", col("height").cast("double"))
           .withColumn("weight", col("weight").cast("double")))

    # join за ключем (підстав свій, якщо інший)
    df = ev.join(bio, on="athlete_id", how="left")

    agg = (df.groupBy("sport", "medal", "sex", "country_noc")
             .agg(avg("height").alias("avg_height"),
                  avg("weight").alias("avg_weight")))

    agg.write.mode("overwrite").parquet(f"{root}/gold/athlete_enriched_agg")
    spark.stop()

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--root", required=True)
    main(p.parse_args().root)
```

### 5.4 `project_solution.py` (DAG)

```python
from datetime import datetime
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

ROOT = "/opt/bitnami/spark/data/dl"

default_args = {"owner": "airflow", "retries": 0}
with DAG(
    dag_id="cryptophobic_batch_datalake",
    start_date=datetime(2025, 9, 14),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["batch", "spark"],
) as dag:

    common = dict(
        conn_id="spark_default",
        conf={"spark.master": "spark://spark-master:7077"},
        env_vars={"SPARK_PRINT_LAUNCH_COMMAND": "1"},
        verbose=True,
    )

    landing_to_bronze = SparkSubmitOperator(
        task_id="landing_to_bronze",
        application="dags/cryptophobic/landing_to_bronze.py",
        application_args=["--root", ROOT],
        **common,
    )

    bronze_to_silver = SparkSubmitOperator(
        task_id="bronze_to_silver",
        application="dags/cryptophobic/bronze_to_silver.py",
        application_args=["--root", ROOT],
        **common,
    )

    silver_to_gold = SparkSubmitOperator(
        task_id="silver_to_gold",
        application="dags/cryptophobic/silver_to_gold.py",
        application_args=["--root", ROOT],
        **common,
    )

    landing_to_bronze >> bronze_to_silver >> silver_to_gold
```

---

## 6) Як запускати / перевіряти

```bash
# 1) підняти сервіс
docker compose -f airflow/docker-compose.airflow.yml up -d postgres airflow-webserver airflow-scheduler

# 2) перевірити web UI (порт, який ви виставили, напр. 8082)
open http://localhost:8082

# 3) Переконатися, що є connection spark_default:
airflow connections get spark_default -o json

# 4) Запустити DAG вручну з UI або:
airflow dags trigger cryptophobic_batch_datalake

# 5) Перевірити артефакти:
docker exec -it spark-master bash -lc \
 'find /opt/bitnami/spark/data/dl -maxdepth 2 -type d | sort'
```

Очікувані папки:
```
.../dl/landing/*.csv
.../dl/bronze/athlete_bio, athlete_event_results
.../dl/silver/athlete_bio, athlete_event_results
.../dl/gold/athlete_enriched_agg
```

---

## 7) Результати

1. **Інфраструктура запущена** (контейнери у Docker Desktop / `docker compose ps`):  

```aiignore
docker compose -f docker-compose.airflow.yml ps
NAME                          IMAGE                       COMMAND                  SERVICE             CREATED          STATUS          PORTS
airflow-airflow-scheduler-1   airflow-spark:2.9.3-3.3.0   "/usr/bin/dumb-init …"   airflow-scheduler   54 minutes ago   Up 54 minutes   8080/tcp
airflow-airflow-webserver-1   airflow-spark:2.9.3-3.3.0   "/usr/bin/dumb-init …"   airflow-webserver   54 minutes ago   Up 54 minutes   0.0.0.0:8082->8080/tcp, [::]:8082->8080/tcp
airflow-postgres-1            postgres:14                 "docker-entrypoint.s…"   postgres            3 hours ago      Up 3 hours      5432/tcp
```

3. **Успішний прогін DAG (Graph view)** — усі три таски зелені:  

<a href="spark-cluster/airflow/landing_to_bronze_log.png">
  <img src="spark-cluster/airflow/landing_to_bronze_log.png" width="300" />
</a>

<a href="spark-cluster/airflow/landing_to_bronze_gist.png">
  <img src="spark-cluster/airflow/landing_to_bronze_gist.png" width="300" />
</a>

<a href="spark-cluster/airflow/bronze_to_silver_log.png">
  <img src="spark-cluster/airflow/bronze_to_silver_log.png" width="300" />
</a>

<a href="spark-cluster/airflow/bronze_to_silver_gist.png">
  <img src="spark-cluster/airflow/landing_to_bronze_log.png" width="300" />
</a>

<a href="spark-cluster/airflow/silver_to_gold_log.png">
  <img src="spark-cluster/airflow/silver_to_gold_log.png" width="300" />
</a>

<a href="spark-cluster/airflow/silver_to_gold_gist.png">
  <img src="spark-cluster/airflow/silver_to_gold_gist.png" width="300" />
</a>

---

## 8) Lessons learned / Типові граблі

- **Spark master URL** має містити схему: `spark://spark-master:7077`.  
- **Не змішувати** pip-овий `spark-submit` і tarball Spark: завжди вказуй шлях `/opt/spark/bin/spark-submit`.  
- **UDF + Py 3.11 + Spark 3.3.0** може падати на `cloudpickle` → краще **вбудовані функції** (`regexp_replace`, `expr`, `sql`).  
- **Network у Compose**: усі сервісні імена (`postgres`, `spark-master`) мають бути в одній мережі.  
- **Airflow DB**: без `airflow db init/migrate` scheduler валиться з вимогою ініціалізації.

---

## 9) Ідеї для продовження

- Використати **S3/GCS/MinIO** замість локального диску (`dl`).
- Додати **валидатор схеми** (Great Expectations) перед silver/gold.
- Підняти Spark до **3.5.x** (краща сумісність з Py 3.11).
- Інтегрувати **alerting** у разі failed тасків (Slack/Email).
- Додати **partitioning** у Parquet (наприклад, за `sport`, `year`) для швидших читань.

---