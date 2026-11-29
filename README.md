# GoIT Data Engineering — фінальний проєкт

Проєкт виконується повністю локально в Docker-контейнерах: MySQL, Kafka, Spark (master + worker) та Airflow.

## Структура

```
docker-compose.yml        # усі сервіси
docker/spark/Dockerfile   # Spark 3.5.5 + Kafka-конектор + MySQL JDBC драйвер
docker/airflow/Dockerfile # Airflow 2.10.5 + Java + PySpark (для SparkSubmitOperator)
.env.example              # шаблон налаштувань (паролі задаються в .env)
part1/                    # Частина 1: End-to-End Streaming Pipeline
dags/                     # Частина 2: DAG для Airflow
screenshots/              # скриншоти результатів
```

## Запуск

Потрібен Docker Desktop (8 ГБ RAM для Docker).

```bash
cp .env.example .env      # і задати свої паролі
docker compose up -d --build
```

| Сервіс | Адреса |
|---|---|
| Airflow UI | http://localhost:8080 (логін/пароль з `.env`) |
| Spark master UI | http://localhost:8081 |
| MySQL | `localhost:3306`, база `olympic_dataset` |
| Kafka | `kafka:9092` всередині Docker, `localhost:9094` з хоста |

## Частина 1: End-to-End Streaming Pipeline

Етапи завдання позначені коментарями `# Етап N` у [part1/streaming_pipeline.py](part1/streaming_pipeline.py)
та [part1/produce_events_to_kafka.py](part1/produce_events_to_kafka.py).

```bash
# 0. Завантажити CSV курсу в MySQL olympic_dataset (athlete_bio, athlete_event_results)
docker compose exec spark-master spark-submit --master spark://spark-master:7077 /opt/project/part1/load_mysql.py

# Створити топіки athlete_event_results (вхідний) та athlete_enriched_agg (вихідний)
docker compose exec -w /opt/project/part1 spark-master python3 create_topics.py

# Етап 3: MySQL athlete_event_results -> Kafka-топік athlete_event_results
docker compose exec spark-master spark-submit --master spark://spark-master:7077 /opt/project/part1/produce_events_to_kafka.py

# Етапи 1-6: стримінговий пайплайн (працює, доки не зупинити Ctrl+C)
docker compose exec spark-master spark-submit --master spark://spark-master:7077 /opt/project/part1/streaming_pipeline.py
```

Перевірка результату:

```bash
# Етап 6.а): дані з вихідного Kafka-топіку
docker compose exec -w /opt/project/part1 spark-master python3 consume_output_topic.py 20

# Етап 6.b): дані в MySQL
docker compose exec mysql sh -c 'mysql -u"$MYSQL_USER" -p"$MYSQL_PASSWORD" olympic_dataset \
  -e "SELECT * FROM athlete_enriched_agg LIMIT 20;"'
```

Щоб запустити стрим з нуля, видаліть папку `checkpoint/` і таблицю `athlete_enriched_agg`.

### Скриншоти (частина 1)

- Дані з вихідного Kafka-топіку: [screenshots/part1_kafka_topic.png](screenshots/part1_kafka_topic.png)
- Дані в базі MySQL: [screenshots/part1_mysql.png](screenshots/part1_mysql.png)

## Частина 2: Building an End-to-End Batch Data Lake

Файли в папці [dags/](dags/):

| Файл | Що робить |
|---|---|
| [landing_to_bronze.py](dags/landing_to_bronze.py) | завантажує csv з ftp-сервера в `datalake/landing`, зберігає в parquet у `datalake/bronze/{table}` |
| [bronze_to_silver.py](dags/bronze_to_silver.py) | чистка тексту в усіх текстових колонках (UDF), дедублікація, запис у `datalake/silver/{table}` |
| [silver_to_gold.py](dags/silver_to_gold.py) | join за `athlete_id`, середні зріст і вага по `sport, medal, sex, country_noc` + `timestamp`, запис у `datalake/gold/avg_stats` |
| [project_solution.py](dags/project_solution.py) | DAG `ruslana_fp_batch_datalake`: три `SparkSubmitOperator` послідовно |

Airflow має підключення `spark_default` -> `spark://spark-master:7077`. Папки landing/bronze/silver/gold
лежать у спільному Docker volume `datalake`, змонтованому в Airflow, spark-master і spark-worker за шляхом
`/opt/project/datalake`, тож шляхи однакові для драйвера та executors. Подивитися вміст:

```bash
docker compose exec airflow ls -R /opt/project/datalake
```

Запуск: http://localhost:8080 (логін `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` з `.env`) ->
DAG `ruslana_fp_batch_datalake` -> **Trigger DAG**, або з терміналу:

```bash
docker compose exec airflow airflow dags unpause ruslana_fp_batch_datalake
docker compose exec airflow airflow dags trigger ruslana_fp_batch_datalake
```

Таблиці кожного етапу виводяться в лог відповідної задачі (Graph -> задача -> Logs).

Результат запуску: bronze — 155 861 атлет і 316 834 результати; silver — дедублікація прибрала 1 208
дублікатів з `athlete_event_results`; gold — 10 905 рядків у `avg_stats`.

**Примітка щодо даних.** У 961 атлета вага задана діапазоном (напр. `80-82`). Функція чистки тексту видаляє `-`,
і з `80-82` вийшло б число `8082`. Тому в `bronze_to_silver.py` нечислові значення `height`/`weight`
замінюються на null перед чисткою — так само, як у частині 1 відкидаються нечислові значення.

### Скриншоти (частина 2)

- Граф відпрацьованого DAG: [screenshots/part2_dag_graph.png](screenshots/part2_dag_graph.png)
- Вивід таблиць: [landing_to_bronze](screenshots/part2_landing_to_bronze.png),
  [bronze_to_silver](screenshots/part2_bronze_to_silver.png), [silver_to_gold](screenshots/part2_silver_to_gold.png)
