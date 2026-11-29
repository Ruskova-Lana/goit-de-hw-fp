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

### Скриншоти

- Дані з вихідного Kafka-топіку: [screenshots/part1_kafka_topic.png](screenshots/part1_kafka_topic.png)
- Дані в базі MySQL: [screenshots/part1_mysql.png](screenshots/part1_mysql.png)

## Частина 2: Building an End-to-End Batch Data Lake

Airflow має підключення `spark_default` -> `spark://spark-master:7077`. DAG кладеться в папку `dags/`,
Spark-скрипти запускаються через `SparkSubmitOperator`.
