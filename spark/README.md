# ⚡ Apache Spark Structured Streaming Module

المسؤول: **فيبرونيا (Febronia)** | Processing Engineer

---

## 🎯 دور المكون
استهلاك الرسائل المعالجة من كافكا (`crashes.cleaned`) عبر Spark Structured Streaming، وتطبيق قواعد العقد الموحد (`docs/data/data_contract.md`) كطبقة تحقق ثانية، وتوجيه أي رسالة غير صالحة تصل إلى Spark مع سبب رفضها إلى `crashes.dlq`، بينما تُحفظ السجلات الصالحة فقط في PostgreSQL (`accidents`) عبر `foreachBatch` بنمط Idempotent.

---

## 📁 هيكل المجلدات
```text
spark/
├── src/
│   ├── __init__.py
│   ├── analytics.py           # تجميعات Sprint 2 (الدول، الطائرات، الزمن، البؤر الجغرافية، ونوافذ التدفق)
│   ├── env_config.py          # تحميل .env الموحد وإعدادات Kafka/PostgreSQL
│   ├── spark_init_poc.py      # اختبار أولي لـ SparkSession وDataFrame (S1-04)
│   ├── schema.py              # تعريف ACCIDENT_SCHEMA وحدود أطوال العقد
│   ├── postgres_writer.py     # دالة foreachBatch والـ UPSERT في PostgreSQL
│   └── spark_consumer.py      # التطبيق الرئيسي (readStream -> split_kafka_events -> Postgres/Analytics/DLQ)
├── tests/
│   ├── test_analytics.py      # اختبارات تجميعات Sprint 2 ونوافذ Spark Streaming
│   └── test_spark.py          # اختبارات الوحدة (Schema, Contract Split, DLQ, Idempotent Writer)
├── requirements.txt
└── README.md
```

---

## 🚀 التشغيل والاختبار

### 1. تجهيز البيئة
```powershell
cd spark
python -m venv .venv
.\.venv\Scripts\activate
pip install -r requirements.txt
```

> **ملاحظة لبيئة Windows:** تأكد من تثبيت Java JDK 17 (`JAVA_HOME`) وتوفير `winutils.exe` و`hadoop.dll` داخل `%HADOOP_HOME%\bin` لتشغيل Structured Streaming Checkpointing بدون أخطاء.

### 2. اختبار SparkSession والـ Kafka Connector (S1-04)
```powershell
# اختبار محلي كامل (SparkSession + DataFrame + JSON + Rate Streaming)
python spark/src/spark_init_poc.py

# اختبار الاتصال الفعلي بـ Kafka بعد تشغيل docker compose (S1-02)
python spark/src/spark_init_poc.py --kafka --topic crashes.cleaned
```

### 3. تشغيل اختبارات الوحدة (بدون الحاجة لكافكا أو بوستجرس)
```powershell
pytest spark/tests/test_spark.py -v
```

### 4. تشغيل الـ Streaming Consumer (بعد تشغيل Kafka وPostgreSQL)
```powershell
# تشغيل خدمات البنية التحتية المطلوبة فقط
docker compose -f infrastructure/docker-compose.yml up -d zookeeper kafka kafka-init postgres

# تشغيل التطبيق الرئيسي
python spark/src/spark_consumer.py
```

### متغيرات البيئة الاختيارية (تُقرأ من `.env` و`infrastructure/.env`)
| المتغير | القيمة الافتراضية |
|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` / `KAFKA_BOOTSTRAP_SERVERS_LOCAL` | `localhost:29092` |
| `KAFKA_TOPIC_CLEANED` | `crashes.cleaned` |
| `KAFKA_TOPIC_DLQ` | `crashes.dlq` |
| `SPARK_MAX_OFFSETS_PER_TRIGGER` | `5000` |
| `POSTGRES_HOST` | `localhost` |
| `POSTGRES_PORT` | `5432` |
| `POSTGRES_DB` | `airplane_crashes_db` |
| `POSTGRES_USER` | `postgres` |
| `POSTGRES_PASSWORD` | `postgres` |
| `SPARK_CHECKPOINT_DIR` | `spark/checkpoints/crashes_stream` |
| `SPARK_DLQ_CHECKPOINT_DIR` | قيمة `SPARK_CHECKPOINT_DIR` مع اللاحقة `_dlq` |
| `SPARK_TRIGGER_INTERVAL` | `5 seconds` |

### PostgreSQL writer handoff (S1-13)

`write_to_postgres` uses `get_postgres_config()` from
`spark/src/env_config.py`; the helper reads `POSTGRES_HOST`, `POSTGRES_PORT`,
`POSTGRES_DB`, `POSTGRES_USER`, and `POSTGRES_PASSWORD` from `.env` and
`infrastructure/.env`. Keep `POSTGRES_HOST=localhost` for PySpark on Windows;
use `POSTGRES_HOST=postgres` when Spark joins the Compose `airplane_network`.
The writer uses psycopg2 `execute_values` with `ON CONFLICT (event_id) DO
UPDATE`, deduplicates each micro-batch by `event_id`, and chunks writes in
groups of 5,000. See [the database schema and upsert guide](../docs/database/database_schema.md)
and [the real PostgreSQL verification](../database/README.md#run-the-postgresql-upsert-verification).
