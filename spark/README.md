# ⚡ Apache Spark Structured Streaming Module

المسؤول: **فيبرونيا (Febronia)** | Processing Engineer

---

## 🎯 دور المكون
استهلاك الرسائل المعالجة من كافكا (`crashes.cleaned`) عبر Spark Structured Streaming، وتطبيق الـ Schema المعتمدة (`docs/data/data_contract.md`)، وتوجيه أي رسالة غير صالحة تصل إلى Spark إلى `crashes.dlq`. تمر الرسائل الصالحة فقط إلى PostgreSQL (`accidents`) عبر دالة `foreachBatch` بنمط Idempotent.

---

## 📁 هيكل المجلدات
```text
spark/
├── src/
│   ├── __init__.py
│   ├── spark_init_poc.py      # اختبار أولي لـ SparkSession وDataFrame (S1-04)
│   ├── schema.py              # تعريف ACCIDENT_SCHEMA المطابق للـ Data Contract
│   ├── postgres_writer.py     # دالة foreachBatch والـ UPSERT في PostgreSQL
│   └── spark_consumer.py      # التطبيق الرئيسي (readStream -> from_json -> writeStream)
├── tests/
│   └── test_spark.py          # اختبارات الوحدة (Schema, Parsing, Idempotent Writer)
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

### 2. اختبار SparkSession والـ Kafka Connector (S1-04)
```powershell
# اختبار محلي كامل (SparkSession + DataFrame + JSON + Rate Streaming)
python src/spark_init_poc.py

# اختبار الاتصال الفعلي بـ Kafka بعد تشغيل docker compose (S1-02)
python src/spark_init_poc.py --kafka --topic test-topic
```

### 3. تشغيل اختبارات الوحدة (بدون الحاجة لكافكا أو بوستجرس)
```powershell
pytest tests/test_spark.py -v
```

### 4. تشغيل الـ Streaming Consumer (بعد تشغيل Kafka وPostgreSQL)
```powershell
python src/spark_consumer.py
```

### متغيرات البيئة الاختيارية
| المتغير | القيمة الافتراضية |
|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:29092` |
| `KAFKA_TOPIC_CLEANED` | `crashes.cleaned` |
| `POSTGRES_HOST` | `localhost` |
| `POSTGRES_PORT` | `5432` |
| `POSTGRES_DB` | `airplane_crashes_db` |
| `POSTGRES_USER` | `postgres` |
| `POSTGRES_PASSWORD` | `postgres` |
| `SPARK_CHECKPOINT_DIR` | `spark/checkpoints/crashes_stream` |
| `SPARK_DLQ_CHECKPOINT_DIR` | قيمة `SPARK_CHECKPOINT_DIR` مع اللاحقة `_dlq` |
| `KAFKA_TOPIC_DLQ` | `crashes.dlq` |
| `SPARK_TRIGGER_INTERVAL` | `5 seconds` |
