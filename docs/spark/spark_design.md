# ⚡ Spark Structured Streaming Design
المسؤول: **فيبرونيا (Febronia)** | Processing Engineer

---

## 1. الإصدارات والتوافق (Versions & Compatibility)
| المكون | الإصدار المختار | ملاحظات |
|---|---|---|
| Python | `3.11.x` | متوافق مع PySpark 3.5.0 |
| Java JDK | OpenJDK `17` | مطلوب لتشغيل Spark JVM |
| PySpark | `3.5.0` | محرك المعالجة اللحظية |
| Kafka Connector | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0` | متوافق مع Scala 2.12 وSpark 3.5.0 |
| PostgreSQL Driver | `psycopg2-binary >= 2.9.6` | للكتابة عبر `foreachBatch` |

### بيئة التشغيل (Windows vs Docker)
* على **Windows محلياً**: يتم ضبط `PYSPARK_PYTHON` و`PYSPARK_DRIVER_PYTHON` إلى `sys.executable`، مع ضبط `HADOOP_HOME` (ووجود `winutils.exe` و`hadoop.dll` داخل `%HADOOP_HOME%\bin`) لتشغيل Checkpointing دون أخطاء. الاتصال بـ Kafka يكون عبر `localhost:29092` (المنفذ الخارجي في `docker-compose.yml`).
* داخل **Docker Network**: الاتصال بـ Kafka يكون عبر `kafka:9092` وPostgreSQL عبر `postgres:5432`.
* **تحميل متغيرات البيئة (`.env`)**: يتم تحميل `.env` من جذر المشروع ومن `infrastructure/.env` بالترتيب الموحد، مع دعم `KAFKA_BOOTSTRAP_SERVERS` أو `KAFKA_BOOTSTRAP_SERVERS_LOCAL`.

---

## 2. استهلاك كافكا وتطبيق الـ Schema (`spark/src/schema.py` & `spark_consumer.py`)
1. قراءة الـ Stream من Topic **`crashes.cleaned`** بصيغة Kafka (`readStream.format("kafka")`) مع ضبط `maxOffsetsPerTrigger` (افتراضياً `5000`) لحماية ذاكرة الـ Driver عند تراكم الرسائل.
2. تحويل `value` من `BINARY` إلى `STRING` ثم فك الـ JSON باستخدام `from_json(col("json_str"), ACCIDENT_SCHEMA)`.
3. مطابقة الـ `StructType` مع العقد الموحد (`docs/data/data_contract.md`) وجدول `accidents` في `database/init/001_create_tables.sql`.
4. التحقق من الحقول الإلزامية (`event_id`, `event_date` بصيغة `yyyy-MM-dd`, `country`)، وحماية نطاق الإحداثيات (`latitude` بين `-90` و`90`، `longitude` بين `-180` و`180`، وتحويل ما خارج النطاق إلى `NULL`)، وقص الحقول النصية لتطابق حدود `VARCHAR` في PostgreSQL.

---

## 3. استراتيجية `foreachBatch` والـ Idempotency (`spark/src/postgres_writer.py`)
* استخدام `writeStream.outputMode("append").foreachBatch(write_to_postgres)` لتمرير كل Micro-batch إلى PostgreSQL.
* إزالة التكرار داخل نفس الـ Micro-batch (`dropDuplicates(["event_id"])`) قبل الإرسال لقاعدة البيانات.
* تنفيذ استعلام **UPSERT** (`INSERT INTO accidents ... ON CONFLICT (event_id) DO UPDATE SET ...`) باستخدام `psycopg2.extras.execute_values` لمنع تكرار السجلات عند إعادة معالجة أي Micro-batch.
* حماية القيم العددية (`fatal_injuries`, `serious_injuries`, `minor_injuries`) لتكون `>= 0` متوافقة مع قيود الجدول.

---

## 4. استراتيجية الـ Micro-batching والـ Checkpointing
* **Trigger Interval**: مضبوط افتراضياً على `5 seconds` (قابل للتغيير عبر `SPARK_TRIGGER_INTERVAL`).
* **Checkpointing**: حفظ حالة الـ Offsets في مسار دائم (`SPARK_CHECKPOINT_DIR`، افتراضياً `spark/checkpoints/crashes_stream`) لضمان استكمال القراءة من آخر Offset بعد إعادة التشغيل بدون فقدان بيانات أو إعادة معالجة من البداية.
