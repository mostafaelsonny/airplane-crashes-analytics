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
* على **Windows محلياً**:
  * يتم ضبط `PYSPARK_PYTHON` و`PYSPARK_DRIVER_PYTHON` إلى `sys.executable` تلقائياً داخل `env_config.py`.
  * يلزم توفير `winutils.exe` و`hadoop.dll` داخل `%HADOOP_HOME%\bin` (مع ضبط متغير البيئة `HADOOP_HOME` في النظام) لتشغيل Checkpointing دون أخطاء `Shell.getWinUtilsPath`.
  * عند تحميل حزم Maven لأول مرة عبر Ivy، يُضبط `JAVA_TOOL_OPTIONS="-Djavax.net.ssl.trustStoreType=WINDOWS-ROOT"` لقبول شهادات SSL عبر مخزن Windows.
  * الاتصال بـ Kafka يكون عبر `localhost:29092` (المنفذ الخارجي في `docker-compose.yml`).
* داخل **Docker Network**: الاتصال بـ Kafka يكون عبر `kafka:9092` وPostgreSQL عبر `postgres:5432`.
* **تحميل متغيرات البيئة (`.env`)**: يتم تحميل `.env` من جذر المشروع ومن `infrastructure/.env` بالترتيب الموحد، مع دعم `KAFKA_BOOTSTRAP_SERVERS` أو `KAFKA_BOOTSTRAP_SERVERS_LOCAL`.

---

## 2. استهلاك كافكا وتطبيق العقد (`spark/src/schema.py` & `spark_consumer.py`)
1. قراءة الـ Stream من Topic **`crashes.cleaned`** بصيغة Kafka (`readStream.format("kafka")`) مع ضبط `maxOffsetsPerTrigger` (افتراضياً `5000`) لحماية ذاكرة الـ Driver عند تراكم الرسائل.
2. تحويل `value` من `BINARY` إلى `STRING` ثم فك الـ JSON باستخدام `from_json(col("json_str"), ACCIDENT_SCHEMA)`.
3. مطابقة الـ `StructType` مع العقد الموحد (`docs/data/data_contract.md`) وجدول `accidents` في `database/init/001_create_tables.sql`.
4. تنفيذ دالة `split_kafka_events` كطبقة تحقق دفاعية ثانية بعد NiFi:
   * فحص سلامة JSON والحقول الإلزامية (`event_id`, `event_date` بصيغة ISO `YYYY-MM-DD`, `country`).
   * فحص حدود أطوال النصوص (`event_id <= 50`, `event_time <= 20`, `country <= 100`, `aircraft_make <= 150`, `aircraft_model <= 150`, `injury_severity <= 50`) **دون اقتطاع**.
   * فحص نطاق الإحداثيات (`latitude` بين `-90` و`90`، `longitude` بين `-180` و`180`) **دون تحويل القيم الشاذة إلى NULL**.
5. توجيه السجلات المطابقة فقط إلى PostgreSQL، وتوجيه أي سجل مخالف مع `raw_payload` و`reason` بصيغة JSON إلى Topic **`crashes.dlq`**.

---

## 3. استراتيجية `foreachBatch` والـ Idempotency (`spark/src/postgres_writer.py`)
* استخدام `writeStream.outputMode("append").foreachBatch(write_to_postgres)` لتمرير كل Micro-batch إلى PostgreSQL.
* إزالة التكرار داخل نفس الـ Micro-batch (`dropDuplicates(["event_id"])`) قبل الإرسال لقاعدة البيانات لتفادي خطأ `ON CONFLICT DO UPDATE cannot affect row a second time`.
* تنفيذ استعلام **UPSERT** (`INSERT INTO accidents ... ON CONFLICT (event_id) DO UPDATE SET ...`) باستخدام `psycopg2.extras.execute_values` على دفعات (`chunk_size=5000`, `page_size=1000`) لمنع تكرار السجلات عند إعادة معالجة أي Micro-batch.
* تطبيع القيم العددية المفقودة أو السالبة (`fatal_injuries`, `serious_injuries`, `minor_injuries`) إلى `0` قبل الحفظ لتوافق قيود الجدول.

---

## 4. استراتيجية الـ Micro-batching والـ Checkpointing
* **Trigger Interval**: مضبوط افتراضياً على `5 seconds` (قابل للتغيير عبر `SPARK_TRIGGER_INTERVAL`).
* **Checkpointing**: حفظ حالة الـ Offsets لمسار التخزين في `SPARK_CHECKPOINT_DIR` (افتراضياً `spark/checkpoints/crashes_stream`).
* **DLQ Checkpointing**: حفظ تقدم رسائل DLQ في `SPARK_DLQ_CHECKPOINT_DIR` (افتراضياً مسار التخزين مضافاً إليه `_dlq`) حتى لا يتعارض مسار الـ Checkpoint بين الاستعلامين.

---

## 5. تحليلات Sprint 2 والنوافذ الزمنية (`spark/src/analytics.py`)
* **Event-Time & Descriptive Aggregations**: بعد تحديث جدول `accidents` عبر الـ Upsert، يعيد Spark حساب الجداول التحليلية المجمعة (`crashes_by_country`, `crashes_by_aircraft`, `crashes_by_time`, `crashes_geo_hotspots`) بصورة Idempotent تمنع تكرار العد عند إعادة المعالجة.
* **Geospatial Hotspots**: يتم استبعاد أي سجل ينقصه `latitude` أو `longitude` وتجميع النقاط الصالحة جغرافياً حسب الدولة وإحداثيات المنطقة.
* **Streaming Window Aggregations (`crashes_streaming_windows`)**: تشغيل استعلامين متوازيين بـ Processing Time (`tumbling_5m` كل 5 دقائق، و`sliding_10m_2m` بعرض 10 دقائق وتحديث كل دقيقتين) باستخدام `outputMode("update")` وCheckpoints منفصلة (`_win_tumbling`, `_win_sliding`).
