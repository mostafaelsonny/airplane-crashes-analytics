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
  * يتم ضبط `PYSPARK_PYTHON` و`PYSPARK_DRIVER_PYTHON` إلى `sys.executable` لتفادي أخطاء اختلاف مسار Python في الـ Workers.
  * يلزم توفير `winutils.exe` و`hadoop.dll` داخل `D:\hadoop\bin` (وضبط `HADOOP_HOME=D:\hadoop`) لتجنب أخطاء `Shell.getWinUtilsPath` أثناء تحميل الحزم أو كتابة الـ Checkpoints.
  * عند تحميل حزم Maven لأول مرة عبر Ivy، يُضبط `JAVA_TOOL_OPTIONS="-Djavax.net.ssl.trustStoreType=WINDOWS-ROOT"` لضمان قبول شهادات SSL عبر مخزن شهادات Windows.
  * الاتصال بـ Kafka يكون على `localhost:29092` (المنفذ الخارجي في `docker-compose.yml`).
* داخل **Docker Network**: الاتصال بـ Kafka يكون على `kafka:9092` وPostgreSQL على `postgres:5432` عبر متغيرات البيئة (`KAFKA_BOOTSTRAP_SERVERS`, `POSTGRES_HOST`).

---

## 2. استهلاك كافكا وتطبيق الـ Schema (`spark/src/schema.py` & `spark_consumer.py`)
1. قراءة الـ Stream من Topic **`crashes.cleaned`** بصيغة Kafka (`readStream.format("kafka")`).
2. تحويل `value` من `BINARY` إلى `STRING` ثم فك الـ JSON باستخدام `from_json(col("json_str"), ACCIDENT_SCHEMA)`.
3. مطابقة الـ `StructType` مع العقد الموحد (`docs/data/data_contract.md`) وجدول `accidents` في `database/init/001_create_tables.sql`.
4. التحقق من الحقول الإلزامية وصيغة التاريخ وحدود أطوال النصوص ونطاق الإحداثيات، مع عمل `trim` للنصوص.
5. تمرير السجلات المطابقة فقط إلى PostgreSQL؛ وترميز السجلات غير الصالحة مع الحمولة الأصلية وسبب الرفض إلى `crashes.dlq` باستخدام checkpoint مستقل. هذا فحص دفاعي أخير بعد تحقق NiFi.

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
* **DLQ Checkpointing**: حفظ تقدم رسائل DLQ في `SPARK_DLQ_CHECKPOINT_DIR` (الافتراضي مسار الكتابة مع اللاحقة `_dlq`) حتى لا يتعارض مع checkpoint كتابة PostgreSQL.
