# 📨 Kafka Topics & Networking Configuration
**المسؤول:** روان (Rovan) — Infrastructure Engineer  
**المهمة:** `[Day 2] S1-09: Kafka Topics & Networking Configuration`  
**تاريخ التحديث:** ديسمبر 2026  
**الفرع:** `feature/kafka-topics-networking`

---

## 🎯 1. نظرة عامة والمعمارية (Architecture & Data Flow)

يمثل **Apache Kafka Broker** العمود الفقري (Event Streaming Backbone) لمشروع *Real-Time Airplane Crashes Analytics*. تم تصميم وتهيئة 3 مواضيع (Topics) أساسية لتنظيم تدفق البيانات وفصل مراحل المعالجة (Decoupling) وضمان جودة واستقرار المعمارية.

```mermaid
flowchart LR
    Producer["🐍 Python Producer<br/>(Ronnie - S1-08)<br/><i>localhost:29092</i>"] -->|ينشر بيانات خام| Raw["Topic: crashes.raw<br/>(3 Partitions, 7 Days)"]
    
    Raw -->|يستهلك ويعالج| NiFi["🌊 Apache NiFi<br/>(Ibrahim - S1-10)<br/><i>kafka:9092</i>"]
    
    NiFi -->|ينشر بيانات مفلترة| Cleaned["Topic: crashes.cleaned<br/>(3 Partitions, 7 Days)"]
    NiFi -.->|عزل السجلات المخالفة للعقد| DLQ["Topic: crashes.dlq<br/>(1 Partition, 14 Days)"]
    
    Cleaned -->|Streaming Read| Spark["⚡ PySpark Streaming<br/>(Fevronia - S1-12)<br/><i>localhost:29092</i>"]
    
    Spark -->|تخزين نهائي| Postgres[("🐘 PostgreSQL DB<br/>accidents table")]
    Spark -.->|عزل السجلات التالفة| DLQ
```

---

## 📋 2. جدول مواصفات المواضيع (Topics Specifications Matrix)

| اسم الموضوع (Topic) | الدور والمسؤولية | عدد الأقسام (Partitions) | معامل النسخ (Replication) | فترة الاحتفاظ (Retention Time) | سعة الاحتفاظ (Retention Bytes) | حجم الـ Segment (`segment.bytes`) | سياسة التنظيف (Cleanup Policy) | المنتج (Producer) | المستهلك (Consumer) |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`crashes.raw`** | استقبال البيانات الخام لحظياً من مولد البيانات | **3** | **1** | **7 أيام**<br/>(`604800000 ms`) | **1 GB** / قسم<br/>(`1073741824 B`) | **1 GB**<br/>(`1073741824 B`) | `delete` | Python Producer (Ronnie) | Apache NiFi (Ibrahim) |
| **`crashes.cleaned`** | البيانات المنقاة والمطابقة للعقد الموحد بعد NiFi | **3** | **1** | **7 أيام**<br/>(`604800000 ms`) | **1 GB** / قسم<br/>(`1073741824 B`) | **1 GB**<br/>(`1073741824 B`) | `delete` | Apache NiFi (Ibrahim) | PySpark (Fevronia) |
| **`crashes.dlq`** | طابور الرسائل المعطوبة (Dead Letter Queue) | **1** | **1** | **14 يوم**<br/>(`1209600000 ms`) | **512 MB**<br/>(`536870912 B`) | **256 MB**<br/>(`268435456 B`) | `delete` | Apache NiFi / PySpark | Data Quality / DevOps |

### 🔍 القرارات الهندسية وراء الإعدادات:
1. **عدد الـ Partitions (3 للأقسام الرئيسية):**
   * تم اختيار 3 أقسام لـ `crashes.raw` و `crashes.cleaned` لتمكين المعالجة المتوازية (Parallel Processing) وموازنة الحمل (Load Balancing) بين المستهلكين في NiFi و Spark.
   * تم اختيار قسم واحد فقط (1 Partition) لـ `crashes.dlq` لضمان الترتيب الزمني الصارم (Strict Ordering) لجميع الرسائل التالفة لسهولة فحصها وتشخيصها بالترتيب.
2. **معامل النسخ (Replication Factor = 1):**
   * بيئة التطوير المحلية (Local Development) تعتمد على Single-Broker؛ لذا معامل النسخ 1 هو الخيار الصحيح والمطابق للمعمارية المحلية.
3. **فترات الاحتفاظ وسقف الذاكرة (Retention & Segment Policies):**
   * تم ضبط سقف زمني (7 أيام للبيانات الطبيعية، و 14 يوماً للأخطاء لتوفير نافذة تصحيح أطول).
   * تم وضع حد تخزين أقصى (`retention.bytes`) لكل قسم لمنع تراكم السجلات وامتلاء مساحة القرص المحلي لجهاز المطور.
   * تم ضبط `segment.bytes` لـ `crashes.dlq` عند **256 MB** لضمان تحقق الشرط `segment.bytes <= retention.bytes` (512 MB)، لأن Kafka لا ينفّذ الحذف المبني على الحجم إلا على الـ Closed Segments.

---

## 🌐 3. مصفوفة الشبكات ومنافذ الاتصال (Networking & Dual Listeners)

تعتمد معمارية كافكا في المشروع على **Dual Listeners** لتفادي مشاكل الـ Networking الشائعة في بيئات الحاويات:

```mermaid
graph TD
    subgraph Docker Bridge Network: airplane_network
        K[Kafka Broker<br/>Port: 9092]
        N[Apache NiFi<br/>Container]
        Z[Zookeeper<br/>Port: 2181]
    end
    subgraph Windows Host Environment
        P[Python Producer<br/>Ronnie]
        S[PySpark Streaming<br/>Fevronia]
        CLI[Kafka Tools / Test Scripts]
    end

    N -->|PLAINTEXT_INTERNAL<br/>kafka:9092| K
    P -->|PLAINTEXT_HOST<br/>localhost:29092| K
    S -->|PLAINTEXT_HOST<br/>localhost:29092| K
    CLI -->|PLAINTEXT_HOST<br/>localhost:29092| K
    K -->|Zookeeper Connect<br/>zookeeper:2181| Z
```

| بيئة المكون المتصل | البروتوكول الداخلي | العنوان المعتمد (Bootstrap Server) | المنفذ | الغرض والمستخدمون |
| :--- | :--- | :--- | :---: | :--- |
| **داخل شبكة Docker** (`airplane_network`) | `PLAINTEXT_INTERNAL` | **`kafka:9092`** | `9092` | • Apache NiFi (إبراهيم)<br/>• أي خدمة تعمل كـ Container |
| **خارج Docker (جهاز المضيف Windows)** | `PLAINTEXT_HOST` | **`localhost:29092`** | `29092` | • Python Producer (روني)<br/>• PySpark Streaming (فيبرونيا)<br/>• الاختبارات اليدوية والـ CLI |

---

## ⚙️ 4. الأتمتة وسكربتات التهيئة (Automation & Scripts)

### أ) التهيئة التلقائية عبر Docker Compose (`kafka-init`):
تم إضافة خدمة مخصصة في `infrastructure/docker-compose.yml` باسم `kafka-init`:
* تنتظر حتى تصبح خدمة `kafka` في حالة `service_healthy`.
* تنفذ عملية فحص وإنشاء وضبط إعدادات الـ Topics الثلاثة تلقائياً.
* تنتهي فوراً وتخرج بكود `Exited (0)` دون استهلاك أي موارد إضافية.
* **الأمر:**
```bash
docker compose -f infrastructure/docker-compose.yml up -d
```

### ب) التهيئة اليدوية عبر سكربت Shell:
الملف: `infrastructure/create_topics.sh`  
يدعم التحقق من وجود Broker، والإنشاء الآمن (`--if-not-exists`)، وتحديث إعدادات الـ Retention:
```bash
# تشغيل من Git Bash / Linux / macOS:
docker exec -i kafka bash -s localhost:9092 < infrastructure/create_topics.sh

# أو تشغيله عبر باورشل من جهاز الويندوز:
powershell -ExecutionPolicy Bypass -File infrastructure/create_topics.ps1
```

---

## 🤝 5. دليل التنسيق مع الزملاء (Teammate Integration Guide)

### 👤 روني (Ronnie - Producer / S1-08):
* **العنوان المطلوب:** `localhost:29092`
* **الموضوع المستهدف:** `crashes.raw`
* **التنسيق:** JSON UTF-8 طبقاً لـ `docs/data/data_contract.md`.
* **عينة كود الاتصال في Python:**
```python
from kafka import KafkaProducer
import json

producer = KafkaProducer(
    bootstrap_servers=['localhost:29092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)
producer.send('crashes.raw', value={"event_id": "CRASH-2026-001", ...})
```

### 👤 إبراهيم (Ibrahim - NiFi Ingestion / S1-10):
* **العنوان المطلوب في معالجات NiFi:** `kafka:9092` (لأن NiFi يعمل داخل شبكة Docker).
* **المستهلك (Consumer):** المعالج `ConsumeKafka_2_6` يستمع لـ `crashes.raw`.
* **المنتج (Producer):** المعالج `PublishKafka_2_6` ينشر البيانات المنقاة المطابقة للعقد إلى `crashes.cleaned`، ويوجه السجلات التالفة أو المخالفة للعقد فوراً إلى `crashes.dlq`.

### 👤 فيبرونيا (Fevronia - Spark Streaming / S1-12):
* **العنوان المطلوب:** `localhost:29092` (عند تشغيل PySpark محلياً على الويندوز)، أو `kafka:9092` (لو تم تشغيل Spark داخل Docker).
* **الموضوع المصدر:** `crashes.cleaned`.
* **الموضوع البديل للأخطاء (DLQ):** في حالة فشل التحليل أو عدم مطابقة العقد، يتم توجيه السجل إلى `crashes.dlq`.
* **عينة كود الاتصال في PySpark:**
```python
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:29092") \
    .option("subscribe", "crashes.cleaned") \
    .option("startingOffsets", "latest") \
    .load()
```

---

## 🧪 6. أوامر الفحص والاختبار (Verification & CLI Toolkit)

### 1. استعراض المواضيع النشطة (List Topics):
```bash
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092
```

### 2. فحص إعدادات الـ Partitions والـ Retention (Describe Topics):
```bash
docker exec kafka kafka-topics --describe --bootstrap-server localhost:9092 --topic crashes.raw
docker exec kafka kafka-topics --describe --bootstrap-server localhost:9092 --topic crashes.cleaned
docker exec kafka kafka-topics --describe --bootstrap-server localhost:9092 --topic crashes.dlq
```

### 3. اختبار الإرسال والاستقبال من خارج Docker (عبر `localhost:29092`):
```bash
# إرسال رسالة تجريبية
echo '{"event_id":"TEST-ROVAN-S1-09","status":"VERIFIED"}' | docker exec -i kafka kafka-console-producer --bootstrap-server localhost:29092 --topic crashes.raw

# قراءة الرسالة
docker exec kafka kafka-console-consumer --bootstrap-server localhost:29092 --topic crashes.raw --from-beginning --max-messages 1
```

### 4. اختبار الإرسال والاستقبال من داخل شبكة Docker (عبر `kafka:9092`):
```bash
echo '{"event_id":"NIFI-CLEANED-001","status":"VALID"}' | docker exec -i kafka kafka-console-producer --bootstrap-server kafka:9092 --topic crashes.cleaned
docker exec kafka kafka-console-consumer --bootstrap-server kafka:9092 --topic crashes.cleaned --from-beginning --max-messages 1
```

### 5. فحص الـ Consumer Groups والـ Lag:
```bash
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group <group_name>
```

---

## 🛠️ 7. دليل استكشاف الأخطاء وإصلاحها (Troubleshooting)

| المشكلة | السبب المحتمل | الحل |
| :--- | :--- | :--- |
| `Connection to node -1 could not be established` من الويندوز | استخدام العنوان الداخلي `kafka:9092` بدلاً من الخارجي | استخدام `localhost:29092` عند الاتصال من خارج دوكر |
| `Connection refused` من داخل NiFi | استخدام `localhost:9092` داخل الحاوية | استخدام `kafka:9092` للاتصال من حاوية لحاوية عبر شبكة `airplane_network` |
| `LEADER_NOT_AVAILABLE` عند أول إرسال | الموضوع حديث الإنشاء ولم يكتمل انتخاب الـ Leader في Zookeeper | الانتظار 3-5 ثوانٍ وإعادة المحاولة تلقائياً |
| تحذير `topics with a period or underscore could collide` | استخدام النقطة `.` والشرطة `_` معاً | تحذير متري اعتيادي من Confluent Kafka ولا يؤثر على استقرار التشغيل إطلاقاً |
| نفاد مساحة القرص بسبب كثرة الرسائل | تراكم البيانات دون انتهاء فترة الـ Retention | سياسات الـ Retention التي قمنا بضبطها تحذف الرسائل تلقائياً بعد 7 أيام أو عند وصولها لـ 1 GB |
