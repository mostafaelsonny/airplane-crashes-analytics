# 🌐 Docker Network Audit, Resource Usage & Resiliency Report

**المسؤولون:** روان (Rovan — Infrastructure Engineer) & روني (Rony — Data Engineer)  
**المهمة:** `[Day 3] S1-11: Producer Resiliency & Multi-Container Network Verification`  
**تاريخ الفحص:** 2026-12-03  
**حالة المراجعة:** ✅ تم التحقق عملياً بنجاح (All 4 Core Services Healthy, 0 OOM Events, Producer Auto-Recovery Verified)

---

## 🎯 1. ملخص تنفيذي (Executive Summary)

تم تنفيذ تدقيق شامل للبنية التحتية متعددة الحاويات قبل مرحلة **Spark Structured Streaming (Day 4)**، وشمل الفحص:
1. التحقق من شبكة `airplane_network` (`bridge`) واختبار التوجيه والـ DNS والمنافذ بين جميع الحاويات وبيئة المضيف (Windows Host).
2. فحص استهلاك الذاكرة والمعالج (`docker stats`) والتأكد من عدم حدوث أي حالات **Out-Of-Memory (`OOMKilled=false`)**.
3. مراجعة سجلات التشغيل (`docker logs`) لجميع الحاويات ومعالجة انحراف إعدادات حاوية `nifi` (`stale healthcheck`) بإعادة إنشائها لتصبح `healthy` رسمياً.
4. اختبار قدرة **Python Producer (`producer/src/producer.py`)** على التعافي التلقائي عبر **Exponential Backoff Retries** عند توقف Kafka Broker قبل البث وفي منتصف البث بسرعة 0.5 ثانية (`--speed 2`)، مع فحص استجابة **PostgreSQL** و **NiFi** أثناء الحمل.

---

## 🕸️ 2. طوبولوجيا شبكة الدوكر (`airplane_network`)

* **اسم الشبكة:** `airplane_network`
* **النوع (Driver):** `bridge` (`default` IPAM)
* **النطاق (Subnet):** `172.18.0.0/16` | **البوابة (Gateway):** `172.18.0.1`

| الحاوية (Container) | الصورة (Image) | عنوان IP الداخلي | المنافذ المعرضة للـ Host | حالة الصحة (`Health`) |
| :--- | :--- | :--- | :--- | :--- |
| **`zookeeper`** | `confluentinc/cp-zookeeper:7.4.0` | `172.18.0.5/16` | `2181/tcp` | ✅ `healthy` |
| **`kafka`** | `confluentinc/cp-kafka:7.4.0` | `172.18.0.4/16` | `9092/tcp` (داخلي)، `29092/tcp` (خارجي) | ✅ `healthy` |
| **`postgres`** | `postgres:15-alpine` | `172.18.0.3/16` | `5432/tcp` | ✅ `healthy` |
| **`nifi`** | `apache/nifi:1.23.2` | `172.18.0.2/16` | `8443/tcp` (HTTPS UI) | ✅ `healthy` |
| **`kafka-init`** | `confluentinc/cp-kafka:7.4.0` | One-shot init | — | ✅ `Exited (0)` |

```mermaid
flowchart LR
    subgraph Host["Windows Host / Local Environment"]
        Producer["🐍 Python Producer<br/>(Rony)"]
        SparkHost["⚡ PySpark Local<br/>(Fevronia)"]
    end

    subgraph Net["Docker Bridge Network: airplane_network (172.18.0.0/16)"]
        Kafka["📨 Kafka Broker<br/>172.18.0.4<br/>:9092 / :29092"]
        ZK["🧭 Zookeeper<br/>172.18.0.5<br/>:2181"]
        NiFi["🌊 Apache NiFi<br/>172.18.0.2<br/>:8443"]
        PG[("🐘 PostgreSQL 15<br/>172.18.0.3<br/>:5432")]
        SparkDocker["⚡ Spark (If Containerized)"]
    end

    Producer -->|"localhost:29092 (Verified)"| Kafka
    SparkHost -->|"localhost:29092 (Verified)"| Kafka
    SparkHost -->|"localhost:5432 (Verified)"| PG
    NiFi -->|"kafka:9092 (Verified)"| Kafka
    NiFi -->|"postgres:5432 (Verified)"| PG
    Kafka -->|"zookeeper:2181 (Verified)"| ZK
    SparkDocker -.->|"kafka:9092 / postgres:5432"| Kafka
    SparkDocker -.->|"postgres:5432"| PG
```

---

## 🔌 3. مصفوفة فحص الاتصال بين الحاويات والمضيف (Connectivity Verification Matrix)

| المصدر (Source) | الوجهة (Target) | الأداة / طريقة الفحص | النتيجة الفعلية | الملاحظات |
| :--- | :--- | :--- | :--- | :--- |
| **`nifi`** | **`kafka:9092`** | `getent hosts kafka` + Bash `/dev/tcp/kafka/9092` | ✅ `NIFI_KAFKA_OK` | حل DNS إلى `172.18.0.4` والمنفذ مفتوح |
| **`nifi`** | **`postgres:5432`** | `getent hosts postgres` + Bash `/dev/tcp/postgres/5432` | ✅ `NIFI_PG_OK` | حل DNS إلى `172.18.0.3` والمنفذ مفتوح |
| **`nifi`** | **`zookeeper:2181`** | `getent hosts zookeeper` + Bash `/dev/tcp/zookeeper/2181` | ✅ `NIFI_ZK_OK` | حل DNS إلى `172.18.0.5` والمنفذ مفتوح |
| **`nifi`** | **Self (`8443`)** | `curl -k -s -w '%{http_code}' https://$(hostname):8443/nifi/` | ✅ `HTTP 200` | واجهة NiFi تستجيب بالكامل |
| **`postgres`** | **`kafka:9092`** | `ping -c 2 kafka` + `nc -zv kafka 9092` | ✅ `0% loss`, avg `0.252 ms`, `open` | — |
| **`postgres`** | **`nifi:8443`** | `ping -c 2 nifi` + `nc -zv nifi 8443` | ✅ `0% loss`, avg `0.375 ms`, `open` | — |
| **`postgres`** | **`zookeeper:2181`** | `ping -c 2 zookeeper` + `nc -zv zookeeper 2181` | ✅ `0% loss`, avg `0.407 ms`, `open` | — |
| **`kafka`** | **`zookeeper:2181`** | `/dev/tcp/zookeeper/2181` | ✅ `KAFKA_ZK_OK` | اتصال تنسيق Broker سليم |
| **`kafka`** | **`postgres:5432`** | `/dev/tcp/postgres/5432` | ✅ `KAFKA_PG_OK` | — |
| **`kafka`** | **`nifi:8443`** | `/dev/tcp/nifi/8443` | ✅ `KAFKA_NIFI_OK` | — |
| **Windows / Host** | **`localhost:29092`** | `Test-NetConnection` + `nc -zv` + `kafka-python` | ✅ `TcpTestSucceeded: True` | مسار Producer و PySpark المحلي |
| **Windows / Host** | **`localhost:5432`** | `Test-NetConnection` + `pg_isready` + `psql` | ✅ `TcpTestSucceeded: True` | جدول `accidents` جاهز ويقبل الاستعلامات |
| **Windows / Host** | **`localhost:8443`** | `Test-NetConnection` + `curl.exe -k https://localhost:8443/nifi/` | ✅ `HTTP/1.1 200 OK` | الوصول الخارجي للمتصفح سليم |

> **ملاحظة تقنية حول أدوات التشخيص داخل الصور:**  
> أداة `ping` و `nc` مثبتتان افتراضياً داخل `postgres:15-alpine`، بينما لا تحتوي حاوية `nifi` أو `kafka` على `ping`؛ لذلك يتم الاعتماد في الفحص الآلي داخل تلك الحاويات على `curl` و`/dev/tcp/<host>/<port>` المدمجة في Bash.

---

## 🧠 4. تدقيق استهلاك الموارد والذاكرة (`Resource Usage & OOM Audit`)

تم أخذ القراءات الفعلية بعد تشغيل كامل الحاويات واختبارات البث باستخدام `docker stats --no-stream` و`docker inspect`:

| الخدمة | نسبة المعالج (`CPU %`) | الذاكرة المستخدمة | الحد الأقصى المسموح (`Limit`) | نسبة الذاكرة | حركة الشبكة (`Net I/O`) | حالة `OOMKilled` | `RestartCount` |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`nifi`** | `1.43%` | `2.769 GiB` | `4 GiB` | `69.21%` | `29.2 kB / 446 kB` | `false` | `0` |
| **`kafka`** | `1.03%` | `390.7 MiB` | `3 GiB` | `12.72%` | `50 kB / 28.7 kB` | `false` | `0` |
| **`zookeeper`** | `0.12%` | `102.6 MiB` | `512 MiB` | `20.03%` | `199 kB / 167 kB` | `false` | `0` |
| **`postgres`** | `0.00%` | `34.17 MiB` | `1 GiB` | `3.34%` | `22.3 kB / 2.75 kB` | `false` | `0` |
| **الإجمالي الفعلي** | **~`2.58%`** | **~`3.29 GiB`** | **`8.5 GiB`** | **~`38.7%`** | — | **0 OOM** | — |

النظام يستهلك حوالي **3.29 GiB** فقط من إجمالي السقف المحدد (**8.5 GiB**) على جهاز بذاكرة 32 GB RAM، مما يترك هامشاً مريحاً جداً لتشغيل **PySpark Streaming** دون أي ضغط على الذاكرة.

---

## 📜 5. نتائج مراجعة السجلات (`Docker Logs Audit`)

تم فحص سجلات الحاويات (`docker logs`) للبحث عن `OutOfMemoryError`، `OOM`، `Connection refused`، `TimeoutException`، `ERROR`، `FATAL`:

1. **إصلاح انحراف حاوية `nifi` (`Stale Healthcheck`):**
   * **الملاحظة:** عند بدء الفحص ظهرت حاوية `nifi` بحالة `unhealthy` (`FailingStreak: 95`) بسبب تشغيلها بإعداد قديم (`https://localhost:8443/nifi-api/system-diagnostics`) يعود لما قبل تحديث `docker-compose.yml` إلى `https://$(hostname):8443/nifi/`.
   * **الإجراء والنتيجة:** تم تنفيذ `docker compose -f infrastructure/docker-compose.yml up -d` لإعادة إنشاء حاوية `nifi` بالتعريف المحدث؛ أقلع المتحكم في `17.434s` وعادت الحالة فوراً إلى `healthy` مع استجابة `HTTP 200`.
2. **سجلات `kafka` و `zookeeper`:**
   * لوحظ في إقلاع سابق على الجهاز وجود `KeeperErrorCode = NodeExists` على المسار المؤقت `/brokers/ids/1` نتيجة إغلاق مفاجئ سابق؛ تعافى الوسيط تلقائياً بعد انتهاء مهلة الجلسة (~9 ثوانٍ) بفضل سياسة `restart: unless-stopped` وأكمل تحميل كافة الـ Partitions بـ `errorCode=0`.
   * لوحظ أن `confluentinc/cp-zookeeper:7.4.0` لا يحوّل متغير `ZOOKEEPER_4LW_COMMANDS_WHITELIST` إلى `zookeeper.properties` افتراضياً (يحتاج `KAFKA_OPTS="-Dzookeeper.4lw.commands.whitelist=ruok,srvr"` عند الحاجة لأمر `ruok`)، بينما يعتمد Healthcheck في Compose على `nc -z localhost 2181` ويعمل بكفاءة تامة.
3. **سجلات `postgres` و `kafka-init`:**
   * `postgres` خالية تماماً من أي أخطاء، وجدول `accidents` منشأ ومستعد للاستعلامات.
   * `kafka-init` أنهت تهيئة `crashes.raw` و`crashes.cleaned` و`crashes.dlq` وخرجت بكود `Exited (0)`.

---

## 🧪 6. اختبارات مرونة الـ Producer والتحقق تحت الحمل (`Testing & Validation`)

### 6.1 اختبارات العقد والوحدات (`pytest`):
* **الأمر:** `python3 -m pytest tests/ -v`
* **النتيجة:** `tests/integration/test_end_to_end.py::test_data_contract_compliance PASSED [100%]` (`1 passed in 0.15s`).

### 6.2 اختبار بدء التشغيل مع توقف Kafka (`Broker Down at Startup`):
* تم إيقاف حاوية `kafka` وتشغيل `producer/src/producer.py --mode test --speed 1` (على عينة 30 سجلاً):
  * تعامل الـ Producer مع `KafkaConnectionError: 111 ECONNREFUSED` دون توقف مفاجئ، مطبقاً تراجعاً أسياً (`0.09s -> 0.45s -> 1.78s -> 5.19s -> 20.79s`).
  * بمجرد تشغيل `docker start kafka`، أعاد الاتصال تلقائياً (`Broker version identified as 3.4`, `Connected to Kafka successfully`) وأرسل **30/30 سجلاً** بنجاح (`exit code 0`).

### 6.3 اختبار الانقطاع في منتصف البث بسرعة 0.5 ثانية (`Mid-Stream Failover @ --speed 2`) + استجابة PostgreSQL و NiFi:
* تم تشغيل `producer/src/producer.py --mode test --speed 2 --batch-size 25` على كامل ملف العينات [`tests/integration/data/sample_accidents.json`](../../tests/integration/data/sample_accidents.json) (**100 سجل** بمعدل سجل كل `0.5s`):
  1. **قبل الانقطاع:** تم بث الدفعتين الأولى والثانية وجزء من الثالثة بنجاح.
  2. **فحص PostgreSQL و NiFi أثناء التدفق:**
     * استجاب PostgreSQL فوراً للاستعلام `SELECT NOW(), COUNT(*) AS accidents_count FROM accidents;` دون أي تأخير (`0` صفوف حالياً بانتظار Spark Consumer).
     * استجابت واجهة NiFi على `https://localhost:8443/nifi/` برمز `HTTP/1.1 200 OK` وبقيت الحالة `healthy`.
  3. **إيقاف وتشغيل Kafka أثناء التدفق (`docker stop -t 2 kafka` ثم `docker start kafka`):**
     * التقطت دالة `send_record` الانقطاع (`Failed to send record | Event ID: 20260930203906 | Attempt: 1/5 | Error: KafkaTimeoutError`), أغلقت الاتصال التالف، واستدعت `connect_with_retry`.
     * فور عودة `kafka` للعمل، استأنف الـ Producer الإرسال بدءاً من نفس السجل المتوقف وأكمل جميع الـ **100 سجل** بنجاح (`Producer finished. Total records sent: 100`, `exit code 0`).
  4. **التحقق من الـ Offsets:**
     * ارتفعت الـ Offsets في `crashes.raw` من **48** إلى **149** (`Partition 0: 60`, `Partition 1: 45`, `Partition 2: 44`) — أي **عدم فقدان أي سجل (`0 lost records`)**، مع وجود رسالة واحدة مكررة طبيعياً وفق نموذج **At-Least-Once** عند تبديل الـ `ProducerId` أثناء إعادة الاتصال؛ مما يؤكد أهمية تطبيق **Idempotent Upsert (`ON CONFLICT (event_id) DO UPDATE`)** في PostgreSQL عند مرحلة Spark.

> **ملاحظة نطاق الحالة الحالية (`S1-10`):**  
> يتضمن المستودع حالياً تدفق NiFi المبدئي `S1-03 PoC` ([`nifi/flows/poc_flow.json`](../../nifi/flows/poc_flow.json)) الذي لم يُدمج فيه بعد تدفق القراءة من Kafka (`S1-10`). لذلك تم التحقق في هذه المرحلة من صحة الشبكة والـ Buffer على مستوى Kafka Broker وسلامة الاتصال الداخلي لـ NiFi (`kafka:9092`) واستقرار الـ JVM والواجهة (`HTTP 200`).
