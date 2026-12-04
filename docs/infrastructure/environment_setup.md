# 🛠️ Environment Setup Guide
**المسؤول:** روان (Rovan) | Infrastructure Engineer  
**Tasks:** `S1-02 — Docker & Kafka Infrastructure Setup` | `S1-09 — Topics & Networking` | `S1-11 — Network Audit & Troubleshooting`  
**الحالة:** ✅ مكتمل ومختبر  
**تقارير مرتبطة:** [Kafka Topics & Networking](kafka_topics.md) | [Network Audit Report](network_audit.md)

---

## 1. المتطلبات المسبقة (System Prerequisites)

| المتطلب | الإصدار الأدنى | ملاحظات |
|---|---|---|
| **Docker Desktop** | 4.x+ | يجب تفعيل محرك **WSL 2** على Windows |
| **Python** | 3.11+ | لتشغيل الـ Producer محلياً |
| **Git** | 2.x+ | للعمل على الفروع والـ Pull Requests |
| **RAM** | 16 GB+ | الـ Compose مضبوط على ~8.5 GB كحد أقصى |

> **ملاحظة WSL 2:** تأكد من تفعيله من إعدادات Docker Desktop:  
> `Settings → General → Use the WSL 2 based engine ✔`

---

## 2. إعداد البيئة خطوة بخطوة

### 2.1 استنساخ المستودع
```bash
git clone https://github.com/mostafaelsonny/airplane-crashes-analytics.git
cd airplane-crashes-analytics
```

### 2.2 إنشاء ملف متغيرات البيئة
```powershell
# Windows PowerShell
Copy-Item infrastructure\.env.example infrastructure\.env
```
> **تحذير:** ملف `.env` مُضمَّن في `.gitignore` ولن يُرفع أبداً إلى GitHub.

### 2.3 تشغيل البنية التحتية
```bash
docker compose -f infrastructure/docker-compose.yml up -d
```

### 2.4 انتظار اكتمال الـ Health Checks
```bash
docker compose -f infrastructure/docker-compose.yml ps
```
> انتظر حتى تظهر جميع الخدمات بحالة `Up (healthy)`.  
> NiFi قد يحتاج **2-3 دقائق** لاكتمال startup.

---

## 3. التحقق من صحة الخدمات (Healthchecks)

```bash
# فحص حالة جميع الحاويات
docker ps

# فحص اتصال Kafka Broker (من Windows)
docker exec -it kafka kafka-broker-api-versions --bootstrap-server localhost:29092

# فحص PostgreSQL
docker exec -it postgres pg_isready -U postgres

# فحص إنشاء الجداول في PostgreSQL
docker exec -it postgres psql -U postgres -d airplane_crashes_db -c "\dt"
```

---

## 4. إنشاء Kafka Topics المطلوبة

```bash
# crashes.raw — البيانات الخام من Python Producer (3 Partitions)
docker exec -it kafka kafka-topics --create \
  --bootstrap-server localhost:9092 --topic crashes.raw \
  --partitions 3 --replication-factor 1

# crashes.cleaned — البيانات المنظفة من NiFi (3 Partitions)
docker exec -it kafka kafka-topics --create \
  --bootstrap-server localhost:9092 --topic crashes.cleaned \
  --partitions 3 --replication-factor 1

# crashes.dlq — السجلات التالفة المعزولة (1 Partition)
docker exec -it kafka kafka-topics --create \
  --bootstrap-server localhost:9092 --topic crashes.dlq \
  --partitions 1 --replication-factor 1

# التحقق من إنشاء الـ Topics
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092
```

---

## 5. اختبار الاتصال (Smoke Test — إرسال واستقبال رسالة)

```bash
# إرسال رسالة تجريبية إلى crashes.raw
echo '{"event_id":"SMOKE-001","event_date":"2026-11-29","country":"Egypt","event_time":"12:00:00","location":"Cairo","fatal_injuries":0,"serious_injuries":0,"minor_injuries":0}' | \
  docker exec -i kafka kafka-console-producer \
  --bootstrap-server localhost:9092 --topic crashes.raw

# استقبال والتحقق من وصول الرسالة
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 --topic crashes.raw \
  --from-beginning --max-messages 1
```

---

## 6. خريطة المنافذ وعناوين الاتصال

| الخدمة | Listener / عنوان | يستخدمه |
|---|---|---|
| **Zookeeper** | `localhost:2181` | Kafka Broker فقط (داخلياً) |
| **Kafka (داخلي)** | `kafka:9092` | NiFi و Spark (داخل Docker) |
| **Kafka (خارجي)** | `localhost:29092` | Python Producer (من Windows) |
| **PostgreSQL** | `localhost:5432` | Spark و أدوات الـ DB |
| **Apache NiFi** | `https://localhost:8443/nifi` | المتصفح (واجهة ETL) |

---

## 7. إيقاف البيئة

```bash
# إيقاف مع الحفاظ على البيانات
docker compose -f infrastructure/docker-compose.yml down

# إيقاف مع مسح كل البيانات (بداية نظيفة تماماً)
docker compose -f infrastructure/docker-compose.yml down -v
```

---

## 8. تحديث Kafka Topics بعد Restart

> الـ Topics المنشأة محفوظة في الـ Volume الخاص بـ Kafka ولا تُمسح عند `docker compose down`.  
> كما تقوم خدمة `kafka-init` في `docker-compose.yml` بالتحقق من وجود المواضيع الثلاثة وتحديث إعداداتها تلقائياً عند كل تشغيل، ويمكن تشغيلها يدوياً عبر `infrastructure/create_topics.ps1` (راجع [kafka_topics.md](kafka_topics.md)).

---

## 9. دليل استكشاف الأخطاء وحلها (Troubleshooting Guide)

### 9.1 أخطاء الاتصال بـ Kafka (`Connection refused` / `Node -1 could not be established`)
* **السبب الشائع:** استخدام عنوان شبكة Docker الداخلي من خارج الحاويات أو العكس.
* **الحل:**
  * من **Windows Host** (مثل `producer/src/producer.py` أو `PySpark` المحلي): استخدم **`localhost:29092`**.
  * من **داخل شبكة Docker** (مثل `Apache NiFi` أو أي حاوية Spark): استخدم **`kafka:9092`**.
  * تأكد من حالة الـ Broker عبر: `docker ps` (يجب أن يكون `kafka` بحالة `healthy`).

### 9.2 فشل بدء تشغيل Kafka بخطأ `KeeperErrorCode = NodeExists` على `/brokers/ids/1`
* **متى يحدث:** بعد إغلاق مفاجئ للنظام أو إعادة تشغيل Docker قبل أن يغلق Kafka جلسته مع Zookeeper بأمان.
* **الحل:** لا داعي لأي تدخل يدوي؛ بفضل `restart: unless-stopped`، تنتهي صلاحية الجلسة المؤقتة (Ephemeral Node) في Zookeeper خلال ~10-15 ثانية ويعيد Kafka الاتصال تلقائياً. للتأكد، راقب: `docker logs --tail 30 kafka`.

### 9.3 ظهور حاوية `nifi` بحالة `unhealthy` رغم أنها تعمل
* **السبب المحتمل:**
  1. NiFi يحتاج `1-3 دقائق` لإقلاع الـ Jetty Server والـ FlowController (فترة `start_period: 120s`).
  2. الحاوية تعمل بإعدادات Compose قديمة (قبل تحديث رابط الـ Healthcheck إلى `https://$(hostname):8443/nifi/`).
* **الحل:**
  ```bash
  docker compose -f infrastructure/docker-compose.yml up -d --force-recreate nifi
  docker logs --tail 25 nifi
  ```
  ثم تحقق من استجابة الواجهة: `curl.exe -k -s -o NUL -w "%{http_code}\n" https://localhost:8443/nifi/` (النتيجة المتوقعة: `200`).

### 9.4 مشاكل الذاكرة أو توقف مفاجئ (`OOMKilled` / `OutOfMemoryError`)
* **الفحص:**
  ```bash
  docker stats --no-stream
  docker inspect zookeeper kafka postgres nifi --format '{{.Name}} OOMKilled={{.State.OOMKilled}} Restarts={{.RestartCount}}'
  ```
* **الحل:** الحدود مضبوطة في `infrastructure/docker-compose.yml` (`NiFi 4G`, `Kafka 3G`, `Postgres 1G`, `Zookeeper 512M` بإجمالي سقف ~8.5 GB). إذا ظهرت علامات ضغط ذاكرة على أجهزة 16 GB RAM:
  * تأكد من إغلاق التطبيقات غير الضرورية أو تقليل `NIFI_JVM_HEAP_MAX` / `KAFKA_HEAP_OPTS` بشكل متناسب مع حدود الـ container في `docker-compose.yml`.

### 9.5 عدم إنشاء جدول `accidents` في PostgreSQL
* **السبب:** سكربتات `/docker-entrypoint-initdb.d` (`database/init/001_create_tables.sql`) تعمل **فقط** عند أول تشغيل عندما يكون الـ Volume `postgres_data` فارغاً.
* **الحل:** لتطبيق الجداول على قاعدة بيانات قائمة يدوياً دون مسح البيانات:
  ```bash
  Get-Content database/init/001_create_tables.sql -Raw | docker exec -i postgres psql -U postgres -d airplane_crashes_db
  ```
  أو للبدء من الصفر تماماً: `docker compose -f infrastructure/docker-compose.yml down -v` ثم `up -d`.

### 9.6 تعثر الاتصال من داخل الحاويات أو `docker pull` بسبب Proxy / Firewall
* **السبب:** تفعيل Proxy محلي متوقف على Windows (مثل `127.0.0.1:...`) أو اعتراض شهادات TLS عبر جدار حماية المؤسسة/الجامعة (FortiGate `x509: unknown authority`).
* **الحل:**
  1. عطّل `Manual proxy setup` في إعدادات Windows ثم أعد تشغيل Docker Desktop إذا لزم الأمر لكي لا يرث Docker إعداد Proxy قديماً.
  2. عند سحب Docker Images جديدة، استخدم شبكة اتصال مباشرة غير مقيدة بالـ TLS inspection.

### 9.7 انقطاع Kafka أثناء تشغيل Python Producer
* **السلوك المتوقع:** لا يتوقف الـ Producer مباشرة؛ بل يغلق الاتصال المعطل ويعيد المحاولة تلقائياً عبر **Exponential Backoff** (`connect_with_retry` و `send_record`). تأكد من عودة حاوية `kafka` قبل استنفاد حد المحاولات (`max_retries=10` للاتصال، و`max_retries=5` لإعادة إرسال السجل).

---

*آخر تحديث: Sprint 1 — Day 3 | S1-02 & S1-11 | 2026-12-03*
