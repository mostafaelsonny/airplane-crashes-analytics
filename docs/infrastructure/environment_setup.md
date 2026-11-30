# 🛠️ Environment Setup Guide
**المسؤول:** روان (Rovan) | Infrastructure Engineer  
**Task:** `S1-02 — Docker & Kafka Infrastructure Setup`  
**الحالة:** ✅ مكتمل ومختبر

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
> لا حاجة لإعادة إنشائها — ستظهر تلقائياً عند تشغيل الـ Broker من جديد.

---

*آخر تحديث: Sprint 1 — Day 1 | 2026-11-29*
