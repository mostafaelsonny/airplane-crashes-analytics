# ⚙️ Infrastructure & Docker Environment
**المسؤول:** روان (Rovan) | Infrastructure Engineer  
**Tasks:** `S1-02 — Docker & Kafka Infrastructure Setup` & `S1-09 — Kafka Topics & Networking Configuration`  
**التوثيق التفصيلي للـ Topics:** راجع [docs/infrastructure/kafka_topics.md](../docs/infrastructure/kafka_topics.md)

---

## 📋 نظرة عامة
يحتوي هذا المجلد على ملف `docker-compose.yml` الذي يُشغّل **خدمات البنية التحتية** دفعةً واحدة على شبكة Docker موحدة (`airplane_network`):

| الخدمة | الصورة | المنفذ | الغرض |
|---|---|---|---|
| **Zookeeper** | `confluentinc/cp-zookeeper:7.4.0` | `2181` | تنسيق وإدارة حالة Kafka Broker |
| **Kafka** | `confluentinc/cp-kafka:7.4.0` | `9092` (داخلي) / `29092` (خارجي) | وسيط الرسائل الرئيسي للمشروع |
| **kafka-init** | `confluentinc/cp-kafka:7.4.0` | - | تهيئة مواضيع كافكا تلقائياً عند الإقلاع والخروج فوراً |
| **PostgreSQL** | `postgres:15-alpine` | `5432` | قاعدة البيانات النهائية لتخزين الحوادث |
| **Apache NiFi** | `apache/nifi:1.23.2` | `8443` (HTTPS) | محرك ETL لتنظيف البيانات وتوجيهها |

---

## 🧠 حدود الموارد (Resource Limits)
تم ضبط حدود الذاكرة والمعالج لكل خدمة لحماية جهازك (32 GB RAM):

| الخدمة | RAM (Limit) | RAM (Reserved) | CPU (Limit) |
|---|---|---|---|
| Zookeeper | 512 MB | 256 MB | 0.5 core |
| Kafka | 3 GB | 1.5 GB | 2 cores |
| PostgreSQL | 1 GB | 256 MB | 1 core |
| NiFi | 4 GB | 1.5 GB | 4 cores |
| **المجموع** | **~8.5 GB** | **~3.5 GB** | **~7.5 cores** |

> هذا يترك أكثر من **23 GB RAM** حرة للنظام والبرامج الأخرى.

---

## 🚀 تشغيل البيئة (Quick Start)

### الخطوة 1 — تجهيز متغيرات البيئة
```powershell
# Windows PowerShell (من جذر المشروع)
Copy-Item infrastructure\.env.example infrastructure\.env
```

### الخطوة 2 — تشغيل جميع الخدمات
```bash
# من جذر المشروع
docker compose -f infrastructure/docker-compose.yml up -d
```

### الخطوة 3 — التحقق من حالة الخدمات
```bash
docker compose -f infrastructure/docker-compose.yml ps
```
> يجب أن تظهر جميع الخدمات بحالة `Up` أو `healthy`.

---

## 🛑 إيقاف الخدمات

```bash
# إيقاف الخدمات مع الحفاظ على البيانات (Volumes تبقى)
docker compose -f infrastructure/docker-compose.yml down

# إيقاف الخدمات مع حذف كل البيانات (وقت البداية من صفر)
docker compose -f infrastructure/docker-compose.yml down -v
```

---

## 🌐 خريطة الـ Listeners والمنافذ

```
┌──────────────────────────────────────────────────────────────────┐
│                      Windows Host (جهازك)                        │
│  Python Producer ──► localhost:29092 ──► Kafka (PLAINTEXT_HOST) │
└──────────────────────────────────────┬───────────────────────────┘
                                       │  Docker Network (airplane_network)
           ┌───────────────────────────▼──────────────────────────┐
           │  NiFi  ──► kafka:9092  (PLAINTEXT_INTERNAL)          │
           │  Spark ──► kafka:9092  (PLAINTEXT_INTERNAL)          │
           └──────────────────────────────────────────────────────┘
```

| الـ Listener | العنوان | من يستخدمه |
|---|---|---|
| `PLAINTEXT_INTERNAL` | `kafka:9092` | NiFi و Spark (داخل Docker) |
| `PLAINTEXT_HOST` | `localhost:29092` | Python Producer (من Windows) |

---

## 🧪 التحقق من صحة الاتصال

### فحص Kafka Broker
```bash
docker exec -it kafka kafka-broker-api-versions --bootstrap-server localhost:29092
```

### إنشاء Kafka Topics المطلوبة
```bash
# crashes.raw  (3 partitions — يستقبل البيانات الخام من Python Producer)
docker exec -it kafka kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --topic crashes.raw \
  --partitions 3 \
  --replication-factor 1

# crashes.cleaned  (3 partitions — يستقبل البيانات المنظفة من NiFi)
docker exec -it kafka kafka-topics \
  --create --bootstrap-server localhost:9092 \
  --topic crashes.cleaned \
  --partitions 3 \
  --replication-factor 1

# crashes.dlq  (1 partition — يعزل السجلات التالفة)
docker exec -it kafka kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --topic crashes.dlq \
  --partitions 1 \
  --replication-factor 1

# التحقق من إنشاء الـ Topics
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092
```

### اختبار إرسال واستقبال رسالة (Smoke Test)
```bash
# إرسال رسالة تجريبية
echo '{"event_id":"TEST-001","event_date":"2026-11-29","country":"Egypt"}' | \
  docker exec -i kafka kafka-console-producer \
  --bootstrap-server localhost:9092 --topic crashes.raw

# استقبال الرسالة (اضغط Ctrl+C للإيقاف)
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic crashes.raw \
  --from-beginning \
  --max-messages 1
```

### فحص PostgreSQL
```bash
docker exec -it postgres pg_isready -U postgres
docker exec -it postgres psql -U postgres -d airplane_crashes_db -c "\dt"
```

### فحص سجلات أي خدمة
```bash
docker compose -f infrastructure/docker-compose.yml logs -f kafka
docker compose -f infrastructure/docker-compose.yml logs -f nifi
```

---

## 📂 الملفات في هذا المجلد

```
infrastructure/
├── docker-compose.yml   ← تعريف جميع الخدمات والشبكة والـ Volumes
├── .env.example         ← قالب متغيرات البيئة (انسخه إلى .env)
└── README.md            ← هذا الملف
```

---

## ❓ استكشاف الأخطاء (Troubleshooting)

| المشكلة | الحل |
|---|---|
| `permission denied while trying to connect to the Docker daemon` | تأكد أن **Docker Desktop** مفتوح وشغال في الـ System Tray |
| `port is already allocated` | شغّل `docker compose down` أولاً أو أوقف البرنامج الذي يستخدم نفس الـ Port |
| NiFi بطيء في البداية | طبيعي — يحتاج 2-3 دقائق للـ startup. راقب الـ logs: `docker logs nifi` |
| Kafka لا يقبل اتصال من الـ Producer | تأكد من استخدام `localhost:29092` وليس `kafka:9092` من خارج Docker |
