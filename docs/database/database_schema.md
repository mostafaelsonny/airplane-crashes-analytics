# 🗄️ PostgreSQL Database Schema Specification
المسؤول: **منذر (Monzer)** | Database Engineer

---

## 1. إعداد قاعدة البيانات

- **قاعدة البيانات:** `airplane_crashes_db`
- **محرك قاعدة البيانات:** PostgreSQL 15
- **جدول السجلات:** `accidents`
- **ملف الإنشاء الأولي:** `database/init/001_create_tables.sql`
- **ملف ترقية قواعد البيانات الموجودة:** `database/migrations/002_add_schema_constraints.sql`

## 2. مخطط جدول الحوادث (`accidents`)

| العمود | نوع PostgreSQL | Null؟ / القيمة الافتراضية | القيود والغرض |
|---|---|---|---|
| `event_id` | `VARCHAR(50)` | لا | المفتاح الأساسي؛ معرّف فريد للحادث ومفتاح الـ Upsert؛ الحد الأقصى 50 حرفاً. |
| `event_date` | `DATE` | لا | تاريخ وقوع الحادث. |
| `event_time` | `VARCHAR(20)` | نعم | الوقت كنص بصيغة `HH:MM:SS` حسب عقد البيانات؛ الحد الأقصى 20 حرفاً. |
| `country` | `VARCHAR(100)` | لا | الدولة؛ الحد الأقصى 100 حرف. يحذف الترحيل الصفوف القديمة التي تفتقد الدولة. |
| `location` | `TEXT` | نعم | وصف الموقع أو المدينة. |
| `latitude` | `DOUBLE PRECISION` | نعم | `chk_accidents_latitude`: بين -90 و90؛ تقبل `NULL`. |
| `longitude` | `DOUBLE PRECISION` | نعم | `chk_accidents_longitude`: بين -180 و180؛ تقبل `NULL`. |
| `aircraft_make` | `VARCHAR(150)` | نعم | الشركة المصنّعة؛ الحد الأقصى 150 حرفاً. |
| `aircraft_model` | `VARCHAR(150)` | نعم | طراز الطائرة؛ الحد الأقصى 150 حرفاً. |
| `injury_severity` | `VARCHAR(50)` | نعم | تصنيف شدة الحادث؛ الحد الأقصى 50 حرفاً. |
| `fatal_injuries` | `INTEGER` | نعم؛ الافتراضي `0` | `chk_accidents_fatal_injuries`: القيمة أكبر من أو تساوي صفر. |
| `serious_injuries` | `INTEGER` | نعم؛ الافتراضي `0` | `chk_accidents_serious_injuries`: القيمة أكبر من أو تساوي صفر. |
| `minor_injuries` | `INTEGER` | نعم؛ الافتراضي `0` | `chk_accidents_minor_injuries`: القيمة أكبر من أو تساوي صفر. |
| `created_at` | `TIMESTAMP WITH TIME ZONE` | نعم؛ الافتراضي `CURRENT_TIMESTAMP` | وقت إنشاء الصف لأول مرة. |
| `updated_at` | `TIMESTAMP WITH TIME ZONE` | نعم؛ الافتراضي `CURRENT_TIMESTAMP` | وقت آخر إدخال أو تحديث عبر الـ Upsert. |

### القيود والفهارس

- `event_id` هو المفتاح الأساسي `PRIMARY KEY`، ويمنع وجود أكثر من صف للحادث نفسه.
- `event_date` و`country` مطلوبان (`NOT NULL`).
- الإحداثيات اختيارية، وعند توفرها يجب أن تقع ضمن نطاقات خطوط الطول والعرض المحددة أعلاه.
- أعداد الإصابات اختيارية، لكن أي قيمة غير `NULL` يجب أن تكون `>= 0`. يرسل استعلام الـ Upsert القيمة `0` عند استلام `NULL`.
- الفهارس:
  - `idx_accidents_date` على `event_date`.
  - `idx_accidents_country` على `country`.
  - `idx_accidents_make` على `aircraft_make`.
- يحتوي المخطط أيضاً على تعليقات PostgreSQL على الجدول وعمود `event_id`.

تحتوي `001_create_tables.sql` على المخطط الكامل للـ volumes الجديدة. أما
`002_add_schema_constraints.sql` فيحدّث قاعدة بيانات موجودة داخل معاملة واحدة:
يحوّل الإحداثيات القديمة خارج النطاق إلى `NULL`، ويحذف الصفوف القديمة التي
تفتقد `country` لأنها تخالف العقد، ثم يضيف/يعيد تسمية القيود ويعتمدها ويطبق
`country NOT NULL`. يمكن إعادة تشغيل الترحيل بأمان. يوجّه NiFi السجلات الجديدة
ذات الحقول الإلزامية أو الأطوال أو الإحداثيات غير الصالحة إلى `crashes.dlq`
دون اقتطاع النصوص؛ ويعيد Spark فحصها قبل الكتابة كحماية إضافية.

---

## 3. آلية الـ Idempotent Upsert

يستخدم كاتب Spark الحالي `psycopg2.extras.execute_values` داخل `foreachBatch`.
يوسع `execute_values` عنصر `VALUES %s` بقالب صف `%s`، ويستخدم المفتاح `event_id` لمنع تكرار الحوادث عند إعادة
معالجة الدفعة. عند وجود المفتاح مسبقاً، يتم تحديث بيانات الحادث و`updated_at`
بدلاً من إنشاء صف جديد. يطبّع `row_to_tuple` قيم الإصابات إلى صفر في Python قبل
إرسالها إلى قاعدة البيانات.

```sql
INSERT INTO accidents (
    event_id, event_date, event_time, country, location,
    latitude, longitude, aircraft_make, aircraft_model,
    injury_severity, fatal_injuries, serious_injuries, minor_injuries, updated_at
) VALUES %s
ON CONFLICT (event_id) DO UPDATE SET
    event_date = EXCLUDED.event_date,
    event_time = EXCLUDED.event_time,
    country = EXCLUDED.country,
    location = EXCLUDED.location,
    latitude = EXCLUDED.latitude,
    longitude = EXCLUDED.longitude,
    aircraft_make = EXCLUDED.aircraft_make,
    aircraft_model = EXCLUDED.aircraft_model,
    injury_severity = EXCLUDED.injury_severity,
    fatal_injuries = EXCLUDED.fatal_injuries,
    serious_injuries = EXCLUDED.serious_injuries,
    minor_injuries = EXCLUDED.minor_injuries,
    updated_at = CURRENT_TIMESTAMP;
```

يعالج `row_to_tuple` قيم الإصابات في Python عبر `_non_negative_or_zero` قبل
استدعاء `execute_values`؛ لا يستخدم استعلام psycopg2 دالة `COALESCE`. يمكن
استخدام JDBC URL أدناه كبديل إذا انتقل كاتب Spark لاحقاً إلى JDBC، لكنه ليس
مسار الكتابة الحالي.

## 4. الاتصال من Spark

يتصل كاتب Spark الحالي بـ PostgreSQL باستخدام psycopg2 ومتغيرات البيئة
`POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER`,
`POSTGRES_PASSWORD`. عناوين JDBC التالية بديل اختياري وليست طريقة الكتابة
المستخدمة حالياً:

```text
# من حاوية متصلة بشبكة Docker
jdbc:postgresql://postgres:5432/airplane_crashes_db

# من جهاز Windows المضيف عند تشغيل PySpark محلياً
jdbc:postgresql://localhost:5432/airplane_crashes_db
```

تُقرأ بيانات الاعتماد من `POSTGRES_USER` و`POSTGRES_PASSWORD` في
`infrastructure/.env`، وتُمرّر كخيارات JDBC منفصلة `user` و`password`. لا تضع
كلمة المرور في الكود أو المستودع.

يستخدم كاتب Spark الحالي الدالة `get_postgres_config()` من
`spark/src/env_config.py`، والتي تقرأ متغيرات البيئة من `.env` و
`infrastructure/.env` وتعيد القيم التي يمررها الكاتب إلى
`psycopg2.connect(**config)`. اضبط `POSTGRES_HOST=localhost` عند تشغيل Spark
على جهاز المضيف، أو `POSTGRES_HOST=postgres` عند تشغيله داخل شبكة Docker
`airplane_network`؛ المنفذ `5432` واسم القاعدة والمستخدم وكلمة المرور تأتي من
`POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD`.

## 5. اختبار التنفيذ والدليل

تم تشغيل `001_create_tables.sql` والترحيل مرتين على PostgreSQL 15. كما اختُبر
الترحيل على مخطط قديم ببيانات غير صالحة، وعلى قيود قديمة بأسماء PostgreSQL
التلقائية. وأثبت اختبار إعادة إرسال `UPSERT-TEST-001` بقاء صف واحد مع تحديث
`updated_at` وتحويل قيم الإصابات `NULL` إلى صفر. مخرجات الطرفية الفعلية موجودة
في [database/README.md](../../database/README.md#testing--evidence).

تضيف S1-13 اختبار SQL مستقل في `database/tests/test_upsert.sql`، واختبار تكامل
يستدعي `spark/src/postgres_writer.py` فعلياً على PostgreSQL. يغطي الاختبار
إعادة إرسال نفس `event_id`، ثبات عدد الصفوف، تقدم `updated_at`، دفعة من 100
سجل، ورفض قيمة إصابات سالبة. يفعّل CI اختبار التكامل باستخدام خدمة PostgreSQL.
شُغّل اختبار psql محلياً على PostgreSQL 15: بقي سجل واحد بعد إعادة الإرسال،
تقدّم `updated_at`، نجحت دفعة الـ100، ورفض CHECK قيمة إصابة سالبة؛ المخرجات
المسجلة في [database/README.md](../../database/README.md#testing--evidence).

---

## 6. جداول تحليلات Sprint 2 (`database/migrations/003_create_analytics_tables.sql`)

| الجدول | الغرض | المفتاح الأساسي |
|---|---|---|
| `crashes_by_country` | توزيع الحوادث والإصابات ومعدلات الوفيات حسب الدولة | `country` |
| `crashes_by_aircraft` | إحصائيات الحوادث والوفيات ونسبة النجاة حسب الشركة والطراز | `(aircraft_make, aircraft_model)` |
| `crashes_by_time` | السلاسل الزمنية الشهرية والسنوية حسب تاريخ الحادث (Event Time) | `(event_year, event_month)` |
| `crashes_geo_hotspots` | البؤر الجغرافية للحوادث ذات الإحداثيات الكاملة والصالحة فقط | `hotspot_key` |
| `crashes_streaming_windows` | إحصائيات النوافذ المتدحرجة والمتداخلة في Spark Streaming (`tumbling_5m`, `sliding_10m_2m`) | `(window_type, window_start, window_end)` |
