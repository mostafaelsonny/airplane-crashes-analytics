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
| `event_id` | `VARCHAR(50)` | لا | المفتاح الأساسي؛ معرّف فريد للحادث ومفتاح الـ Upsert. |
| `event_date` | `DATE` | لا | تاريخ وقوع الحادث. |
| `event_time` | `VARCHAR(20)` | نعم | الوقت كنص بصيغة `HH:MM:SS` حسب عقد البيانات. |
| `country` | `VARCHAR(100)` | لا | الدولة؛ يملأ الترحيل القيم القديمة الفارغة بـ `Unknown`. |
| `location` | `TEXT` | نعم | وصف الموقع أو المدينة. |
| `latitude` | `DOUBLE PRECISION` | نعم | `chk_accidents_latitude`: بين -90 و90؛ تقبل `NULL`. |
| `longitude` | `DOUBLE PRECISION` | نعم | `chk_accidents_longitude`: بين -180 و180؛ تقبل `NULL`. |
| `aircraft_make` | `VARCHAR(150)` | نعم | الشركة المصنّعة. |
| `aircraft_model` | `VARCHAR(150)` | نعم | طراز الطائرة. |
| `injury_severity` | `VARCHAR(50)` | نعم | تصنيف شدة الحادث. |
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
يحوّل الإحداثيات القديمة خارج النطاق إلى `NULL`، ويستبدل `country IS NULL`
بـ `Unknown`، ثم يضيف/يعيد تسمية القيود ويعتمدها ويطبق `country NOT NULL`.
يمكن إعادة تشغيل الترحيل بأمان.

---

## 3. آلية الـ Idempotent Upsert

يستخدم Spark `foreachBatch` المفتاح `event_id` لمنع تكرار الحوادث عند إعادة
معالجة الدفعة. عند وجود المفتاح مسبقاً، يتم تحديث بيانات الحادث و`updated_at`
بدلاً من إنشاء صف جديد. تعالج `COALESCE` القيم الفارغة لأعداد الإصابات كصفر.

```sql
INSERT INTO accidents (
    event_id, event_date, event_time, country, location,
    latitude, longitude, aircraft_make, aircraft_model,
    injury_severity, fatal_injuries, serious_injuries, minor_injuries, updated_at
) VALUES (
    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
    COALESCE(?, 0), COALESCE(?, 0), COALESCE(?, 0), CURRENT_TIMESTAMP
)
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
    fatal_injuries = COALESCE(EXCLUDED.fatal_injuries, 0),
    serious_injuries = COALESCE(EXCLUDED.serious_injuries, 0),
    minor_injuries = COALESCE(EXCLUDED.minor_injuries, 0),
    updated_at = CURRENT_TIMESTAMP;
```

علامات `?` هي معاملات `PreparedStatement` في JDBC؛ استخدمها بدلاً من تركيب
قيم الرسالة داخل SQL كنص.

## 4. الاتصال من PySpark عبر JDBC

```text
# من حاوية متصلة بشبكة Docker
jdbc:postgresql://postgres:5432/airplane_crashes_db

# من جهاز Windows المضيف عند تشغيل PySpark محلياً
jdbc:postgresql://localhost:5432/airplane_crashes_db
```

تُقرأ بيانات الاعتماد من `POSTGRES_USER` و`POSTGRES_PASSWORD` في
`infrastructure/.env`، وتُمرّر كخيارات JDBC منفصلة `user` و`password`. لا تضع
كلمة المرور في الكود أو المستودع.

## 5. اختبار التنفيذ والدليل

تم تشغيل `001_create_tables.sql` والترحيل مرتين على PostgreSQL 15. كما اختُبر
الترحيل على مخطط قديم ببيانات غير صالحة، وعلى قيود قديمة بأسماء PostgreSQL
التلقائية. وأثبت اختبار إعادة إرسال `UPSERT-TEST-001` بقاء صف واحد مع تحديث
`updated_at` وتحويل قيم الإصابات `NULL` إلى صفر. مخرجات الطرفية الفعلية موجودة
في [database/README.md](../../database/README.md#testing--evidence).
