# Unified Data Contract — العقد الموحد للبيانات

**النطاق:** سجل حادث واحد ينتقل عبر `crashes.raw` و`crashes.cleaned` ويُخزن في PostgreSQL.
**الحالة:** مسودة جاهزة لمراجعة وتوقيع أعضاء S1-07. لا تُعد معتمدة حتى يسجل أصحاب البطاقة موافقتهم.

هذا الملف يشرح القواعد للمهندسين. التعريف الآلي الملزم هو
[`data_contract.schema.json`](data_contract.schema.json)، والأمثلة القابلة للتحقق
موجودة في [`samples/`](samples/).

## 1. شكل الرسالة

كل رسالة تمثل حادثاً واحداً بصيغة JSON object. أسماء الحقول snake_case وحساسة
لحالة الأحرف. الحقول غير المذكورة في المخطط مرفوضة؛ الحقول الاختيارية يجوز حذفها
أو إرسالها بقيمة `null`.

```json
{
  "event_id": "20261029204086",
  "event_date": "2026-10-28",
  "event_time": "15:46:00",
  "country": "United States",
  "location": "Englewood",
  "latitude": null,
  "longitude": null,
  "aircraft_make": "CESSNA",
  "aircraft_model": "170B",
  "injury_severity": null,
  "fatal_injuries": 0,
  "serious_injuries": 0,
  "minor_injuries": 0
}
```

## 2. مواصفات الحقول

| الحقل | JSON type | مطلوب | قاعدة التحقق | PostgreSQL |
|---|---|---:|---|---|
| `event_id` | string | نعم | بعد إزالة المسافات ليس فارغاً؛ 1–50 حرفاً؛ ثابت وفريد للحادث | `VARCHAR(50) PRIMARY KEY` |
| `event_date` | string | نعم | تاريخ تقويمي صحيح بصيغة `YYYY-MM-DD` | `DATE NOT NULL` |
| `event_time` | string أو null | لا | `HH:MM:SS` على مدار 24 ساعة؛ حتى 20 حرفاً | `VARCHAR(20)` |
| `country` | string | نعم | بعد إزالة المسافات ليس فارغاً؛ اسم الدولة القياسي؛ حتى 100 حرفاً | `VARCHAR(100) NOT NULL` |
| `location` | string أو null | لا | وصف الموقع؛ لا حد أقصى في العقد | `TEXT` |
| `latitude` | number أو null | لا | من -90 إلى 90 شاملين | `DOUBLE PRECISION` + CHECK |
| `longitude` | number أو null | لا | من -180 إلى 180 شاملين | `DOUBLE PRECISION` + CHECK |
| `aircraft_make` | string أو null | لا | حتى 150 حرفاً؛ قص المسافات الطرفية | `VARCHAR(150)` |
| `aircraft_model` | string أو null | لا | حتى 150 حرفاً؛ قص المسافات الطرفية | `VARCHAR(150)` |
| `injury_severity` | string أو null | لا | إحدى القيم `Fatal`, `Non-Fatal`, `Incident` | `VARCHAR(50)` |
| `fatal_injuries` | integer أو null | لا | عدد صحيح لا يقل عن صفر؛ يُحوّل null إلى 0 قبل التخزين | `INTEGER DEFAULT 0` + CHECK |
| `serious_injuries` | integer أو null | لا | عدد صحيح لا يقل عن صفر؛ يُحوّل null إلى 0 قبل التخزين | `INTEGER DEFAULT 0` + CHECK |
| `minor_injuries` | integer أو null | لا | عدد صحيح لا يقل عن صفر؛ يُحوّل null إلى 0 قبل التخزين | `INTEGER DEFAULT 0` + CHECK |

تقبل قواعد `number` أعداد JSON دون تحويلها من نص؛ وترفض Boolean. تُرفض
الإحداثيات غير القابلة للتحويل أو الخارجة عن النطاق. لا يقتطع أي مكوّن نصوصاً
أطول من حد العمود؛ تُرفض الرسالة وتُوجّه إلى `crashes.dlq`.

## 3. التحويل من بيانات NTSB

المصدر Access يوزع معلومات الحادث على `events` و`aircraft` و`injury`. التحويل
إلى هذا العقد يتم قبل نشر الحدث المنظف:

| حقل العقد | المصدر/التحويل |
|---|---|
| `event_id` | `events.ev_id` كما هو نصاً؛ لا تُنشئ معرفاً بديلاً عند غيابه |
| `event_date` | `events.ev_date` إلى تاريخ ISO `YYYY-MM-DD` |
| `event_time` | `events.ev_time` كعدد HHMM إلى `HH:MM:SS`؛ المفقود أو غير الصالح يصبح null |
| `country` | `events.ev_country` إلى اسم الدولة القياسي بالإنجليزية؛ لا ترسل رموز المصدر مثل `USA` كاسم دولة ولا تستخدم `Unknown` للقيمة المفقودة |
| `location` | دمج `events.ev_city` و`events.ev_state` المتاحين في وصف نصي؛ كلاهما مفقود يعني null |
| `latitude`, `longitude` | تحويل إحداثيات المصدر النصية إلى أعداد عشرية بعد فك تنسيقها والتحقق من النطاق؛ غير المتاح أو غير القابل للتحويل يصبح null |
| `aircraft_make`, `aircraft_model` | سجل الطائرة المرتبط بـ `ev_id`؛ يستخدم `Aircraft_Key = 1` كاختيار Sprint 1 عند تعدد الطائرات |
| `injury_severity` | تطبيع `events.ev_highest_injury` إلى `Fatal`, `Non-Fatal`, `Incident` أو null إذا لم يوجد تصنيف صالح |
| أعداد الإصابات | `events.inj_tot_f`, `inj_tot_s`, `inj_tot_m` كأعداد صحيحة غير سالبة؛ المفقود يصبح 0 وفق عقد التخزين الحالي |

أي استثناء في تحويل قيمة مطلوبة، أو أي قيمة لا تحقق المخطط الآلي، يجعل الحدث
غير صالح. لا تُخمن قيمة `country` ولا تُحوّل قيمة نصية خاطئة إلى صفر بصمت.

## 4. مسؤولية التحقق والتعامل مع الرفض

1. **Producer:** يصدر الحقول القياسية بعد التطبيع. يحتفظ NiFi برسالة المصدر كما
   وصلت إلى `crashes.raw` حتى يمكن تتبع السجل المرفوض.
2. **NiFi:** يحول سجل المصدر إلى شكل العقد، ويتحقق من الحقول والأنواع والنطاقات
   والأطوال. الصالح فقط يذهب إلى `crashes.cleaned`؛ غير الصالح يذهب إلى
   `crashes.dlq` مع الحمولة الأصلية وسبب واضح.
3. **Spark:** يطبق schema مطابقاً للعقد كتحقق دفاعي. إذا وصل حدث غير صالح إلى
   `crashes.cleaned`، يرسله إلى `crashes.dlq` ولا يمرره إلى PostgreSQL.
4. **PostgreSQL:** يفرض المفتاح والحقول المطلوبة وقيود النطاق وأعداد الإصابات.
   أخطاء العقد يجب أن تُعالج قبل الكاتب حتى لا تفشل دفعة Spark كاملة.

يجب أن يحتوي سجل DLQ على الرسالة الخام وسبب الرفض، وألا يحتوي على كلمة مرور أو
بيانات اتصال سرية.

## 5. التوافق مع المكونات

| المكوّن | التوافق المطلوب |
|---|---|
| Producer | يخرج JSON مطابقاً للمخطط؛ `event_id`, `event_date`, `country` مطلوبة |
| NiFi | تحويل الحقول من مصدر NTSB والتحقق من المخطط والتوجيه بين cleaned وDLQ |
| Spark | أنواع StructType مطابقة، والتحقق من القواعد قبل الكتابة |
| PostgreSQL | الأعمدة والأنواع والقيود موثقة في [`database_schema.md`](../database/database_schema.md) |

تغييرات أسماء الحقول أو أنواعها أو قواعدها تعد تغييراً كاسراً. يراجعها مهندسو
البيانات وقاعدة البيانات وNiFi/Spark وقائد الفريق قبل تحديث المخطط وتطبيقه على
المكونات. لا تعني هذه الوثيقة وحدها الحصول على موافقات أصحاب البطاقة.

## 6. عينات واختبار المخطط

- [`valid_sample.json`](samples/valid_sample.json): حدث صالح مطابق للمخطط.
- [`invalid_sample.json`](samples/invalid_sample.json): حدث مرفوض بسبب دولة
  مطلوبة مفقودة، وتاريخ غير صالح، وإحداثي خارج النطاق، وعدد إصابات سالب.
- [`data_contract.schema.json`](data_contract.schema.json): JSON Schema draft
  2020-12 الذي تستخدمه اختبارات العقد.

شغّل اختبارات العقد من جذر المشروع بعد تثبيت متطلبات الاختبار:

```powershell
python -m pip install -r tests/requirements.txt
python -m pytest tests/integration/test_data_contract.py -v
```
