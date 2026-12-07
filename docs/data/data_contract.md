# Unified Data Contract — العقد الموحد للبيانات

**النطاق:** هذا العقد يصف سجل الحادث الموحّد الذي ينتجه NiFi على `crashes.cleaned`، ويستهلكه Spark ويخزنه PostgreSQL. لا يصف الرسائل الأولية على `crashes.raw`.
**الحالة:** مسودة جاهزة لمراجعة وتوقيع أعضاء S1-07. لا تُعد معتمدة حتى يسجل أصحاب البطاقة موافقتهم.

هذا الملف يشرح القواعد للمهندسين. التعريف الآلي الملزم هو
[`data_contract.schema.json`](data_contract.schema.json)، والأمثلة القابلة للتحقق
موجودة في [`samples/`](samples/).

## 1. شكل الرسالة الموحّدة (`crashes.cleaned`)

كل رسالة ينشرها NiFi في `crashes.cleaned` تمثل حادثاً واحداً بصيغة JSON object.
أسماء الحقول snake_case وحساسة لحالة الأحرف. الحقول غير المذكورة في المخطط
مرفوضة؛ الحقول الاختيارية يجوز حذفها أو إرسالها بقيمة `null`. يطبق هذا الشرط
الصارم بعد أن يسقط NiFi خصائص المصدر الزائدة، ولا ينطبق على رسائل الاستيعاب
الأولية في `crashes.raw`.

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

## 3. تحويل NiFi من بيانات NTSB إلى العقد

ينشر Producer حمولة المصدر الأولية إلى `crashes.raw`. ويقرأ NiFi المصدر الذي يوزع
معلومات الحادث على `events` و`aircraft` و`injury`، ثم ينفذ التحويلات التالية قبل
نشر الحدث المنظف:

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

هذه التحويلات مسؤولية ETL في NiFi. أي قيمة مطلوبة مفقودة، أو قيمة لا يمكن
تطبيعها بأمان، أو حدث لا يحقق المخطط الآلي يجعل الحدث غير صالح. لا تُخمن قيمة
`country` ولا تُحوّل قيمة نصية خاطئة إلى صفر بصمت. يسقط NiFi أي أعمدة مصدر إضافية
ويتحقق من JSON الناتج مقابل `data_contract.schema.json` قبل نشره.

العينة `tests/integration/data/sample_accidents.json` مهيأة مسبقاً بهذا الشكل
الموحّد لاختبار التكامل؛ ليست رسالة مصدر خام ولا دليلاً على أن Producer ينفذ
تحويل NiFi.

## 4. مسؤولية التحقق والتعامل مع الرفض

1. **Producer:** يستخرج السجلات الأولية من NTSB ويبث حمولة المصدر إلى
   `crashes.raw`. لا يُشترط أن تطابق هذه الحمولة `data_contract.schema.json`، وقد
   تحتوي على أسماء أعمدة المصدر أو حقول إضافية.
2. **NiFi:** هو محرك ETL الرئيسي بين `crashes.raw` و`crashes.cleaned`: يحول
   الحقول، ويزيل المسافات الطرفية، ويوحد التاريخ والوقت والدولة والإحداثيات،
   ويسقط حقول المصدر الزائدة. ثم يتحقق من الرسالة الناتجة مقابل المخطط الصارم؛
   الصالح فقط يذهب إلى `crashes.cleaned`، وغير الصالح إلى `crashes.dlq` مع
   الحمولة الخام وسبب الرفض.
3. **Spark:** يطبق schema مطابقاً للعقد كتحقق دفاعي. إذا وصل حدث غير صالح إلى
   `crashes.cleaned`، يرسله إلى `crashes.dlq` ولا يمرره إلى PostgreSQL.
4. **PostgreSQL:** يفرض المفتاح والحقول المطلوبة وقيود النطاق وأعداد الإصابات.
   أخطاء العقد يجب أن تُعالج قبل الكاتب حتى لا تفشل دفعة Spark كاملة.

يجب أن يحتوي سجل DLQ على الرسالة الخام وسبب الرفض، وألا يحتوي على كلمة مرور أو
بيانات اتصال سرية.

## 5. التوافق مع المكونات

| المكوّن | التوافق المطلوب |
|---|---|
| Producer | يستخرج ويبث حمولة NTSB الأولية إلى `crashes.raw`؛ لا يطبق مخطط الحدث المنظف ولا يسقط أعمدة المصدر |
| NiFi | ETL الرئيسي: يحول حمولة `crashes.raw` ويصفّي الحقول إلى الـ13 المعتمدة، ثم يطبق المخطط ويوجه الصالح إلى `crashes.cleaned` وغير الصالح إلى `crashes.dlq` |
| Spark | أنواع StructType مطابقة، والتحقق من القواعد قبل الكتابة |
| PostgreSQL | الأعمدة والأنواع والقيود موثقة في [`database_schema.md`](../database/database_schema.md) |

المخطط الآلي يخص `crashes.cleaned` وحده. الخاصية `additionalProperties: false`
تمنع أي حقل زائد في خرج NiFi؛ لذلك يجب أن يسقط NiFi أعمدة المصدر غير الموجودة
في قائمة الحقول الثلاثة عشر قبل فحص العقد والنشر. لا يختبر ملف العينة الموحّد
شكل رسائل `crashes.raw`.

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
