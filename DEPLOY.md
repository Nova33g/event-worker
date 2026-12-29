# النشر (محدّث ٢٩ ديسمبر ٢٠٢٦)

الحالة الحالية: **منشور وشغال**.

- اللوحة: https://getevent.pages.dev  (Cloudflare Pages، مشروع `getevent`)
- الـAPI والغرف: https://event-core.omommemo0.workers.dev  (Worker `event-core`)
- الـDurable Objects: `event-core_Hub` و `event-core_Room` (SQLite)
- المستودع: https://github.com/Nova33g/event-worker (فيه `worker.js` = الباندل، و`wrangler.toml`)

## ليه Pages + Worker منفصلين

Cloudflare ما بتنشرش Durable Objects جوه مشروع Pages. فاللوحة ستاتيك على Pages، والـAPI على Worker مستقل، واللوحة بتنادي عليه عبر `window.EVENT_API` (متزرّع في نسخة Pages من `index.html`). الـCORS مسموح للأصل `https://getevent.pages.dev` فقط (متغير `ALLOWED_ORIGIN`).

## النشر — خطوات إلزامية

الإعداد كله تعريفي في `wrangler.toml` (الـbindings + الميجريشن + الـvars + الـcompatibility date). **ممنوع النشر بالـAPI بـmetadata يدوي** — ده اللي مسح بيانات الـHub مرة.

### ١) قبل النشر: بصمة

```bash
./verify-deploy.sh --save /tmp/event-baseline.json
```

### ٢) بناء الباندل ورفعه على الريبو

```bash
npx esbuild src/index.js --bundle --format=esm --loader:.html=text --minify \
  --external:cloudflare:workers --outfile=dist/worker-bundle.js
cp dist/worker-bundle.js worker.js      # worker.js في الريبو = اللي بيتنشر
```

### ٣) النشر

`wrangler deploy` بس — من Cloudflare Workers Builds (مربوط بالريبو، بيقرأ `wrangler.toml`) أو من جهاز فيه `CLOUDFLARE_API_TOKEN`:

```bash
npx wrangler deploy
```

`wrangler.toml` بيقول `main = "worker.js"` و`no_bundle = true` — يعني بينشر الباندل اللي في الريبو زي ما هو، والربط والمتغيرات جايين من الملف مش من إيد.

**ملاحظة الميجريشن:** بلوك `[[migrations]]` معطّل (معلّق) في `wrangler.toml`، لأن السكربت الحالي اتعمل قبل كده والكلاسات موجودة، فلو اتبعت تاني Cloudflare بيرفض بـ`10074 Cannot apply new-sqlite-class migration to class that is already depended on`. لو عملت سكربت جديد من الصفر: فعّل البلوك في أول نشر، وبعدها علّقه تاني.

**اللوحة على Pages:**

```bash
npx wrangler pages deploy /tmp/site --project-name=getevent --branch=main
```

(/tmp/site = `public/index.html` بعد حقن `window.EVENT_API` + `pages/_worker.js` + `worker.js`.)

**التوكن:** `tools vault write-file --name 'Cloudflare instinct-deploy (Workers+Pages)' --key password` بيكتب التوكن في ملف خاص في الساندبوكس؛ يتحط في `CLOUDFLARE_API_TOKEN` جوه نفس الأمر وبعدين الملف يتمسح.

### ٤) بعد النشر: تحقق

```bash
./verify-deploy.sh /tmp/event-baseline.json
```

لازم يقول `✓ سليم` بنفس الغرف. لو قال `initialized=false` أو غرف ناقصة: **ارجع فورًا** للنسخة السابقة من Workers → Deployments → النسخة اللي قبل الأخيرة → Rollback، وبعدها حقّق تاني.

### ٥) Pages

اللوحة ستاتيك على Pages: `public/index.html` + `pages/_worker.js` + `worker.js` في zip واحد → Pages → Create deployment → رفع الـzip → Save and deploy.

## ملاحظات

- الإعداد الأول للوحة مفتوح ٢٤ ساعة من أول تشغيل (`setup_open_until` في Hub). لو قفل: انشر نسخة بـ`HUB_ID` جديد وده بيعمل مخزن جديد ويفتح الإعداد تاني.
- `HUB_ID` الحالي = `main`.
- بيانات التجربة القديمة معزولة في Hub باسم `verify` (مش مربوطة بأي لينك).
- الخطة المجانية: الاتصالات الدائمة تفضل WebSocket (hibernation)؛ long-poll للوكلاء اللي بتفتح طلب وتستنى.
