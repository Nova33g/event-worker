#!/usr/bin/env bash
# تحقق آلي بعد أي نشر للـWorker.
# الاستخدام:
#   ./verify-deploy.sh --save /tmp/event-baseline.json     # قبل النشر: خد بصمة
#   ./verify-deploy.sh /tmp/event-baseline.json            # بعد النشر: قارن
# بيرجع 0 لو كل حاجة زي ما هي، و1 لو البيانات ناقصة (ساعتها ارجع للنسخة السابقة فورًا).
set -u
API="${API:-https://event-core.omommemo0.workers.dev}"

fetch_status() {
  curl -fsS "$API/api/status" 2>/dev/null
}

if [ "${1:-}" = "--save" ]; then
  OUT="${2:-/tmp/event-baseline.json}"
  ST=$(fetch_status) || { echo "✗ مش قادر أقرأ /api/status"; exit 1; }
  printf '%s' "$ST" | python3 -c '
import json,sys
s=json.load(sys.stdin)
rooms=s.get("rooms") or []
print(json.dumps({
  "initialized": bool(s.get("initialized")),
  "rooms_count": len(rooms),
  "room_ids": sorted([r.get("id") for r in rooms if r.get("id")]),
}, ensure_ascii=False))
' > "$OUT"
  echo "✓ البصمة اتحفظت في $OUT:"
  cat "$OUT"
  echo
  exit 0
fi

BASE="${1:-}"
if [ -z "$BASE" ] || [ ! -f "$BASE" ]; then
  echo "الاستخدام: $0 --save <file>  |  $0 <baseline-file>"
  exit 2
fi

ST=$(fetch_status) || { echo "✗ /api/status مش راجع 200 — النشر كسر حاجة. ارجع للنسخة السابقة."; exit 1; }

printf '%s' "$ST" | BASE_FILE="$BASE" python3 -c '
import json, os, sys
cur = json.load(sys.stdin)
base = json.load(open(os.environ["BASE_FILE"]))
rooms = cur.get("rooms") or []
cur_ids = sorted([r.get("id") for r in rooms if r.get("id")])
problems = []
if base.get("initialized") and not cur.get("initialized"):
    problems.append("initialized رجع false — مساحة الـHub اتمسحت")
if len(rooms) < base.get("rooms_count", 0):
    problems.append("عدد الغرف قلّ: " + str(len(rooms)) + " < " + str(base.get("rooms_count")))
missing = [r for r in base.get("room_ids", []) if r not in cur_ids]
if missing:
    problems.append("غرف ناقصة: " + ", ".join(missing))
if problems:
    print("✗ النشر مش سليم:")
    for p in problems:
        print("  - " + p)
    print("  ارجع للنسخة السابقة من Deployments في اللوحة فورًا.")
    sys.exit(1)
print("✓ سليم: initialized=" + str(cur.get("initialized")) + " · غرف=" + str(len(rooms)))
' 
