#!/usr/bin/env bash
set -euo pipefail

app() { docker compose exec -T app "$@"; }

initial=$(app python stream.py report)
app python -c 'import json,sys; assert json.loads(sys.argv[1])["events"] == 0, "Для прогона нужна пустая база"' "$initial"
printf '%s\n' 'Начальная база пуста.'

printf '\n%s\n' '1. Публикация шести сообщений'
app python stream.py produce

printf '\n%s\n' '2. Остановка после записи E-004'
if crash=$(app python stream.py consume --limit 6 --fail-after-db-event E-004); then
    printf '%s\n' 'Обработчик не остановился в контрольной точке' >&2
    exit 1
else
    result=$?
    printf '%s\n' "$crash"
    test "$result" -eq 75
fi
position=$(app python stream.py position)
test "$position" -eq 3
intermediate=$(app python stream.py report)
app python -c 'import json,sys; r=json.loads(sys.argv[1]); assert r["events"] == 4 and r["days"] == {"2026-11-26":2,"2026-11-27":1}, r' "$intermediate"
printf '%s\n' 'После остановки: 4 события в PostgreSQL, следующий offset Kafka — 3.'

printf '\n%s\n' '3. Восстановление той же группы'
resumed=$(app python stream.py consume --limit 3)
printf '%s\n' "$resumed"
printf '%s\n' "$resumed" | grep -q 'DB offset=3 event_id=E-004 result=duplicate'
test "$(app python stream.py position)" -eq 6
before=$(app python stream.py report)
printf '%s\n' "$before"
app python - "$before" <<'PY'
import json
import sys

result = json.loads(sys.argv[1])
assert result["events"] == 5 and result["late_events"] == 1, result
assert result["watermark_moscow"] == "2026-11-27T00:06+03:00", result
assert result["days"] == {"2026-11-26": 2, "2026-11-27": 2}, result
expected = [
    ("2026-11-26T23:50+03:00", True, 1, 0, 1),
    ("2026-11-26T23:55+03:00", True, 0, 1, 1),
    ("2026-11-27T00:05+03:00", False, 2, 0, 2),
]
actual = [(w["start"], w["closed"], w["on_time"], w["late"], w["total"]) for w in result["windows"]]
assert actual == expected, actual
print("Итоги и окна совпали с ожидаемыми.")
PY

printf '\n%s\n' '4. Повторное чтение журнала новой группой'
replayed=$(app python stream.py consume --group delivery-replay --limit 6)
printf '%s\n' "$replayed"
test "$(printf '%s\n' "$replayed" | grep -c 'result=duplicate')" -eq 6
test "$(app python stream.py report)" = "$before"
printf '%s\n' 'После replay: 5 уникальных событий, по 2 доставки за каждые сутки.'
