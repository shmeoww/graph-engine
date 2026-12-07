#!/usr/bin/env bash
# Дымовой тест: проверяет систему, запущенную через docker compose.
# Запускается в CI после docker compose up -d, можно запустить и локально.
set -euo pipefail

BASE="${BASE_URL:-http://localhost:8000}"

# короткий помощник: достать поле из JSON-ответа
field() { python3 -c "import json,sys; print(json.load(sys.stdin)$1)"; }

echo "1. Ждём, пока координатор и оба узла будут готовы"
for attempt in $(seq 1 30); do
  if curl -fs "$BASE/health" > /tmp/health.json \
     && [ "$(field '["nodes"][0]["status"]' < /tmp/health.json)" = ok ] \
     && [ "$(field '["nodes"][1]["status"]' < /tmp/health.json)" = ok ]; then
    echo "   готово"
    break
  fi
  if [ "$attempt" = 30 ]; then echo "   система не поднялась"; exit 1; fi
  sleep 2
done

echo "2. Загружаем демо-граф одной транзакцией 2PC"
curl -fs -X POST "$BASE/demo/reset" > /tmp/demo.json
test "$(field '["vertices"]' < /tmp/demo.json)" = 12
test "$(field '["edges"]' < /tmp/demo.json)" = 14
echo "   12 вершин и 14 рёбер"

echo "3. Поиск по свойству опрашивает оба узла"
curl -fs -X POST "$BASE/query" -H "Content-Type: application/json" \
  -d '{"query": "MATCH (x:Person {city: \"Тула\"}) RETURN x"}' > /tmp/query.json
test "$(field '["result"]["count"]' < /tmp/query.json)" = 5
echo "   найдено 5 вершин"

echo "4. При отказе узла запрос получает 503"
curl -fs -X POST "$BASE/cluster/2/mode" -H "Content-Type: application/json" \
  -d '{"offline": true}' > /dev/null
code=$(curl -s -o /dev/null -w "%{http_code}" -X POST "$BASE/query" \
  -H "Content-Type: application/json" -d '{"query": "MATCH (x:Person) RETURN x"}')
curl -fs -X POST "$BASE/cluster/2/mode" -H "Content-Type: application/json" \
  -d '{"offline": false}' > /dev/null
test "$code" = 503
echo "   503 получен, узел возвращён в работу"

echo "5. Веб-интерфейс отдаётся координатором"
curl -fs "$BASE/" | grep -q "<html"
echo "   страница открывается"

echo "Дымовой тест пройден"