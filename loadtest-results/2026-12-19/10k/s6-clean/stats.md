# Счётчики weatherd по фазам

## rules0 (17:30:07–17:50:07)

- processor: 20 периодов, пачек 19, наблюдений 27884, событий 72; занят 0.1 % времени (пачки 0.0 %, refresh 0.0 %); самая долгая пачка 12 мс, refresh 10 мс, запрос API 3 мс
- writer: строк 27884 (23/с), событий 72, отвергнуто 0/0, выброшено 0/0; сбросов 38, БД занята 0.3 % времени, самый долгий сброс 172 мс, в буфере макс 1510
- publisher: отдано 193330 (161/с), ключей станций 10000, правил 107264, очередь макс: значения 750, состояния 0, события 0; не подключён в 0 периодах

## rules50 (17:05:06–17:25:06)

- processor: 20 периодов, пачек 19, наблюдений 27700, событий 1824; занят 0.2 % времени (пачки 0.1 %, refresh 0.1 %); самая долгая пачка 72 мс, refresh 39 мс, запрос API 2 мс
- writer: строк 27700 (23/с), событий 1824, отвергнуто 0/0, выброшено 0/0; сбросов 38, БД занята 0.3 % времени, самый долгий сброс 160 мс, в буфере макс 1469
- publisher: отдано 196224 (164/с), ключей станций 10000, правил 107236, очередь макс: значения 6070, состояния 0, события 0; не подключён в 0 периодах

## Вехи, предупреждения и ошибки

```
weatherd.log +    0.0 s WARN synthetic provider: data for load tests only   { minute: 10, ten_minutes: 40, hourly: 50 } {'stations': '10000', 'mix': 'Mix', 'seed': '1'}
weatherd.log +    0.1 s collected periods loaded    16:22:00 UTC  14:23:00 UTC depth_hours=26 covered_minutes=1559 last=2026-12-19 earlier=2026-12-18 elapsed_ms=52
weatherd.log +    4.1 s WARN slow statement: execution time exceeded alert threshold  db. {'summary': '"SELECT DISTINCT ON (o.station_id) …"', 'statement': '"\\n\\n\\n            SELECT DISTINCT ON (o.station_id)\\n                o.station_id, o.observed_at, o.source, o.fetched_at,\\n    
weatherd.log +    4.1 s hot state restored from database stations=10000
weatherd.log +   11.4 s WARN slow statement: execution time exceeded alert threshold  db.metric!\", o.observed_at, o.fetched_at,\n                    {'summary': '"SELECT s.id AS station_id, …"', 'statement': '"\\n\\n\\n            SELECT s.id AS station_id, m.name AS \\"', 'rows_affected': '712000', 'rows_returned': '712000', 'elapsed': '6.6658801
weatherd.log +   15.7 s rule windows restored from database observations=2225140 elapsed_ms=4258
weatherd.log +   15.9 s rules loaded rules=53 broken=0 rule_states=95456 closed_rule_states=0 retired_rule_states=0 stale_rule_states=0
weatherd.log +   15.9 s http api listening addr=127.0.0.1:8090
weatherd.log +   15.9 s missed history is filled 
weatherd.log +   16.4 s ERROR event queue full, oldest events dropped {'dropped': '1', 'dropped_total': '9012', 'queued': '10000'}
weatherd.log +   17.1 s ERROR storage event buffer full, oldest events dropped {'dropped': '9012', 'dropped_total': '9012', 'buffered': '10000'}
weatherd.log + 2261.7 s ERROR storage event buffer full, oldest events dropped {'dropped': '15712', 'dropped_total': '24724', 'buffered': '10000'}
weatherd.log + 2261.9 s ERROR event queue full, oldest events dropped {'dropped': '1', 'dropped_total': '24724', 'queued': '10000'}
weatherd.log + 2324.5 s ERROR storage event buffer full, oldest events dropped {'dropped': '853', 'dropped_total': '25577', 'buffered': '10000'}
weatherd.log + 2324.5 s ERROR event queue full, oldest events dropped {'dropped': '1', 'dropped_total': '25577', 'queued': '10000'}
weatherd.log + 3736.7 s ERROR event queue full, oldest events dropped {'dropped': '1', 'dropped_total': '87663', 'queued': '10000'}
weatherd.log + 3738.5 s WARN slow statement: execution time exceeded alert threshold  db. {'summary': '"INSERT INTO event ( …"', 'statement': '"\\n\\n\\n        INSERT INTO event (\\n            id, station_id, rule, transition, reason, observed_at, fetched_at, source, metric,\\n          
```
