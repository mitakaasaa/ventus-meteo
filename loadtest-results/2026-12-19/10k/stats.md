# Счётчики weatherd по фазам

## S1 (21:59:51–22:14:51)

- processor: 15 периодов, пачек 90, наблюдений 2266693, событий 56380; занят 0.4 % времени (пачки 0.3 %, refresh 0.1 %); самая долгая пачка 290 мс, refresh 28 мс, запрос API 2 мс
- writer: строк 2332362 (2756/с), событий 44102, отвергнуто 0/0, выброшено 0/12207; сбросов 105, БД занята 15.2 % времени, самый долгий сброс 2014 мс, в буфере макс 0
- publisher: отдано 378218 (420/с), ключей станций 10000, правил 56326, очередь макс: значения 0, состояния 0, события 0; не подключён в 0 периодах

## S2 (22:14:51–23:14:52)

- processor: 60 периодов, пачек 58, наблюдений 89192, событий 26181; занят 0.2 % времени (пачки 0.1 %, refresh 0.0 %); самая долгая пачка 109 мс, refresh 33 мс, запрос API 3 мс
- writer: строк 89246 (25/с), событий 18394, отвергнуто 0/0, выброшено 0/7774; сбросов 116, БД занята 0.2 % времени, самый долгий сброс 402 мс, в буфере макс 1524
- publisher: отдано 676030 (188/с), ключей станций 10000, правил 79890, очередь макс: значения 6253, состояния 0, события 0; не подключён в 0 периодах

## S3 (00:54:01–01:09:02)

- processor: 14 периодов, пачек 19, наблюдений 171420, событий 35370; занят 0.5 % времени (пачки 0.4 %, refresh 0.0 %); самая долгая пачка 757 мс, refresh 29 мс, запрос API 1 мс
- writer: строк 156193 (186/с), событий 29972, отвергнуто 0/0, выброшено 0/5398; сбросов 36, БД занята 1.1 % времени, самый долгий сброс 1720 мс, в буфере макс 0
- publisher: отдано 381106 (454/с), ключей станций 10000, правил 89873, очередь макс: значения 0, состояния 0, события 0; не подключён в 0 периодах

## S4 (23:14:52–23:25:52)

- processor: 11 периодов, пачек 10, наблюдений 14472, событий 803; занят 40.3 % времени (пачки 0.1 %, refresh 0.0 %); самая долгая пачка 58 мс, refresh 23 мс, запрос API 39 мс
- writer: строк 14468 (22/с), событий 800, отвергнуто 0/0, выброшено 0/0; сбросов 20, БД занята 0.3 % времени, самый долгий сброс 190 мс, в буфере макс 1395
- publisher: отдано 100483 (152/с), ключей станций 10000, правил 80319, очередь макс: значения 8475, состояния 0, события 0; не подключён в 0 периодах

## S5 (23:25:52–23:35:52)

- processor: 10 периодов, пачек 10, наблюдений 14798, событий 819; занят 0.1 % времени (пачки 0.1 %, refresh 0.0 %); самая долгая пачка 63 мс, refresh 23 мс, запрос API 1 мс
- writer: строк 14814 (25/с), событий 808, отвергнуто 0/0, выброшено 0/0; сбросов 20, БД занята 0.2 % времени, самый долгий сброс 180 мс, в буфере макс 0
- publisher: отдано 267503 (446/с), ключей станций 10000, правил 80777, очередь макс: значения 0, состояния 0, события 0; не подключён в 0 периодах

## S6 (01:10:32–16:06:43)

- processor: 20 периодов, пачек 64, наблюдений 1375628, событий 5297; занят 0.2 % времени (пачки 0.1 %, refresh 0.0 %); самая долгая пачка 46 мс, refresh 7 мс, запрос API 3 мс
- writer: строк 1345637 (1121/с), событий 5297, отвергнуто 0/0, выброшено 0/0; сбросов 124, БД занята 5.8 % времени, самый долгий сброс 1970 мс, в буфере макс 1515
- publisher: отдано 425647 (355/с), ключей станций 10000, правил 92530, очередь макс: значения 45072, состояния 7521, события 0; не подключён в 0 периодах

## Вехи, предупреждения и ошибки

```
weatherd-heaptrack.log +    0.0 s WARN synthetic provider: data for load tests only   { minute: 10, ten_minutes: 40, hourly: 50 } {'stations': '10000', 'mix': 'Mix', 'seed': '1'}
weatherd-heaptrack.log +    6.2 s WARN slow statement: execution time exceeded alert threshold minute!\" …" db.minute!\"\n            FROM generate_series(\n   {'summary': '"SELECT m.minute AS \\"', 'statement': '"\\n\\n\\n            SELECT m.minute AS \\"', 'rows_affected': '1559', 'rows_returned': '1559', 'elapsed': '4.238819146s', 'elapsed_secs': '4.2388
weatherd-heaptrack.log +    6.2 s collected periods loaded    16:07:00 UTC  14:08:00 UTC depth_hours=26 covered_minutes=1559 last=2026-12-19 earlier=2026-12-18 elapsed_ms=4242
weatherd-heaptrack.log +   10.5 s WARN slow statement: execution time exceeded alert threshold  db. {'summary': '"SELECT DISTINCT ON (o.station_id) …"', 'statement': '"\\n\\n\\n            SELECT DISTINCT ON (o.station_id)\\n                o.station_id, o.observed_at, o.source, o.fetched_at,\\n    
weatherd-heaptrack.log +   10.7 s hot state restored from database stations=10000
weatherd-heaptrack.log +   13.0 s WARN slow statement: execution time exceeded alert threshold  db. {'summary': '"SELECT DISTINCT ON (station_id, …"', 'statement': '"\\n\\n\\n            SELECT DISTINCT ON (station_id, rule)\\n                id, station_id, rule, transition, reason, observed_at, fe
weatherd-heaptrack.log +   20.0 s WARN slow statement: execution time exceeded alert threshold  db.metric!\", o.observed_at, o.fetched_at,\n                    {'summary': '"SELECT s.id AS station_id, …"', 'statement': '"\\n\\n\\n            SELECT s.id AS station_id, m.name AS \\"', 'rows_affected': '712000', 'rows_returned': '712000', 'elapsed': '6.6470321
weatherd-heaptrack.log +   28.1 s rule windows restored from database observations=2225732 elapsed_ms=7771
weatherd-heaptrack.log +   28.5 s rules loaded rules=53 broken=0 rule_states=93264 closed_rule_states=0 retired_rule_states=0 stale_rule_states=0
weatherd-heaptrack.log +   28.5 s http api listening addr=127.0.0.1:8090
weatherd-heaptrack.log +   42.0 s missed history is filled 
weatherd-heaptrack.log +   46.9 s ERROR event queue full, oldest events dropped {'dropped': '1', 'dropped_total': '6651', 'queued': '10000'}
weatherd-heaptrack.log +   47.0 s ERROR storage event buffer full, oldest events dropped {'dropped': '55743', 'dropped_total': '55743', 'buffered': '10000'}
weatherd-heaptrack.log +   49.3 s ERROR event queue full, oldest events dropped {'dropped': '1', 'dropped_total': '55743', 'queued': '10000'}
weatherd-s3.log +    0.0 s WARN synthetic provider: data for load tests only   { minute: 10, ten_minutes: 40, hourly: 50 } {'stations': '10000', 'mix': 'Mix', 'seed': '1'}
weatherd-s3.log +    0.1 s collected periods loaded    23:35:00 UTC  22:54:00 UTC depth_hours=26 covered_minutes=1481 last=2026-12-18 earlier=2026-12-17 elapsed_ms=51
weatherd-s3.log +    3.3 s WARN slow statement: execution time exceeded alert threshold  db. {'summary': '"SELECT DISTINCT ON (o.station_id) …"', 'statement': '"\\n\\n\\n            SELECT DISTINCT ON (o.station_id)\\n                o.station_id, o.observed_at, o.source, o.fetched_at,\\n    
weatherd-s3.log +    3.3 s hot state restored from database stations=10000
weatherd-s3.log +    8.8 s WARN slow statement: execution time exceeded alert threshold  db.metric!\", o.observed_at, o.fetched_at,\n                    {'summary': '"SELECT s.id AS station_id, …"', 'statement': '"\\n\\n\\n            SELECT s.id AS station_id, m.name AS \\"', 'rows_affected': '712000', 'rows_returned': '712000', 'elapsed': '5.3262673
weatherd-s3.log +   12.3 s rule windows restored from database observations=2225344 elapsed_ms=3492
weatherd-s3.log +   12.5 s rules loaded rules=53 broken=0 rule_states=61962 closed_rule_states=0 retired_rule_states=0 stale_rule_states=30645
weatherd-s3.log +   12.5 s http api listening addr=127.0.0.1:8090
weatherd-s3.log +   13.3 s caught up, going live 
weatherd-s3.log +   13.3 s missed history is filled 
weatherd-s3.log +   13.3 s ERROR event queue full, oldest events dropped {'dropped': '1', 'dropped_total': '1181', 'queued': '10000'}
weatherd-s3.log +   15.3 s ERROR storage event buffer full, oldest events dropped {'dropped': '1181', 'dropped_total': '1181', 'buffered': '10000'}
weatherd-s3.log +   16.0 s ERROR event queue full, oldest events dropped {'dropped': '1', 'dropped_total': '15382', 'queued': '10000'}
weatherd-s3.log +   17.3 s ERROR storage event buffer full, oldest events dropped {'dropped': '4217', 'dropped_total': '5398', 'buffered': '10000'}
weatherd-s3.log +  913.2 s ERROR event queue full, oldest events dropped {'dropped': '1', 'dropped_total': '79468', 'queued': '10000'}
weatherd-s3.log +  914.6 s WARN slow statement: execution time exceeded alert threshold  db. {'summary': '"INSERT INTO event ( …"', 'statement': '"\\n\\n\\n        INSERT INTO event (\\n            id, station_id, rule, transition, reason, observed_at, fetched_at, source, metric,\\n          
weatherd-s3.log +53751.5 s WARN mqtt connection lost  state: Connection closed by peer abruptly {'error': 'Mqtt', 'host': 'localhost', 'port': '1884', 'failures': '1', 'retry_in_ms': '1000'}
weatherd-s3.log +53767.3 s ERROR publisher channel full, events not published {'count': '72'}
weatherd-s3.log +53767.3 s WARN publisher channel full or closed, freshness check postponed {}
weatherd-s3.log +53787.1 s ERROR publisher channel full, events not published {'count': '166'}
weatherd-s3.log +53787.1 s WARN publisher channel full or closed, freshness check postponed {}
weatherd-s3.log +53797.3 s ERROR publisher channel full, events not published {'count': '28'}
weatherd-s3.log +53797.3 s WARN publisher channel full or closed, freshness check postponed {}
weatherd-s3.log +53819.5 s ERROR publisher channel full, events not published {'count': '319'}
weatherd-s3.log +53819.5 s WARN publisher channel full or closed, freshness check postponed {}
weatherd-s3.log +53831.1 s caught up, going live 
weatherd.log +    0.0 s WARN synthetic provider: data for load tests only   { minute: 10, ten_minutes: 40, hourly: 50 } {'stations': '10000', 'mix': 'Mix', 'seed': '1'}
weatherd.log +    0.0 s collected periods loaded depth_hours=26 covered_minutes=0 elapsed_ms=4
weatherd.log +    0.0 s hot state restored from database stations=0
weatherd.log +    0.1 s rule windows restored from database observations=0 elapsed_ms=6
weatherd.log +    0.1 s rules loaded rules=53 broken=0 rule_states=0 closed_rule_states=0 retired_rule_states=0 stale_rule_states=0
weatherd.log +    0.1 s http api listening addr=127.0.0.1:8090
weatherd.log +    0.6 s ERROR event queue full, oldest events dropped {'dropped': '1', 'dropped_total': '9075', 'queued': '10000'}
weatherd.log +    1.6 s ERROR storage event buffer full, oldest events dropped {'dropped': '9075', 'dropped_total': '9075', 'buffered': '10000'}
weatherd.log +   64.1 s ERROR event queue full, oldest events dropped {'dropped': '1', 'dropped_total': '10234', 'queued': '10000'}
weatherd.log +   71.8 s ERROR storage event buffer full, oldest events dropped {'dropped': '1159', 'dropped_total': '10234', 'buffered': '10000'}
weatherd.log +  126.9 s ERROR event queue full, oldest events dropped {'dropped': '1', 'dropped_total': '12207', 'queued': '10000'}
weatherd.log +  128.1 s ERROR storage event buffer full, oldest events dropped {'dropped': '1973', 'dropped_total': '12207', 'buffered': '10000'}
weatherd.log +  128.7 s missed history is filled 
weatherd.log + 3684.6 s ERROR event queue full, oldest events dropped {'dropped': '1', 'dropped_total': '19981', 'queued': '10000'}
weatherd.log + 3685.0 s ERROR storage event buffer full, oldest events dropped {'dropped': '7774', 'dropped_total': '19981', 'buffered': '10000'}
weatherd.log + 5281.1 s WARN mqtt connection lost  state: Connection closed by peer abruptly {'error': 'Mqtt', 'host': 'localhost', 'port': '1884', 'failures': '1', 'retry_in_ms': '1000'}
```
