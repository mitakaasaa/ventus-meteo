# Счётчики weatherd по фазам

## S1 (17:50:35–18:05:35)

- processor: 15 периодов, пачек 90, наблюдений 6798361, событий 180715; занят 1.5 % времени (пачки 1.1 %, refresh 0.3 %); самая долгая пачка 854 мс, refresh 57 мс, запрос API 6 мс
- writer: строк 6993871 (8054/с), событий 82145, отвергнуто 0/0, выброшено 0/97080; сбросов 103, БД занята 48.6 % времени, самый долгий сброс 6477 мс, в буфере макс 0
- publisher: отдано 1085949 (1207/с), ключей станций 30000, правил 180503, очередь макс: значения 11213, состояния 0, события 0; не подключён в 0 периодах

## S2 (18:05:35–18:35:36)

- processor: 30 периодов, пачек 29, наблюдений 127092, событий 8019; занят 0.4 % времени (пачки 0.2 %, refresh 0.1 %); самая долгая пачка 143 мс, refresh 61 мс, запрос API 9 мс
- writer: строк 127049 (71/с), событий 9273, отвергнуто 0/0, выброшено 0/0; сбросов 58, БД занята 0.6 % времени, самый долгий сброс 393 мс, в буфере макс 4420
- publisher: отдано 901648 (501/с), ключей станций 30000, правил 186173, очередь макс: значения 22877, состояния 0, события 0; не подключён в 0 периодах

## S3 (19:56:37–20:11:37)

- processor: 14 периодов, пачек 19, наблюдений 444431, событий 177121; занят 1.6 % времени (пачки 1.3 %, refresh 0.2 %); самая долгая пачка 3062 мс, refresh 70 мс, запрос API 5 мс
- writer: строк 397820 (474/с), событий 37885, отвергнуто 0/0, выброшено 0/139236; сбросов 36, БД занята 3.3 % времени, самый долгий сброс 6499 мс, в буфере макс 0
- publisher: отдано 1094954 (1304/с), ключей станций 30000, правил 257012, очередь макс: значения 246729, состояния 0, события 0; не подключён в 0 периодах

## S4 (18:35:36–18:46:36)

- processor: 11 периодов, пачек 10, наблюдений 43858, событий 2514; занят 63.7 % времени (пачки 0.2 %, refresh 0.1 %); самая долгая пачка 173 мс, refresh 50 мс, запрос API 140 мс
- writer: строк 48211 (73/с), событий 2750, отвергнуто 0/0, выброшено 0/0; сбросов 22, БД занята 0.9 % времени, самый долгий сброс 575 мс, в буфере макс 0
- publisher: отдано 309771 (469/с), ключей станций 30000, правил 187542, очередь макс: значения 19217, состояния 0, события 0; не подключён в 0 периодах

## S5 (18:46:36–18:56:36)

- processor: 10 периодов, пачек 10, наблюдений 43011, событий 2597; занят 0.4 % времени (пачки 0.2 %, refresh 0.1 %); самая долгая пачка 146 мс, refresh 68 мс, запрос API 5 мс
- writer: строк 38795 (65/с), событий 2359, отвергнуто 0/0, выброшено 0/0; сбросов 18, БД занята 0.5 % времени, самый долгий сброс 391 мс, в буфере макс 4334
- publisher: отдано 728628 (1214/с), ключей станций 30000, правил 188926, очередь макс: значения 152907, состояния 0, события 0; не подключён в 0 периодах

## Вехи, предупреждения и ошибки

```
weatherd-s3.log +    0.0 s WARN synthetic provider: data for load tests only   { minute: 10, ten_minutes: 40, hourly: 50 } {'stations': '30000', 'mix': 'Mix', 'seed': '1'}
weatherd-s3.log +    0.2 s collected periods loaded    18:55:00 UTC  17:56:00 UTC depth_hours=26 covered_minutes=1499 last=2026-12-19 earlier=2026-12-18 elapsed_ms=132
weatherd-s3.log +   14.1 s WARN slow statement: execution time exceeded alert threshold  db. {'summary': '"SELECT DISTINCT ON (o.station_id) …"', 'statement': '"\\n\\n\\n            SELECT DISTINCT ON (o.station_id)\\n                o.station_id, o.observed_at, o.source, o.fetched_at,\\n    
weatherd-s3.log +   14.2 s hot state restored from database stations=30000
weatherd-s3.log +   32.5 s WARN slow statement: execution time exceeded alert threshold  db.metric!\", o.observed_at, o.fetched_at,\n                    {'summary': '"SELECT s.id AS station_id, …"', 'statement': '"\\n\\n\\n            SELECT s.id AS station_id, m.name AS \\"', 'rows_affected': '2136000', 'rows_returned': '2136000', 'elapsed': '18.0215
weatherd-s3.log +   46.6 s rule windows restored from database observations=6678081 elapsed_ms=13925
weatherd-s3.log +   47.2 s rules loaded rules=53 broken=0 rule_states=94010 closed_rule_states=0 retired_rule_states=0 stale_rule_states=74866
weatherd-s3.log +   47.2 s http api listening addr=127.0.0.1:8090
weatherd-s3.log +   49.8 s caught up, going live 
weatherd-s3.log +   57.5 s ERROR event queue full, oldest events dropped {'dropped': '1', 'dropped_total': '148024', 'queued': '10000'}
weatherd-s3.log +   59.5 s ERROR storage event buffer full, oldest events dropped {'dropped': '139236', 'dropped_total': '139236', 'buffered': '10000'}
weatherd.log +    0.0 s WARN synthetic provider: data for load tests only   { minute: 10, ten_minutes: 40, hourly: 50 } {'stations': '30000', 'mix': 'Mix', 'seed': '1'}
weatherd.log +    0.0 s collected periods loaded depth_hours=26 covered_minutes=0 elapsed_ms=5
weatherd.log +    0.0 s hot state restored from database stations=0
weatherd.log +    0.1 s rule windows restored from database observations=0 elapsed_ms=10
weatherd.log +    0.1 s rules loaded rules=53 broken=0 rule_states=0 closed_rule_states=0 retired_rule_states=0 stale_rule_states=0
weatherd.log +    0.1 s http api listening addr=127.0.0.1:8090
weatherd.log +    1.9 s ERROR event queue full, oldest events dropped {'dropped': '1', 'dropped_total': '48451', 'queued': '10000'}
weatherd.log +    5.2 s ERROR storage event buffer full, oldest events dropped {'dropped': '48451', 'dropped_total': '48451', 'buffered': '10000'}
weatherd.log +  422.6 s missed history is filled 
weatherd.log +  626.8 s ERROR event queue full, oldest events dropped {'dropped': '1', 'dropped_total': '82550', 'queued': '10000'}
weatherd.log +  627.9 s ERROR storage event buffer full, oldest events dropped {'dropped': '34099', 'dropped_total': '82550', 'buffered': '10000'}
weatherd.log +  690.2 s ERROR event queue full, oldest events dropped {'dropped': '1', 'dropped_total': '97080', 'queued': '10000'}
weatherd.log +  690.8 s ERROR storage event buffer full, oldest events dropped {'dropped': '14530', 'dropped_total': '97080', 'buffered': '10000'}
weatherd.log + 3481.3 s WARN mqtt connection lost  state: Connection closed by peer abruptly {'error': 'Mqtt', 'host': 'localhost', 'port': '1884', 'failures': '1', 'retry_in_ms': '1000'}
weatherd.log + 3482.3 s WARN mqtt connection failed  state: Mqtt serialization/deserialization error: IO: Connection reset by peer (os error 104) {'error': 'Mqtt', 'host': 'localhost', 'port': '1884', 'failures': '2', 'retry_in_ms': '2000'}
```
