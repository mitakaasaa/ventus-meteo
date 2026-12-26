# Счётчики weatherd по фазам

## S2 (21:26:43–22:26:43)

- processor: 60 периодов, пачек 58, наблюдений 267637, событий 26318; занят 0.3 % времени (пачки 0.2 %, refresh 0.1 %); самая долгая пачка 342 мс, refresh 61 мс, запрос API 6 мс
- writer: строк 267637 (74/с), событий 26318, отвергнуто 0/0, выброшено 0/0; сбросов 116, БД занята 0.5 % времени, самый долгий сброс 1170 мс, в буфере макс 4640
- publisher: отдано 1946666 (541/с), ключей станций 30000, правил 280233, очередь макс: значения 33425, состояния 280, события 116; не подключён в 0 периодах

## S3 (21:11:42–21:26:43)

- processor: 14 периодов, пачек 19, наблюдений 445269, событий 157228; занят 1.1 % времени (пачки 1.0 %, refresh 0.1 %); самая долгая пачка 2070 мс, refresh 55 мс, запрос API 6 мс
- writer: строк 398115 (474/с), событий 157228, отвергнуто 0/0, выброшено 0/0; сбросов 36, БД занята 3.2 % времени, самый долгий сброс 5417 мс, в буфере макс 0
- publisher: отдано 1089726 (1297/с), ключей станций 30000, правил 267932, очередь макс: значения 0, состояния 0, события 0; не подключён в 0 периодах

## S5 (22:26:43–22:36:44)

- processor: 10 периодов, пачек 9, наблюдений 39956, событий 2123; занят 0.3 % времени (пачки 0.2 %, refresh 0.1 %); самая долгая пачка 119 мс, refresh 58 мс, запрос API 9 мс
- writer: строк 39956 (67/с), событий 2123, отвергнуто 0/0, выброшено 0/0; сбросов 18, БД занята 0.5 % времени, самый долгий сброс 323 мс, в буфере макс 4393
- publisher: отдано 832040 (1387/с), ключей станций 30000, правил 281095, очередь макс: значения 0, состояния 0, события 0; не подключён в 0 периодах

## Вехи, предупреждения и ошибки

```
weatherd.log +    0.0 s WARN synthetic provider: data for load tests only   { minute: 10, ten_minutes: 40, hourly: 50 } {'stations': '30000', 'mix': 'Mix', 'seed': '1'}
weatherd.log +    0.7 s collected periods loaded    20:10:00 UTC  19:11:00 UTC depth_hours=26 covered_minutes=1499 last=2026-12-19 earlier=2026-12-18 elapsed_ms=667
weatherd.log +   18.8 s WARN slow statement: execution time exceeded alert threshold  db. {'summary': '"SELECT DISTINCT ON (o.station_id) …"', 'statement': '"\\n\\n\\n            SELECT DISTINCT ON (o.station_id)\\n                o.station_id, o.observed_at, o.source, o.fetched_at,\\n    
weatherd.log +   18.8 s hot state restored from database stations=30000
weatherd.log +   34.7 s WARN slow statement: execution time exceeded alert threshold  db.metric!\", o.observed_at, o.fetched_at,\n                    {'summary': '"SELECT s.id AS station_id, …"', 'statement': '"\\n\\n\\n            SELECT s.id AS station_id, m.name AS \\"', 'rows_affected': '2136000', 'rows_returned': '2136000', 'elapsed': '15.4697
weatherd.log +   46.6 s rule windows restored from database observations=6677451 elapsed_ms=11736
weatherd.log +   47.0 s rules loaded rules=53 broken=0 rule_states=124499 closed_rule_states=0 retired_rule_states=0 stale_rule_states=85862
weatherd.log +   47.0 s http api listening addr=127.0.0.1:8090
weatherd.log +   49.1 s caught up, going live 
weatherd.log + 4621.1 s WARN mqtt connection lost  state: Connection closed by peer abruptly {'error': 'Mqtt', 'host': 'localhost', 'port': '1884', 'failures': '1', 'retry_in_ms': '1000'}
weatherd.log + 4622.1 s WARN mqtt connection failed  state: Mqtt serialization/deserialization error: IO: Connection reset by peer (os error 104) {'error': 'Mqtt', 'host': 'localhost', 'port': '1884', 'failures': '2', 'retry_in_ms': '2000'}
```
