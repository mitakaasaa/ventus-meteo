# Прогоны 18–19.12.2026: 10k и 30k синтетических станций

Разбор — [ANALYSIS.md](ANALYSIS.md).

- Сборка: master 2777acf + #23 (b8ef13f) + #24 (ff3fe1c), release с frame pointers.
- Сценарии — `deploy/loadtest/scenarios/run.sh` (10k — целиком, 30k — `SKIP_S6=1 S2_MIN=30`) и `s6.sh` (`10k/s6-clean`). Смесь 10/40/50, seed 1, 50 пользовательских правил + 3 системных.
- `30k-after` — замер после исправления узких мест 1 и 2 (ветка `stage5-delivery`, release с frame pointers, без perf): `deploy/loadtest/scenarios/rerun.sh` с `N=30000 TAG=30k START_AT=2026-12-19T21:11:40Z` — на той же БД `ventus_load_30k`, ровно через час после остановки прошлого прогона: S3 (старт после простоя) 15 мин → S2 60 мин (с часом пик 22:00) → S5. Сравнивать с `30k/s3` (S3 тот же), `30k/s2` (ровная работа, без часа пик: он — в `30k/s3`, 20:00) и `30k/s5`.
- Ноутбук засыпал дважды: в простое S3 у 10k (простой стал 1 ч 18 мин) и посреди `10k/s6` — этот S6 испорчен (`weatherd` стоял 14,6 ч, потом догонял), правильный — `10k/s6-clean`.

Что в каталоге каждого размера:

- `timeline.txt` — когда начался и кончился каждый сценарий, окна perf, рестарты.
- `s1` … `s6`, `heaptrack`, `s6-clean/rules50`, `s6-clean/rules0` — `loadtest observe`: `summary.md` (итог), `samples.csv` (процесс, `/healthz`, БД — снимки), `latency.csv` (каждое сообщение MQTT и запись опроса в БД с задержкой); в `s4` ещё `api.md` (`loadtest api`).
- `weatherd*.log` — лог weatherd без цвета; из строк `event queue full` (по одной на каждое выброшенное событие, до 148 тыс. за минуту) оставлена последняя в каждой минуте — счёт `dropped_total` в ней накопительный.
- `stats.md`, `stats.csv` — счётчики weatherd по сценариям (`analyze.py`).
- `flame-<окно>.svg`, `top-<окно>.txt` — флеймграфы и самые дорогие функции по окнам perf (`flame.sh`).
- `system.csv` — CPU и память Postgres и брокера стенда, свободная память машины, раз в 15 с.
- `10k/heap-peak.svg`, `10k/heaptrack-peaks.txt` — пик кучи под heaptrack.
- `*.observe.log`, `setup*.log`, `s4.api.log` — вывод команд стенда.

Не сохранено: ключи стенда, `perf.data` и данные heaptrack (без того же бинарника не прочитать), `perf-*.folded` (из них сделаны флеймграфы), `api.csv` (каждый запрос `loadtest api`, 25–60 МБ).
