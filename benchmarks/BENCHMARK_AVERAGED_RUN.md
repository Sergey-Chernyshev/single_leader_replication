# Averaged Benchmark Run (One Command)

Этот документ описывает запуск матрицы бенчмарков с прогревом, повторениями и автоматической отрисовкой графиков.

## Что делает запуск

Скрипт `benchmarks/run_matrix_averaged.sh`:

1. Выполняет `warmup` перед каждым сценарием (warmup не попадает в итоговый CSV).
2. Запускает каждый сценарий `REPEATS` раз.
3. Пишет сырые результаты в `benchmarks/results_averaged_raw.csv`.
4. Строит агрегированную таблицу `mean/std` в `benchmarks/results_averaged_summary.csv`.
5. Рисует графики в `benchmarks/plots_avg`.

## Подготовка

Убедись, что 3 ноды уже запущены:

- `n1` на `127.0.0.1:8001`
- `n2` на `127.0.0.1:8002`
- `n3` на `127.0.0.1:8003`

Установи зависимости для построения графиков:

```bash
python3 -m venv /Users/se.chernyshev/single_leader_replication/.venv
source /Users/se.chernyshev/single_leader_replication/.venv/bin/activate
python -m pip install --upgrade pip
pip install --trusted-host pypi.org --trusted-host files.pythonhosted.org --trusted-host pypi.python.org matplotlib
```

## Один запуск всего пайплайна

```bash
cd /Users/se.chernyshev/single_leader_replication
bash benchmarks/run_matrix_averaged.sh
```

## Кастомизация (через env)

Пример более короткого запуска:

```bash
cd /Users/se.chernyshev/single_leader_replication
REPEATS=3 TOTAL_OPS=3000 WARMUP_OPS=1000 THREADS=2 SLEEP_SEC=10 bash benchmarks/run_matrix_averaged.sh
```

Поддерживаемые переменные:

- `NODES` (default: `n1=127.0.0.1:8001,n2=127.0.0.1:8002,n3=127.0.0.1:8003`)
- `LEADER` (default: `n1`)
- `THREADS` (default: `2`)
- `TOTAL_OPS` (default: `5000`)
- `WARMUP_OPS` (default: `1000`)
- `REPEATS` (default: `5`)
- `SLEEP_SEC` (default: `10`)
- `RAW_OUT` (default: `benchmarks/results_averaged_raw.csv`)
- `SUMMARY_OUT` (default: `benchmarks/results_averaged_summary.csv`)
- `PLOTS_OUT` (default: `benchmarks/plots_avg`)

## Что получится на выходе

1. `benchmarks/results_averaged_raw.csv`  
Сырые результаты всех повторов.

2. `benchmarks/results_averaged_summary.csv`  
Агрегированные результаты по ключу `(mode, rf, k, putRatio)`:
- число сэмплов,
- `throughput` mean/std,
- `avgMs` mean/std,
- `p95Ms` mean/std,
- `p99Ms` mean/std,
- `errorOps` mean/std.

3. `benchmarks/plots_avg/*.png`  
Графики:
- `throughput_mode_rf3_pr0_8_avg.png`
- `throughput_mode_rf3_pr0_2_avg.png`
- `sync_throughput_vs_rf_avg.png`
- `sync_avgms_vs_rf_avg.png`
- `sync_p95ms_vs_rf_avg.png`
- `avgms_mode_rf3_avg.png`
- `p95ms_mode_rf3_avg.png`
- `p99ms_mode_rf3_avg.png`
- `errors_by_mode_avg.png`
