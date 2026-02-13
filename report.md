# Report: Single-Leader Replication

## Конфигурация стенда

- Язык/рантайм: Java 17+
- Размер кластера: 3 узла (`n1`, `n2`, `n3`)
- Режим бенчмарков: `threads=2`, `totalOps=1000`
- Репликационная задержка для бенчмарков: `0`
- Источник результатов: `benchmarks/results_stable.csv`

## Как воспроизвести результаты

Запуск отдельных сценариев и запись в стабильный CSV:

```bash
NODES='n1=127.0.0.1:8001,n2=127.0.0.1:8002,n3=127.0.0.1:8003'
OUT='benchmarks/results_stable.csv'

./gradlew --console=plain bootRun --args="benchmark --nodes $NODES --leader n1 --mode sync --rf 1 --threads 2 --putRatio 0.8 --totalOps 1000 --output $OUT"
```

Построение графиков:

```bash
python benchmarks/plot_results.py
```

## Графики И Интерпретация

### 1) Throughput по режимам при RF=3 (write-heavy, putRatio=0.8)

![Throughput RF3 Write Heavy](benchmarks/plots/throughput_mode_rf3_pr0_8.png)

Этот график сравнивает режимы репликации при преобладании записей. Видно ожидаемое соотношение: `ASYNC` быстрее `SEMI_SYNC`, а `SEMI_SYNC` быстрее `SYNC`, потому что у лидера меньше ожидания ACK в hot path.

### 2) Throughput по режимам при RF=3 (read-heavy, putRatio=0.2)

![Throughput RF3 Read Heavy](benchmarks/plots/throughput_mode_rf3_pr0_2.png)

Этот график показывает, как режимы ведут себя при преобладании чтений. Разница между режимами меньше, чем в write-heavy, так как больше операций `GET`, которые не требуют репликационного подтверждения.

### 3) SYNC: Throughput в зависимости от RF

![SYNC Throughput vs RF](benchmarks/plots/sync_throughputopssec_vs_rf.png)

График показывает влияние `RF` только для `SYNC`. Для write-heavy производительность снижается при росте `RF`, так как нужно подтверждение от большего числа реплик.

### 4) SYNC: Средняя задержка (avgMs) в зависимости от RF

![SYNC Avg Latency vs RF](benchmarks/plots/sync_avgms_vs_rf.png)

Этот график отражает среднюю задержку. При write-heavy `avgMs` выше, чем при read-heavy, потому что запись в `SYNC` блокируется ожиданием ACK.

### 5) SYNC: Хвостовая задержка (p95Ms) в зависимости от RF

![SYNC P95 vs RF](benchmarks/plots/sync_p95ms_vs_rf.png)

График показывает поведение хвостовой задержки для `SYNC`. Это важно для оценки стабильности SLA: даже если среднее небольшое, p95 фиксирует “плохие” запросы.

### 6) Средняя задержка по режимам при RF=3

![Avg Latency by Mode RF3](benchmarks/plots/avgms_mode_rf3.png)

Этот график сравнивает `avgMs` между `ASYNC`, `SEMI_SYNC`, `SYNC` при фиксированном `RF=3`. По write-heavy видно, что `ASYNC` минимизирует latency, `SEMI_SYNC` дает компромисс, `SYNC` дает самую высокую задержку.

### 7) p95 задержка по режимам при RF=3

![P95 Latency by Mode RF3](benchmarks/plots/p95ms_mode_rf3.png)

Этот график сравнивает tail latency p95 между режимами. Он подтверждает, что строгие гарантии подтверждения (`SYNC`) увеличивают хвост задержек относительно `ASYNC`.

### 8) p99 задержка по режимам при RF=3

![P99 Latency by Mode RF3](benchmarks/plots/p99ms_mode_rf3.png)

График p99 показывает самый “дальний хвост” задержек. Он нужен, чтобы оценить худшие запросы, которые не видны в среднем значении.

### 9) Ошибки по режимам

![Errors by Mode](benchmarks/plots/errors_by_mode.png)

Этот график проверяет валидность прогона. Для стабильного набора данных `errorOps` по всем режимам близок к нулю, значит метрики throughput/latency можно интерпретировать как корректные.

## Ключевые Выводы

1. При `RF=3` и write-heavy (`putRatio=0.8`) режимы ранжируются по скорости как `ASYNC > SEMI_SYNC > SYNC`.
2. При read-heavy (`putRatio=0.2`) разница между режимами уменьшается, так как большая часть операций не блокируется репликацией.
3. `SEMI_SYNC` дает практический компромисс: лучше консистентность, чем у `ASYNC`, и ниже задержки, чем у `SYNC`.
4. Нулевые `errorOps` подтверждают, что этот набор результатов пригоден для анализа.
