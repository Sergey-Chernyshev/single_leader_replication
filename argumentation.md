# Аргументация к защите ДЗ №3: Multi-Leader репликация

## 1. Архитектурные решения

### Почему VersionedKeyValueStore implements KeyValueStore?

Single-leader код (`DefaultReplicationCoordinator`) использует интерфейс `KeyValueStore` с методами `put(key, value)` и `get(key)`. Вместо того чтобы менять этот интерфейс и ломать обратную совместимость, `VersionedKeyValueStore` реализует его — методы `put/get/dump` работают без версий для single-mode, а для multi-mode есть дополнительные `putVersioned`, `putIfNewer`, `getVersioned`, `dumpVersioned`.

**Альтернатива:** можно было сделать общий интерфейс с версиями. Но это бы потребовало переписать весь single-leader код без выигрыша — в single-mode версии не нужны.

### Почему MultiLeaderReplicationCoordinator отдельный от DefaultReplicationCoordinator?

Single-leader координатор (`DefaultReplicationCoordinator`) управляет pending replications с retry, ожиданием ACK для sync/semi-sync, и PendingReplication с CAS. Multi-leader координатор проще: best-effort async доставка, нет ожидания ACK. Объединять их в один класс создаёт путаницу и нарушает Single Responsibility.

**Переключение:** `NodeRequestHandler.isMultiMode()` проверяет `ClusterConfig.mode()` и делегирует нужному координатору.

### Почему TopologyRouter вынесен в отдельный класс?

Разделение ответственности: Router решает **КУДА** отправить, Coordinator решает **КАК**. Каждая топология — один метод в ~15 строк. Легко добавить новую топологию, легко тестировать в изоляции.

---

## 2. Lamport Clock

### Базовые правила

```
При локальном PUT на leader:
  L := L + 1
  version := (L, nodeId)

При получении REPL_PUT с версией (remoteLamport, remoteNodeId):
  L := max(L, remoteLamport) + 1
  // но в хранилище сохраняется ПРИШЕДШАЯ версия, а не новый L
```

### Почему update() не используется для версии в хранилище?

`lamportClock.update(remoteLamport)` обновляет **локальный счётчик** узла, чтобы будущие операции получили корректный номер. Но в хранилище для ключа сохраняется **оригинальная версия** из сообщения (`event.version()`), а не новый локальный lamport. Это критично — иначе при применении одной и той же операции на разных узлах они бы создавали разные версии, и LWW-сравнение давало бы разные результаты.

### Почему lamport может совпасть на разных лидерах?

Если два лидера A и B оба имеют счётчик = 5 и одновременно получают PUT одного ключа, оба создадут lamport = 6. Это нормально — для этого есть tie-break по nodeId.

### Потокобезопасность

`LamportClock` использует `AtomicLong` с CAS-loop в `update()`:
```java
while (true) {
    long current = counter.get();
    long newValue = Math.max(current, remoteTimestamp) + 1;
    if (counter.compareAndSet(current, newValue)) return newValue;
}
```
Это гарантирует корректность при конкурентных tick/update вызовах.

---

## 3. Разрешение конфликтов (LWW)

### Правило сравнения

```
(l1, n1) > (l2, n2) если:
  l1 > l2  ИЛИ  (l1 == l2 И n1 > n2 лексикографически)
```

Реализовано в `VersionedValue.isNewerThan()`:
```java
if (this.lamport != other.lamport) return this.lamport > other.lamport;
return this.nodeId.compareTo(other.nodeId) > 0;
```

### Потокобезопасный putIfNewer

`VersionedKeyValueStore.putIfNewer()` использует CAS-loop с `ConcurrentHashMap.replace(key, expected, new)`:
1. Прочитать текущее значение
2. Если incoming не новее — return false
3. Если current == null → `putIfAbsent()` (CAS)
4. Если current != null → `replace(key, current, incoming)` (CAS)
5. Если CAS проиграл — retry

Это lock-free и корректно при конкурентных записях.

### Почему все узлы сходятся к одному значению?

Сравнение детерминированное — одна и та же пара версий всегда даёт один результат. Пример:
- node-1 записал `x = "A"` с версией (3, node-1)  
- node-2 записал `x = "B"` с версией (3, node-2)
- На КАЖДОМ узле: `(3, "node-2") > (3, "node-1")` → побеждает "B"
- После завершения репликации все узлы хранят "B"

---

## 4. Топологии

### Mesh (полносвязная)
- Origin-leader шлёт REPL_PUT **всем** остальным узлам.
- Получатели **не форвардят** дальше (выбран вариант "leader already sent to everyone").
- Самое быстрое схождение: 1 hop.
- Самый высокий трафик: N-1 сообщений на одну запись.

### Ring (кольцо)
- Узлы отсортированы по nodeId, каждый знает следующего.
- Каждый узел пересылает **только следующему** в кольце.
- Дедупликация по `operationId` предотвращает бесконечное хождение.
- Схождение: N-1 хопов (самое медленное).
- Если узел умер без `removeNode` — кольцо рвётся, узлы дальше по кольцу не получают обновлений.

### Star (звезда)
- Есть центральный узел (`setStarCenter`).
- Нецентральный → отправляет только центру.
- Центр → рассылает всем остальным.
- Схождение: 2 хопа (быстрее ring, медленнее mesh).
- **SPOF**: если центр упал — репликация полностью останавливается.

### Как дедупликация предотвращает петли в Ring?

`NodeRequestHandler.registerAndCheckDuplicate(operationId)` использует `ConcurrentHashMap<String, Long>` с TTL 5 минут. Когда сообщение обходит всё кольцо и возвращается к первому узлу, `operationId` уже в `seenOperationExpirations` → операция не применяется и не форвардится.

---

## 5. Демонстрационные сценарии

### Сценарий 1: Конфликт на одном ключе

**Что показать:** Два лидера записывают один ключ. Сначала расхождение, потом схождение.

**Почему побеждает конкретная версия:** Если lamport различается — побеждает больший. Если lamport одинаковый — побеждает узел с лексикографически большим nodeId (например, "node-2" > "node-1").

### Сценарий 2: Stale read

**Что показать:** `setReplicationDelayMs 3000 3000`, PUT на одном лидере, GET на другом узле — видим stale (null или старое значение). Через 3+ секунд — видим правильное значение.

**Почему:** Задержка репликации симулирует сетевую задержку. Система eventual consistent — гарантируется сходимость, но не мгновенная.

### Сценарий 3: Mesh vs Ring

**Что показать:** При mesh все узлы получают значение за 1 hop (быстро). При ring значение проходит по цепочке — дальние узлы получают позже.

**Ожидаемый результат:** В `getAll` сразу после PUT: mesh — все узлы имеют значение; ring — ближайшие имеют, дальние ещё нет.

### Сценарий 4: Star SPOF

**Что показать:** Убить процесс центрального узла. После этого PUT на другом лидере — данные остаются только на нём, репликация не работает.

### Сценарий 5: Ring break

**Что показать:** Убить узел в середине кольца без `removeNode`. PUT на узле ДО мёртвого — данные доходят до узлов между отправителем и мёртвым, но не дальше.

---

## 6. Бенчмарки — что ожидать

### Part A: Сравнение топологий

| Метрика | Mesh | Ring | Star |
|---------|------|------|------|
| Throughput (write-heavy) | Высокий | Средний | Средний |
| Latency | Низкая | Средняя | Средняя |
| Convergence | Самое быстрое | Самое медленное | Среднее |
| Network traffic | N-1 на запись | 1 на запись | 2 на запись |

**Почему mesh быстрее:** 1 hop, параллельная отправка всем. Но это N-1 TCP-соединений на каждый PUT.

**Почему ring медленнее:** N-1 последовательных хопов. Каждый хоп — новое TCP-соединение.

**Почему star средний:** 2 хопа (отправитель → центр → остальные). Но центр — bottleneck.

### Part B: Влияние конфликтности

- `keySpace=5`: 5 ключей, 32 потока → почти все записи конфликтуют. Много LWW-перезаписей.
- `keySpace=10000`: 10000 ключей → конфликты редки.

**Ожидание:** При малом keySpace throughput может быть чуть ниже из-за overhead конфликт-резолюшена (CAS-retry в `putIfNewer`). Но разница не будет огромной, т.к. CAS обычно выигрывает с первой попытки.

### Part C: Single-leader vs Multi-leader

- **single async RF=1:** Самый быстрый write throughput (нет ожидания ACK, нет конфликтов). Но single point of write.
- **single sync RF=3:** Медленнее из-за ожидания 2 ACK перед ответом клиенту.
- **multi mesh:** Несколько точек записи → потенциально выше совокупный write throughput. Но overhead на репликацию и конфликты.
- **multi star:** Как mesh, но с bottleneck на центре → ниже throughput.

---

## 7. Вопросы для защиты и ответы

### Q: Почему Lamport Clock, а не Vector Clock?

Lamport Clock достаточен для LWW — нам нужно только упорядочить операции, не устанавливать causality. Vector Clock дал бы причинно-следственные связи, но для LWW это overkill и сильно дороже по памяти (O(N) на версию вместо O(1)).

### Q: Что будет, если два лидера запишут ключ с одинаковым lamport?

Tie-break по nodeId (лексикографическое сравнение). Результат детерминированный — все узлы выберут одного победителя.

### Q: Может ли ring зациклиться?

Нет. Дедупликация по `operationId` с TTL 5 минут гарантирует, что одна и та же операция не применяется и не форвардится дважды.

### Q: Почему best-effort delivery, а не exactly-once?

Задание требует eventual consistency, не strong consistency. Best-effort с дедупликацией по `operationId` = at-most-once семантика для каждого конкретного узла. Если сообщение потерялось, данные всё равно могут дойти через другие пути (в ring — через полный обход, в mesh — напрямую от лидера).

### Q: Зачем operationId, если есть версия?

`operationId` уникально идентифицирует одну конкретную отправку (один PUT → один operationId). Версия `(lamport, nodeId)` идентифицирует значение. Один ключ может быть записан много раз с разными operationId но одной и той же версией не будет (lamport всегда растёт). operationId нужен для дедупликации сообщений, версия — для LWW-сравнения значений.

### Q: Что если центр star-топологии одновременно и лидер?

Работает нормально: если центр — leader, он при локальном PUT сразу рассылает всем остальным (isCenter=true в TopologyRouter). Если центр — follower, он при получении REPL_PUT форвардит всем остальным (тоже isCenter=true).

### Q: Почему задержка применяется перед отправкой, а не перед применением?

В `MultiLeaderReplicationCoordinator.replicateAsync()` задержка — в `applyDelay()` перед `rpcClient.send()`. Это симулирует сетевую задержку. Альтернатива — задержка на приёмнике (как в single-leader `NodeRequestHandler.applyReplicationDelayIfConfigured()`). Оба подхода валидны, в multi-leader выбрана задержка перед отправкой для лучшей демонстрации (видно по логам, когда сообщение ушло).

### Q: Что будет при setMode single после multi?

`NodeRequestHandler.isMultiMode()` вернёт false → PUT пойдёт через old-style single-leader путь (`DefaultReplicationCoordinator`). Данные в `VersionedKeyValueStore` останутся, но новые PUT через single-mode будут перезаписывать их без версий (lamport=0).

---

## 8. Качество кода

### Архитектура

```
protocol/     — ProtocolConstants, ClusterConfig, ProtocolMessages, ProtocolValidator
cluster/      — ClusterState, NodeEndpoint
node/storage/ — KeyValueStore, VersionedKeyValueStore, VersionedValue, LamportClock
node/network/ — NodeTcpServer, JsonLineCodec
node/         — NodeApp, NodeRequestHandler
replication/  — ReplicationCoordinator, DefaultReplicationCoordinator,
                MultiLeaderReplicationCoordinator, TopologyRouter, ReplicationRpcClient
cli/          — CliApp, CliNodeClient
benchmark/    — BenchmarkRunner
```

### Потокобезопасность

- `LamportClock` — `AtomicLong` с CAS
- `VersionedKeyValueStore` — `ConcurrentHashMap` с CAS-loop в `putIfNewer`
- `seenOperationExpirations` — `ConcurrentHashMap` с CAS
- Все shared state через volatile или concurrent collections

### Тесты

- **Unit тесты:** VersionedValue, LamportClock, VersionedKeyValueStore, TopologyRouter, ClusterConfig
- **Integration тесты:** 9 end-to-end сценариев с реальными TCP-узлами
