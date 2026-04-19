# Distributed Key-Value Store: Single-Leader, Multi-Leader & Leaderless Replication

## Сборка

```bash
./gradlew installDist
```

Исполняемый файл: `build/install/single_leader_replication/bin/single_leader_replication`

Для удобства:
```bash
APP=build/install/single_leader_replication/bin/single_leader_replication
```

---

## Запуск

### 1. Запуск узлов

Каждый узел — отдельный процесс (отдельный терминал):

```bash
$APP node --nodeId node-1 --port 7001
$APP node --nodeId node-2 --port 7002
$APP node --nodeId node-3 --port 7003
$APP node --nodeId node-4 --port 7004
$APP node --nodeId node-5 --port 7005
```

Или все сразу в фоне:
```bash
for i in 1 2 3 4 5; do $APP node --nodeId node-$i --port 700$i & done
```

Для 10 узлов (ДЗ3 требует 4 leader + 6 follower):
```bash
for i in $(seq 1 10); do $APP node --nodeId node-$i --port $((7000+i)) & done
```

### Перезапуск узлов (сброс данных)

Хранилище in-memory — при перезапуске данные очищаются.

```bash
pkill -f "single_leader_replication"
sleep 2
for i in 1 2 3 4 5; do $APP node --nodeId node-$i --port 700$i & done
```

### 2. Запуск CLI

```bash
$APP cli
```

### 3. Регистрация узлов в CLI

```
addNode node-1 127.0.0.1 7001
addNode node-2 127.0.0.1 7002
addNode node-3 127.0.0.1 7003
addNode node-4 127.0.0.1 7004
addNode node-5 127.0.0.1 7005
```

---

## CLI-команды

### Управление кластером

| Команда | Описание |
|---------|----------|
| `addNode <nodeId> <host> <port>` | Добавить узел в кластер |
| `removeNode <nodeId>` | Удалить узел из кластера |
| `listNodes` | Показать все узлы с ролями (leader/follower) |

### Режимы работы

| Команда | Описание |
|---------|----------|
| `setMode single` | Режим ДЗ2 -- один лидер |
| `setMode multi` | Режим ДЗ3 -- несколько лидеров (первые 4 по алфавиту) |
| `setMode leaderless` | Режим ДЗ4 -- leaderless с кворумом (N=5) |
| `setLeader <nodeId>` | Назначить лидера (только для single mode) |

### Топология репликации (multi mode)

| Команда | Описание |
|---------|----------|
| `setTopology mesh` | Лидер шлёт всем напрямую. Быстрое схождение, много трафика |
| `setTopology ring` | Каждый шлёт следующему по кольцу. Медленное схождение, мало трафика |
| `setTopology star` | Всё через центральный узел. Bottleneck, SPOF |
| `setStarCenter <nodeId>` | Назначить центральный узел для star-топологии |

### Настройки репликации

| Команда | Описание |
|---------|----------|
| `setReplication async\|semi-sync\|sync` | Режим репликации (single mode) |
| `setRF <int>` | Replication Factor (single mode) |
| `setSemiSyncAcks <int>` | Количество ACK для semi-sync (single mode) |
| `setReplicationDelayMs <min> <max>` | Искусственная задержка репликации (оба режима) |

### Leaderless-режим (ДЗ4)

| Команда | Описание |
|---------|----------|
| `setHomeReplicas <nodeId1> ... <nodeId5>` | Назначить 5 home-реплик |
| `setSpareNodes <nodeId1> <nodeId2>` | Назначить 2 spare-узла (для sloppy quorum) |
| `setQuorum <W> <R>` | Установить кворум записи и чтения (W+R > 5) |
| `setWriteQuorumMode strict\|sloppy` | Strict: только home-реплики. Sloppy: spare помогают при записи |
| `showMerkleRoot [--target <nodeId>]` | Показать корень Merkle tree (SHA-256) |
| `dumpHints [--target <nodeId>]` | Показать hints на spare-узле |
| `wipeNodeData [--target <nodeId>]` | Полностью стереть данные узла (имитация сбоя) |
| `runHintedHandoff` | Запустить передачу hints с spare на home-реплики |
| `runAntiEntropyCluster` | Запустить cluster-wide anti-entropy (Merkle tree sync) |

### Операции с данными

| Команда | Описание |
|---------|----------|
| `put <key> <value> [--target <nodeId>]` | Записать значение. По умолчанию на лидера |
| `get <key> [--target <nodeId>]` | Прочитать значение с конкретного узла |
| `dump [--target <nodeId>]` | Показать всё хранилище узла |
| `getAll <key>` | Прочитать ключ со ВСЕХ узлов (показывает value + lamport + nodeId) |
| `clusterDump` | Показать хранилище ВСЕХ узлов с версиями |

### Прочее

| Команда | Описание |
|---------|----------|
| `help` | Список команд |
| `exit` | Выход |

---

## Быстрый старт: Multi-Leader Mode

```
> addNode node-1 127.0.0.1 7001
> addNode node-2 127.0.0.1 7002
> addNode node-3 127.0.0.1 7003
> addNode node-4 127.0.0.1 7004
> addNode node-5 127.0.0.1 7005
> setMode multi
Mode set to: MULTI
Leaders: [node-1, node-2, node-3, node-4]

> listNodes
- node-1 [leader]
- node-2 [leader]
- node-3 [leader]
- node-4 [leader]
- node-5 [follower]
Mode: MULTI, Topology: MESH

> put x hello --target node-1
OK

> put x world --target node-2
OK

> getAll x                          # все узлы сошлись к "world" (lamport выше)
  node-1: value=world lamport=2 nodeId=node-2
  node-2: value=world lamport=2 nodeId=node-2
  node-3: value=world lamport=2 nodeId=node-2
  node-4: value=world lamport=2 nodeId=node-2
  node-5: value=world lamport=2 nodeId=node-2

> put y test --target node-5        # follower отклоняет
ERROR NOT_LEADER_FOR_WRITE (leader=node-1)
```

---

## Leaderless Mode (ДЗ4)

### Архитектура

Leaderless-режим использует **7 узлов**: 5 home-реплик (хранят данные) и 2 spare-узла (хранят hints при sloppy quorum). Нет выделенного лидера -- любой узел может выступать координатором запроса.

**Координатор** -- узел, на который клиент отправляет запрос (`--target`). Координатор:
- При **PUT**: рассылает запись параллельно всем home-репликам, ждет W подтверждений
- При **GET**: опрашивает R home-реплик, возвращает значение с наибольшим Lamport clock

### Модель данных

`LeaderlessVersionedValue` -- запись с версионированием:
- `value` -- значение
- `lamport` -- Lamport timestamp
- `nodeId` -- идентификатор узла-создателя
- `operationId` -- UUID операции (для дедупликации)

Запись принимается только если `isNewerThan(existing)` -- сначала сравнивается lamport, при равенстве -- nodeId лексикографически.

### Кворум

- **N = 5** (число home-реплик)
- **W + R > N** (гарантирует пересечение кворумов чтения и записи)
- Значения по умолчанию: W=3, R=3

Два режима записи:
- **Strict quorum** -- пишем только на home-реплики. Если W home-реплик недоступны, запись не проходит.
- **Sloppy quorum** (только для записи) -- если часть home-реплик недоступна, spare-узлы принимают запись как **hint**.

### Hinted Handoff

При sloppy quorum spare-узел сохраняет запись как `HintRecord` с полем `intendedHomeNodeId`. Когда home-реплика восстанавливается, команда `runHintedHandoff` передает все накопленные hints на целевые home-реплики и очищает их на spare-узлах.

### Async Read-Repair

При кворумном чтении (GET) координатор получает ответы от R реплик. Если обнаруживает, что некоторые реплики имеют устаревшее значение (меньший Lamport clock), **асинхронно** отправляет им свежее значение. Клиент не ждет завершения repair.

### Merkle Tree

Для обнаружения расхождений используется Merkle tree:
- **16 бакетов**: ключи распределяются по `hashCode() % 16`
- **SHA-256** хеш для каждого бакета (конкатенация: `key|value|lamport|nodeId|operationId`)
- Листовые хеши объединяются в бинарное дерево до единого root hash

`showMerkleRoot` показывает корневой хеш. Если хеши совпадают -- данные идентичны.

### Anti-Entropy

`runAntiEntropyCluster` запускает попарное сравнение Merkle tree между всеми home-репликами:
1. Сравнить root hash двух узлов
2. Если различаются -- сравнить leaf hash каждого из 16 бакетов
3. Для расходящихся бакетов -- передать все записи с более новыми версиями

Это восстанавливает данные даже после полного wipe узла (`wipeNodeData`).

### Быстрый старт: Leaderless Mode

```
> addNode node-1 127.0.0.1 8001
> addNode node-2 127.0.0.1 8002
> addNode node-3 127.0.0.1 8003
> addNode node-4 127.0.0.1 8004
> addNode node-5 127.0.0.1 8005
> addNode node-6 127.0.0.1 8006
> addNode node-7 127.0.0.1 8007
> setMode leaderless
Mode set to: LEADERLESS

> setHomeReplicas node-1 node-2 node-3 node-4 node-5
Home replicas set: [node-1, node-2, node-3, node-4, node-5]

> setSpareNodes node-6 node-7
Spare nodes set: [node-6, node-7]

> setQuorum 3 3
Quorum set: W=3, R=3

> put mykey hello --target node-1
OK

> getAll mykey
  node-1: value=hello lamport=1 nodeId=node-1
  node-2: value=hello lamport=1 nodeId=node-1
  node-3: value=hello lamport=1 nodeId=node-1
  node-4: value=hello lamport=1 nodeId=node-1
  node-5: value=hello lamport=1 nodeId=node-1

> showMerkleRoot --target node-1
MerkleRoot: a1b2c3d4...

> showMerkleRoot --target node-5
MerkleRoot: a1b2c3d4...       ← совпадает, данные в sync
```

### Запуск 7 узлов для leaderless

```bash
for i in 1 2 3 4 5 6 7; do $APP node --nodeId node-$i --port 800$i & done
```

### Настройка кластера (копировать в CLI)

```
addNode node-1 127.0.0.1 8001
addNode node-2 127.0.0.1 8002
addNode node-3 127.0.0.1 8003
addNode node-4 127.0.0.1 8004
addNode node-5 127.0.0.1 8005
addNode node-6 127.0.0.1 8006
addNode node-7 127.0.0.1 8007
setMode leaderless
setHomeReplicas node-1 node-2 node-3 node-4 node-5
setSpareNodes node-6 node-7
setQuorum 3 3
setWriteQuorumMode strict
```

---

## Готовые примеры (копировать в CLI)

### Настройка кластера (5 узлов)
```
addNode node-1 127.0.0.1 7001
addNode node-2 127.0.0.1 7002
addNode node-3 127.0.0.1 7003
addNode node-4 127.0.0.1 7004
addNode node-5 127.0.0.1 7005
setMode multi
listNodes
```

### Настройка кластера (10 узлов)
```
addNode node-1 127.0.0.1 7001
addNode node-2 127.0.0.1 7002
addNode node-3 127.0.0.1 7003
addNode node-4 127.0.0.1 7004
addNode node-5 127.0.0.1 7005
addNode node-6 127.0.0.1 7006
addNode node-7 127.0.0.1 7007
addNode node-8 127.0.0.1 7008
addNode node-9 127.0.0.1 7009
addNode node-10 127.0.0.1 7010
setMode multi
listNodes
```

### Запись и чтение
```
put mykey myvalue --target node-1
get mykey --target node-1
get mykey --target node-5
getAll mykey
```

### Конфликт двух лидеров
```
setReplicationDelayMs 2000 2000
put x valueA --target node-1
put x valueB --target node-2
getAll x
```
Подождать 3 секунды:
```
getAll x
```

### Stale read (задержка репликации)
```
setReplicationDelayMs 3000 3000
put fresh hello --target node-1
get fresh --target node-5
```
Подождать 4 секунды:
```
get fresh --target node-5
```

### Follower отклоняет запись
```
put test value --target node-5
```

### Переключение топологий
```
setTopology mesh
put mesh_key mesh_val --target node-1
getAll mesh_key

setTopology ring
put ring_key ring_val --target node-1
getAll ring_key

setTopology star
setStarCenter node-3
put star_key star_val --target node-1
getAll star_key
```

### Просмотр всех данных
```
clusterDump
dump --target node-1
```

### Single-leader режим (ДЗ2)
```
setMode single
setLeader node-1
setReplication async
setRF 3
put single_key single_val --target node-1
get single_key --target node-2
put fail value --target node-2
```

### Убрать задержку
```
setReplicationDelayMs 0 0
```

---

## Архитектура

```
src/main/java/org/example/
├── Main.java                              # Точка входа (node / cli / benchmark)
├── protocol/
│   ├── ProtocolConstants.java             # Enums: MessageType, ClusterMode, Topology, ErrorCode, WriteQuorumMode
│   ├── ClusterConfig.java                 # Конфиг: mode, topology, quorum, homeReplicas, spareNodes
│   ├── ProtocolMessages.java              # Records: ClientRequest, ReplicationEvent, Version, NodeResponse
│   └── ProtocolValidator.java             # Валидация запросов и конфигурации (вкл. leaderless W+R>5)
├── cluster/
│   ├── ClusterState.java                  # Состояние кластера (members, leader, config)
│   └── NodeEndpoint.java                  # Record (nodeId, host, port)
├── node/
│   ├── NodeApp.java                       # Инициализация узла
│   ├── NodeRequestHandler.java            # Обработка запросов (single/multi/leaderless routing)
│   ├── storage/
│   │   ├── KeyValueStore.java             # Интерфейс (put/get/dump)
│   │   ├── VersionedKeyValueStore.java    # Реализация с LWW (single/multi mode)
│   │   ├── VersionedValue.java            # Record (value, lamport, nodeId) + isNewerThan()
│   │   ├── LamportClock.java             # Потокобезопасный Lamport-счётчик
│   │   ├── LeaderlessStore.java           # ConcurrentHashMap хранилище для leaderless (putIfNewer)
│   │   ├── LeaderlessVersionedValue.java  # Record (value, lamport, nodeId, operationId)
│   │   ├── HintStore.java                 # Хранилище hints для sloppy quorum (CopyOnWriteArrayList)
│   │   ├── HintRecord.java               # Record (key, value, lamport, nodeId, opId, intendedHomeNodeId)
│   │   └── MerkleTree.java               # 16-бакетный Merkle tree (SHA-256) для anti-entropy
│   └── network/
│       ├── NodeTcpServer.java             # TCP-сервер
│       └── JsonLineCodec.java             # JSON-сериализация
├── replication/
│   ├── DefaultReplicationCoordinator.java # Single-leader репликация (ДЗ2)
│   ├── MultiLeaderReplicationCoordinator.java # Multi-leader: PUT + forwarding (ДЗ3)
│   ├── TopologyRouter.java                # Mesh / Ring / Star -- кому слать
│   └── ReplicationRpcClient.java          # TCP-клиент для REPL_PUT
├── cli/
│   ├── CliApp.java                        # Все CLI-команды (single/multi/leaderless)
│   └── CliNodeClient.java                 # TCP-клиент CLI -> Node
└── benchmark/
    └── BenchmarkRunner.java               # Бенчмарки
```

---

## Протокол

JSON Lines over TCP. Одно JSON-сообщение на строку.

### Клиентские запросы
```json
{"requestId":"uuid","clientId":"cli","type":"CLIENT_PUT","key":"x","value":"hello"}
{"requestId":"uuid","clientId":"cli","type":"CLIENT_GET","key":"x"}
{"requestId":"uuid","clientId":"cli","type":"CLIENT_DUMP"}
```

### Репликационные сообщения
```json
{
  "type": "REPL_PUT",
  "operationId": "uuid",
  "originNodeId": "node-1",
  "sourceNodeId": "node-2",
  "key": "x", "value": "hello",
  "version": {"lamport": 5, "nodeId": "node-1"}
}
```

- `originNodeId` — кто создал запись (не меняется)
- `sourceNodeId` — кто переслал (меняется при каждом хопе)
- `version` — оригинальная версия (не меняется)

### Leaderless-сообщения (ДЗ4)
```json
{"type":"REPL_WRITE","operationId":"uuid","key":"x","value":"hello","lamport":5,"nodeId":"node-1"}
{"type":"REPL_WRITE_ACK","operationId":"uuid","status":"OK"}
{"type":"READ_QUERY","requestId":"uuid","key":"x"}
{"type":"READ_RESPONSE","requestId":"uuid","key":"x","value":"hello","lamport":5,"nodeId":"node-1"}
{"type":"HINTED_HANDOFF_TRANSFER","key":"x","value":"hello","lamport":5,"nodeId":"node-1","operationId":"uuid","intendedHomeNodeId":"node-3"}
{"type":"MERKLE_ROOT_REQUEST","requestId":"uuid"}
{"type":"MERKLE_ROOT_RESPONSE","requestId":"uuid","rootHash":"a1b2c3..."}
{"type":"MERKLE_DIFF_REQUEST","requestId":"uuid","leafHashes":{"0":"hash0","1":"hash1",...}}
{"type":"MERKLE_DIFF_RESPONSE","requestId":"uuid","differingBuckets":[0,3,7]}
{"type":"MERKLE_RECORDS_TRANSFER","records":[...]}
{"type":"WIPE_DATA","requestId":"uuid"}
{"type":"RUN_HINTED_HANDOFF","requestId":"uuid"}
```

### Ответы
```json
{"requestId":"uuid","status":"OK","value":"hello","versionedPayload":{"x":{"value":"hello","lamport":5,"nodeId":"node-1"}}}
{"requestId":"uuid","status":"ERROR","errorCode":"NOT_LEADER_FOR_WRITE","leaderNodeId":"node-1"}
```

---

## Lamport Clock

Каждый узел хранит локальный счётчик `L`:

- **Локальный PUT**: `L = L + 1`, версия = `(L, nodeId)`
- **Получение реплики** с `(remoteLamport, remoteNodeId)`: `L = max(L, remoteLamport) + 1`
- В хранилище сохраняется **пришедшая версия**, не новый `L`

## Сравнение версий (LWW)

```
(l1, n1) > (l2, n2)  если  l1 > l2  ИЛИ  (l1 == l2 И n1 > n2)
```

Все узлы применяют одно правило → все сходятся к одному значению.

---

## Топологии

### Mesh
Лидер рассылает REPL_PUT **всем** остальным узлам. Получатели не форвардят.
- Схождение: 1 hop
- Трафик: N-1 сообщений на запись

### Ring
Узлы отсортированы по nodeId, каждый шлёт следующему. Дедупликация по `operationId` предотвращает зацикливание.
- Схождение: N-1 хопов
- Трафик: 1 сообщение на узел
- При падении узла без `removeNode` — кольцо рвётся

### Star
Нецентральный узел → центру. Центр → всем остальным.
- Схождение: 2 хопа
- Центр = bottleneck + SPOF

---

## Бенчмарки

### Запуск одного сценария
```bash
$APP benchmark \
  --nodes "node-1=127.0.0.1:7001,node-2=127.0.0.1:7002,...,node-10=127.0.0.1:7010" \
  --leader node-1 \
  --clusterMode multi --topology mesh \
  --mode async --rf 1 \
  --threads 16 --putRatio 0.8 --totalOps 5000 --keySpace 10000
```

### Запуск всех 12 обязательных сценариев
```bash
$APP benchmark \
  --nodes "node-1=127.0.0.1:7001,...,node-10=127.0.0.1:7010" \
  --leader node-1 --multiMatrix true --starCenter node-5
```

Результаты сохраняются в `benchmarks/results.csv`.

### 12 сценариев

**Part A** — сравнение топологий (6 прогонов): mesh/ring/star × putRatio 0.8/0.2

**Part B** — влияние конфликтности (2 прогона): keySpace=5 vs keySpace=10000

**Part C** — single vs multi (4 прогона): single async RF=1, single sync RF=3, multi mesh, multi star

---

## Тесты

```bash
./gradlew test
```

- **Unit тесты**: VersionedValue, LamportClock, VersionedKeyValueStore, TopologyRouter, ClusterConfig
- **Integration тесты**: 9 E2E сценариев с реальными TCP-узлами

---

## Файлы проекта

| Файл | Описание |
|------|----------|
| `README.md` | Этот файл |
| `demo-scenario.md` | 5 демонстрационных сценариев для leaderless-режима (ДЗ4) |
| `report.md` | Результаты бенчмарков и анализ |
| `argumentation.md` | Аргументация дизайн-решений |
| `defense-guide.md` | Гайд по защите со ссылками на код |
| `benchmarks/results.csv` | Сырые результаты бенчмарков |
| `run-benchmarks.sh` | Скрипт запуска бенчмарков |
