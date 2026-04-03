# Distributed Key-Value Store: Single-Leader & Multi-Leader Replication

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
| `setMode single` | Режим ДЗ2 — один лидер |
| `setMode multi` | Режим ДЗ3 — несколько лидеров (первые 4 по алфавиту) |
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
│   ├── ProtocolConstants.java             # Enums: MessageType, ClusterMode, Topology, ErrorCode
│   ├── ClusterConfig.java                 # Конфиг: mode, topology, starCenter, leaderNodeIds, delays
│   ├── ProtocolMessages.java              # Records: ClientRequest, ReplicationEvent, Version, NodeResponse
│   └── ProtocolValidator.java             # Валидация запросов и конфигурации
├── cluster/
│   ├── ClusterState.java                  # Состояние кластера (members, leader, config)
│   └── NodeEndpoint.java                  # Record (nodeId, host, port)
├── node/
│   ├── NodeApp.java                       # Инициализация узла
│   ├── NodeRequestHandler.java            # Обработка запросов (single/multi routing)
│   ├── storage/
│   │   ├── KeyValueStore.java             # Интерфейс (put/get/dump)
│   │   ├── VersionedKeyValueStore.java    # Реализация с LWW (putIfNewer)
│   │   ├── VersionedValue.java            # Record (value, lamport, nodeId) + isNewerThan()
│   │   └── LamportClock.java             # Потокобезопасный Lamport-счётчик
│   └── network/
│       ├── NodeTcpServer.java             # TCP-сервер
│       └── JsonLineCodec.java             # JSON-сериализация
├── replication/
│   ├── DefaultReplicationCoordinator.java # Single-leader репликация (ДЗ2)
│   ├── MultiLeaderReplicationCoordinator.java # Multi-leader: PUT + forwarding
│   ├── TopologyRouter.java                # Mesh / Ring / Star — кому слать
│   └── ReplicationRpcClient.java          # TCP-клиент для REPL_PUT
├── cli/
│   ├── CliApp.java                        # Все CLI-команды
│   └── CliNodeClient.java                 # TCP-клиент CLI → Node
└── benchmark/
    └── BenchmarkRunner.java               # Бенчмарки (12 сценариев)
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
| `demo-scenario.md` | 5 демонстрационных сценариев с командами |
| `report.md` | Результаты бенчмарков и анализ |
| `argumentation.md` | Аргументация дизайн-решений |
| `defense-guide.md` | Гайд по защите со ссылками на код |
| `benchmarks/results.csv` | Сырые результаты бенчмарков |
| `run-benchmarks.sh` | Скрипт запуска бенчмарков |
