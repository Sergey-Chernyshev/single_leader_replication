# Demo Scenarios -- Leaderless Replication (ДЗ4)

Пошаговые сценарии для демонстрации leaderless-режима с кворумом, sloppy quorum, hinted handoff, read-repair и Merkle tree anti-entropy.

```
APP=build/install/single_leader_replication/bin/single_leader_replication
```

---

## Сценарий 1 -- Strict quorum и stale read

**Цель:** показать, что при strict quorum (W=3, R=3) запись подтверждается после получения W ответов от home-реплик. Если добавить задержку репликации, часть реплик может быть stale в момент чтения, но кворумное чтение (R=3) всегда возвращает свежее значение, а read-repair подтягивает отстающие реплики.

### Подготовка кластера

Запустить 7 узлов в отдельных терминалах:

```bash
$APP node --nodeId node-1 --host 127.0.0.1 --port 8001
$APP node --nodeId node-2 --host 127.0.0.1 --port 8002
$APP node --nodeId node-3 --host 127.0.0.1 --port 8003
$APP node --nodeId node-4 --host 127.0.0.1 --port 8004
$APP node --nodeId node-5 --host 127.0.0.1 --port 8005
$APP node --nodeId node-6 --host 127.0.0.1 --port 8006
$APP node --nodeId node-7 --host 127.0.0.1 --port 8007
```

Запустить CLI в 8-м терминале:

```bash
$APP cli
```

### Команды CLI

```text
# Зарегистрировать все 7 узлов
addNode node-1 127.0.0.1 8001
addNode node-2 127.0.0.1 8002
addNode node-3 127.0.0.1 8003
addNode node-4 127.0.0.1 8004
addNode node-5 127.0.0.1 8005
addNode node-6 127.0.0.1 8006
addNode node-7 127.0.0.1 8007

# Переключиться в leaderless-режим
setMode leaderless

# Назначить home-реплики и spare-узлы
setHomeReplicas node-1 node-2 node-3 node-4 node-5
setSpareNodes node-6 node-7

# Установить кворум W=3, R=3 (W+R=6 > N=5)
setQuorum 3 3

# Режим strict quorum (пишем только на home-реплики)
setWriteQuorumMode strict

# Добавить задержку репликации для наглядности stale read
setReplicationDelayMs 2000 3000

# Записать значение (координатор — node-1)
put mykey hello --target node-1

# Сразу прочитать — часть реплик еще не получила значение,
# но кворумное чтение вернет свежее значение от тех, кто уже записал
get mykey --target node-2

# Посмотреть состояние ключа на ВСЕХ узлах — видим разницу
getAll mykey

# Подождать ~5 секунд, пока задержка репликации пройдет

# Прочитать снова — теперь все реплики имеют значение
get mykey --target node-3

# Показать состояние ключа на всех узлах — все в sync
getAll mykey

# Убрать задержку
setReplicationDelayMs 0 0

# Финальная проверка — после read-repair все реплики должны быть в sync
getAll mykey
```

### Ожидаемый результат

1. Первый `get mykey` возвращает `hello` -- кворумное чтение опрашивает R=3 реплик и берет самую свежую по Lamport clock.
2. Первый `getAll mykey` показывает, что часть реплик (например, node-4, node-5) еще не имеют значения (stale) из-за задержки.
3. После ожидания `getAll mykey` показывает `hello` на всех 5 home-репликах.
4. Координатор при чтении обнаруживает stale реплики и выполняет **async read-repair** -- отправляет им свежее значение.

### Пояснение

В leaderless-режиме нет выделенного лидера. Координатор (узел, принимающий запрос от клиента) рассылает запись параллельно всем home-репликам и ждет W подтверждений. При чтении координатор опрашивает R реплик и возвращает значение с наибольшим Lamport clock. Если W+R > N, кворумы чтения и записи пересекаются, что гарантирует получение свежего значения. Read-repair автоматически подтягивает отстающие реплики.

---

## Сценарий 2 -- Sloppy quorum + hinted handoff

**Цель:** показать, что при недоступности одной home-реплики sloppy quorum позволяет записать данные на spare-узел в виде hint. После восстановления home-реплики hinted handoff передает ей накопленные hints.

### Подготовка

Использовать кластер из Сценария 1 (7 узлов уже запущены).

### Команды CLI

```text
# Убедиться в leaderless-режиме
setMode leaderless
setHomeReplicas node-1 node-2 node-3 node-4 node-5
setSpareNodes node-6 node-7
setQuorum 3 3

# Переключиться на sloppy quorum (при записи spare-узлы могут помогать)
setWriteQuorumMode sloppy

# Убрать задержку для чистоты эксперимента
setReplicationDelayMs 0 0

# Записать начальное значение
put sloppykey initial --target node-1
getAll sloppykey
```

Теперь **убить node-5** (Ctrl+C в терминале node-5):

```text
# Убрать node-5 из кластера (имитация недоступности)
removeNode node-5

# Записать новое значение — sloppy quorum использует spare-узел вместо node-5
put sloppykey updated --target node-1

# Проверить: данные записаны на оставшиеся home-реплики + spare
getAll sloppykey

# Посмотреть hints на spare-узлах (node-6 или node-7 хранит hint для node-5)
dumpHints --target node-6
dumpHints --target node-7
```

**Перезапустить node-5:**

```bash
$APP node --nodeId node-5 --host 127.0.0.1 --port 8005
```

Вернуть node-5 в кластер:

```text
# Вернуть node-5
addNode node-5 127.0.0.1 8005

# Проверить: node-5 пока не имеет обновленного значения
dump --target node-5

# Запустить hinted handoff — spare-узлы передают hints восстановленной реплике
runHintedHandoff

# Проверить: node-5 получил данные из hints
dump --target node-5
getAll sloppykey

# Проверить: hints очищены
dumpHints --target node-6
dumpHints --target node-7
```

### Ожидаемый результат

1. После `removeNode node-5` запись `put sloppykey updated` проходит успешно -- sloppy quorum использует spare-узел (node-6 или node-7) вместо недоступной home-реплики.
2. `dumpHints` на spare-узле показывает hint с `intendedHomeNodeId=node-5`.
3. После `addNode node-5` и `runHintedHandoff` spare-узел передает hint на node-5.
4. `dump --target node-5` показывает `sloppykey=updated`.
5. `dumpHints` на spare-узлах теперь пуст.

### Пояснение

Sloppy quorum -- это расширение strict quorum, которое при недоступности части home-реплик позволяет временно записывать данные на spare-узлы. Spare-узлы хранят эти записи как **hints** (подсказки), помеченные `intendedHomeNodeId` -- идентификатором реплики, которой данные предназначены. Когда home-реплика восстанавливается, **hinted handoff** передает ей все накопленные hints. Sloppy quorum повышает доступность записи (write availability), но **не гарантирует** кворум чтения (R ответов от home-реплик), поэтому используется только для записи.

---

## Сценарий 3 -- Cluster-wide anti-entropy (Merkle tree)

**Цель:** показать, что Merkle tree позволяет обнаружить расхождение данных между репликами и синхронизировать их через cluster-wide anti-entropy. Используется 16 бакетов с SHA-256 хешами.

### Подготовка

Использовать кластер из Сценария 1 (7 узлов, перезапустить если нужно).

### Команды CLI

```text
# Настроить кластер
setMode leaderless
setHomeReplicas node-1 node-2 node-3 node-4 node-5
setSpareNodes node-6 node-7
setQuorum 3 3
setWriteQuorumMode strict
setReplicationDelayMs 0 0

# Записать несколько ключей (всё синхронно, без задержки)
put key1 alpha --target node-1
put key2 beta --target node-2
put key3 gamma --target node-3

# Убедиться, что все реплики в sync
getAll key1
getAll key2
getAll key3

# Посмотреть корень Merkle tree на нескольких узлах — должны совпадать
showMerkleRoot --target node-1
showMerkleRoot --target node-2
showMerkleRoot --target node-3
```

Теперь создадим расхождение с помощью задержки:

```text
# Добавить задержку репликации
setReplicationDelayMs 5000 5000

# Записать новое значение — из-за задержки реплики разойдутся
put key1 alpha-v2 --target node-1

# Сразу проверить Merkle root — должны отличаться
showMerkleRoot --target node-1
showMerkleRoot --target node-4
showMerkleRoot --target node-5
```

Ожидаемый результат: Merkle root на node-1 отличается от node-4 и node-5 (запись еще не дошла).

```text
# Убрать задержку
setReplicationDelayMs 0 0

# Подождать ~6 секунд, чтобы задержанные реплики дошли, ИЛИ запустить anti-entropy

# Запустить cluster-wide anti-entropy — синхронизировать все реплики
runAntiEntropyCluster

# Проверить: все Merkle root теперь совпадают
showMerkleRoot --target node-1
showMerkleRoot --target node-2
showMerkleRoot --target node-3
showMerkleRoot --target node-4
showMerkleRoot --target node-5

# Данные тоже в sync
getAll key1
```

### Ожидаемый результат

1. До расхождения: `showMerkleRoot` возвращает одинаковый хеш на всех home-репликах.
2. После записи с задержкой: хеши различаются (node-1 имеет новое значение, остальные -- старое).
3. После `runAntiEntropyCluster`: все хеши снова одинаковы, данные синхронизированы.

### Пояснение

Merkle tree строится по данным хранилища: ключи распределяются в 16 бакетов по `hashCode() % 16`, для каждого бакета вычисляется SHA-256 хеш всех записей (ключ|значение|lamport|nodeId|operationId). Листовые хеши объединяются в бинарное дерево до корня. При anti-entropy два узла сравнивают Merkle root: если различаются -- сравнивают листовые хеши бакетов, находят расходящиеся бакеты и обмениваются только нужными записями. Это значительно экономит трафик по сравнению с полной синхронизацией.

---

## Сценарий 4 -- Recovery wiped home-реплики

**Цель:** показать, что если home-реплика полностью потеряла данные (wipe), anti-entropy восстанавливает её из оставшихся реплик.

### Подготовка

Использовать кластер из Сценария 1 (7 узлов).

### Команды CLI

```text
# Настроить кластер
setMode leaderless
setHomeReplicas node-1 node-2 node-3 node-4 node-5
setSpareNodes node-6 node-7
setQuorum 3 3
setWriteQuorumMode strict
setReplicationDelayMs 0 0

# Записать несколько ключей
put recoverA value1 --target node-1
put recoverB value2 --target node-2
put recoverC value3 --target node-3
put recoverD value4 --target node-1
put recoverE value5 --target node-2

# Убедиться, что все реплики имеют данные
clusterDump

# Посмотреть Merkle root — все совпадают
showMerkleRoot --target node-1
showMerkleRoot --target node-3

# Полностью стереть данные на node-3 (имитация потери диска)
wipeNodeData --target node-3

# Проверить: node-3 пуст
dump --target node-3

# Merkle root теперь отличается
showMerkleRoot --target node-1
showMerkleRoot --target node-3

# Запустить anti-entropy для восстановления
runAntiEntropyCluster

# Проверить: node-3 восстановлен
dump --target node-3

# Merkle root снова совпадают
showMerkleRoot --target node-1
showMerkleRoot --target node-3

# Все ключи доступны
getAll recoverA
getAll recoverB
getAll recoverC
getAll recoverD
getAll recoverE
```

### Ожидаемый результат

1. `wipeNodeData --target node-3` очищает хранилище node-3.
2. `dump --target node-3` показывает `<empty>`.
3. `showMerkleRoot` на node-3 отличается от node-1 (все 16 бакетов пусты vs заполненные).
4. `runAntiEntropyCluster` сравнивает Merkle tree попарно, обнаруживает все расходящиеся бакеты и отправляет записи на node-3.
5. После anti-entropy `dump --target node-3` показывает все 5 ключей.
6. Merkle root на всех home-репликах снова одинаковы.

### Пояснение

Anti-entropy -- это фоновый (или ручной) механизм синхронизации, который гарантирует eventual consistency даже после полной потери данных на одной из реплик. Узлы сравнивают Merkle root, затем leaf-хеши бакетов, и передают записи только из расходящихся бакетов. При полном wipe все 16 бакетов будут различаться, и все данные будут переданы -- это эквивалент полной репликации, но сам механизм остается бакетным (не поключевым).

---

## Сценарий 5 -- Smoke-check старых режимов (single + multi)

**Цель:** убедиться, что добавление leaderless-режима не сломало существующие режимы single-leader и multi-leader.

### Подготовка

Использовать кластер из Сценария 1 (7 узлов, или можно перезапустить). Достаточно 5 узлов.

### Проверка single-leader

```text
# Переключиться в single-leader режим
setMode single

# Назначить лидера
setLeader node-1

# Настроить репликацию
setReplication async
setRF 3
setReplicationDelayMs 0 0

# Записать через лидера — должно пройти
put single_test hello_single --target node-1

# Прочитать с follower — данные реплицированы
get single_test --target node-2
get single_test --target node-3

# Записать через follower — должна быть ошибка NOT_LEADER
put single_fail value --target node-2

# Проверить все узлы
getAll single_test
```

### Проверка multi-leader

```text
# Переключиться в multi-leader режим
setMode multi

# Проверить лидеров
listNodes

# Записать через разных лидеров
put multi_key1 valueA --target node-1
put multi_key2 valueB --target node-2

# Прочитать данные — реплицированы на все узлы
getAll multi_key1
getAll multi_key2

# Записать через follower — ошибка
put multi_fail value --target node-5

# Конфликт на одном ключе — LWW разрешает
put conflict_key first --target node-1
put conflict_key second --target node-2
getAll conflict_key
```

### Возврат в leaderless

```text
# Вернуться в leaderless
setMode leaderless
setHomeReplicas node-1 node-2 node-3 node-4 node-5
setSpareNodes node-6 node-7
setQuorum 3 3
setWriteQuorumMode strict

# Проверить leaderless работает
put back_to_leaderless works --target node-1
getAll back_to_leaderless
```

### Ожидаемый результат

1. **Single mode:** `put` через лидера возвращает OK, `put` через follower возвращает NOT_LEADER. GET на follower возвращает реплицированное значение.
2. **Multi mode:** `put` через любого лидера возвращает OK, `put` через follower возвращает NOT_LEADER_FOR_WRITE. Конфликт разрешается по LWW (Lamport clock).
3. **Leaderless mode:** после переключения обратно `put`/`get` работают с кворумом.

### Пояснение

Система поддерживает три режима работы: single-leader (ДЗ2), multi-leader (ДЗ3) и leaderless (ДЗ4). Переключение между режимами происходит через `setMode` и рассылку CLUSTER_UPDATE всем узлам. Каждый режим использует свой координатор репликации, но все они работают поверх одного TCP-протокола и одной модели данных.
