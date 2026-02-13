# Demo сценарии

Ниже — пошаговый скрипт для демонстрации требований ДЗ.

## Подготовка

В отдельных терминалах запустить 3 узла:

```bash
./gradlew bootRun --args='node --nodeId n1 --host 127.0.0.1 --port 8001 --leaderId n1'
./gradlew bootRun --args='node --nodeId n2 --host 127.0.0.1 --port 8002 --leaderId n1'
./gradlew bootRun --args='node --nodeId n3 --host 127.0.0.1 --port 8003 --leaderId n1'
```

В отдельном терминале запустить CLI:

```bash
./gradlew bootRun --args='cli'
```

В CLI выполнить:

```text
addNode n1 127.0.0.1 8001
addNode n2 127.0.0.1 8002
addNode n3 127.0.0.1 8003
setLeader n1
listNodes
```

## Сценарий 1 — follower отклоняет запись

```text
put s1key value --target n2
```

Ожидаемо: `ERROR NOT_LEADER ... (leader=n1)`.

## Сценарий 2 — async lag + stale read

```text
setReplication async
setRF 3
setReplicationDelayMs 300 900
put s2key value2 --target n1
get s2key --target n2
```

Первый `get` на follower может вернуть `OK` без значения (stale read).

```text
get s2key --target n2
get s2key --target n3
```

Через короткое время значение появляется на follower.

## Сценарий 3 — sync + RF

```text
setReplicationDelayMs 0 0
setReplication sync
setRF 3
put s3key value3 --target n1
```

Пока `n2` и `n3` живы — `OK`.

Остановить `n3` (Ctrl+C в терминале узла `n3`), затем:

```text
put s3key2 value3 --target n1
```

Ожидаемо: `ERROR NOT_ENOUGH_REPLICAS`.

Снизить RF:

```text
setRF 2
put s3key3 value3 --target n1
```

Ожидаемо: `OK` (достаточно leader + один follower).

## Сценарий 4 — semi-sync: быстрый OK и догонка в фоне

Перезапустить `n3`, если был остановлен, и снова выполнить в CLI:

```text
addNode n3 127.0.0.1 8003
setLeader n1
setRF 3
setReplication semi-sync
setSemiSyncAcks 1
setReplicationDelayMs 300 900
put s4key value4 --target n1
get s4key --target n3
```

`put` возвращает `OK` после одного ACK (`K=1`), при этом один follower может временно отставать.

```text
get s4key --target n3
```

Через некоторое время значение появляется на всех.
