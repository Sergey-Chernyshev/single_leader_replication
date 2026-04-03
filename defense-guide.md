# Гайд по защите ДЗ3

## Общая картина за 30 секунд

Расширили single-leader из ДЗ2 до multi-leader. Добавили 5 новых файлов, изменили 8 существующих. Single-leader не сломан — переключение через `setMode single|multi`.

**Новые файлы:**
```
node/storage/VersionedValue.java      — 14 строк, record (value, lamport, nodeId)
node/storage/LamportClock.java        — 27 строк, AtomicLong + CAS
node/storage/VersionedKeyValueStore.java — 67 строк, ConcurrentHashMap + LWW
replication/TopologyRouter.java       — 98 строк, mesh/ring/star логика
replication/MultiLeaderReplicationCoordinator.java — 133 строк, координатор multi-mode
```

---

## 1. Как переключается режим

`NodeRequestHandler.java:116-120` — метод `isMultiMode()`:
```java
private boolean isMultiMode() {
    ClusterConfig config = clusterState.getClusterConfig();
    return config != null && config.mode() == ClusterMode.MULTI;
}
```

`NodeRequestHandler.java:121-135` — в `handlePut()`:
- Если `isMulti` → идём в `handleMultiPut()` (проверяет leaderNodeIds)
- Иначе → старая логика single-leader (`isLeaderNode()` + `DefaultReplicationCoordinator`)

Конфиг приходит через `CLUSTER_UPDATE` — CLI рассылает его всем узлам. В `ClusterConfig.java:9-19` добавлены поля `mode`, `topology`, `starCenterId`, `leaderNodeIds`.

---

## 2. Роли узлов: leader / follower

`NodeRequestHandler.java:136-153` — `handleMultiPut()`:
```java
Set<String> leaders = config.leaderNodeIds();
if (leaders == null || !leaders.contains(nodeId)) {
    return NodeResponse.notLeaderForWrite(requestId, anyLeader);
}
return multiLeaderCoordinator.handleClientPut(request);
```

Leader-ы назначаются в CLI (`CliApp.java`) при `setMode multi` — первые 4 узла по сортировке nodeId. Приходят в `ClusterConfig.leaderNodeIds` через `CLUSTER_UPDATE`.

---

## 3. Lamport Clock

`LamportClock.java:10-11` — tick для локального PUT:
```java
public long tick() { return counter.incrementAndGet(); }
```

`LamportClock.java:14-21` — update при получении реплики:
```java
public long update(long remoteTimestamp) {
    while (true) {
        long current = counter.get();
        long newValue = Math.max(current, remoteTimestamp) + 1;
        if (counter.compareAndSet(current, newValue)) return newValue;
    }
}
```

**Важно:** `update()` обновляет локальный счётчик, но в хранилище сохраняется **оригинальная версия** из сообщения — см. `MultiLeaderReplicationCoordinator.java:83-86`:
```java
VersionedValue incoming = new VersionedValue(
    event.value(), event.version().lamport(), event.version().nodeId()
);
versionedStore.putIfNewer(event.key(), incoming);
```

---

## 4. LWW (Last Write Wins)

`VersionedValue.java:9-12`:
```java
public boolean isNewerThan(VersionedValue other) {
    if (other == null) return true;
    if (this.lamport != other.lamport) return this.lamport > other.lamport;
    return this.nodeId.compareTo(other.nodeId) > 0;  // tie-break
}
```

`VersionedKeyValueStore.java:36-52` — `putIfNewer()` с CAS-loop:
```java
while (true) {
    VersionedValue current = store.get(key);
    if (current != null && !incoming.isNewerThan(current)) return false;
    if (current == null) {
        if (store.putIfAbsent(key, incoming) == null) return true;
        continue;  // CAS проигран — retry
    }
    if (store.replace(key, current, incoming)) return true;
    // CAS проигран — retry
}
```

Почему **все узлы сходятся**: сравнение `(lamport, nodeId)` детерминированное — один и тот же вход всегда даёт один результат.

---

## 5. Топологии

`TopologyRouter.java` — один метод на топологию:

**Mesh** (строка 45-56): origin шлёт всем, получатели не форвардят.
```java
if (!isOrigin) return Collections.emptyList();
// return all members except self
```

**Ring** (строка 59-68): отсортировали nodeId, каждый шлёт следующему.
```java
List<String> sorted = new ArrayList<>(members.keySet());
Collections.sort(sorted);
int nextIndex = (myIndex + 1) % sorted.size();
return List.of(sorted.get(nextIndex));
```

**Star** (строка 71-96): не-центр → центру, центр → всем.
```java
if (isCenter) { /* send to all others */ }
else { return List.of(starCenterId); }
```

Вызывается из `MultiLeaderReplicationCoordinator.java:66` (для origin) и `:89` (для forwarding).

---

## 6. Как ходит REPL_PUT

**Локальный PUT на leader** (`MultiLeaderReplicationCoordinator.java:54-69`):
1. `lamportClock.tick()` → получить версию
2. `versionedStore.putVersioned()` → сохранить локально
3. `topologyRouter.getReplicationTargets(isOrigin=true)` → кому слать
4. `replicateAsync()` → отправить в фоне

**Получение REPL_PUT** (`NodeRequestHandler.java:166-196`):
1. `registerAndCheckDuplicate(operationId)` → дедупликация
2. Если multi → `multiLeaderCoordinator.handleReplicationEvent()`
3. Внутри (`MultiLeaderReplicationCoordinator.java:76-101`):
   - `lamportClock.update()` — обновить счётчик
   - `versionedStore.putIfNewer()` — применить LWW
   - `topologyRouter.getReplicationTargets(isOrigin=false)` — forwarding (ring/star)

---

## 7. Дедупликация

`NodeRequestHandler.java:210-240` — `registerAndCheckDuplicate()`:
- `ConcurrentHashMap<String, Long> seenOperationExpirations` с TTL 5 мин
- Если `operationId` уже видели → return true (дупликат, не применяем и не форвардим)
- Очистка каждые 128 операций

Это предотвращает зацикливание в ring и повторное применение в mesh.

---

## 8. Формат REPL_PUT

`ReplicationRpcClient.java:52-73` — `sendMultiLeaderReplicationPut()`:
```json
{
  "type": "REPL_PUT",
  "operationId": "uuid",
  "originNodeId": "node-1",
  "sourceNodeId": "node-2",
  "key": "x", "value": "hello",
  "version": { "lamport": 5, "nodeId": "node-1" }
}
```

- `originNodeId` — кто создал запись (не меняется при forwarding)
- `sourceNodeId` — кто переслал (меняется при каждом хопе)
- `version` — оригинальная версия (не меняется)

---

## 9. CLI-команды (CliApp.java)

| Команда | Строка | Что делает |
|---------|--------|------------|
| `setMode` | ~485 | Переключает SINGLE/MULTI, авто-назначает leaders |
| `setTopology` | ~515 | MESH/RING/STAR |
| `setStarCenter` | ~530 | Центр для star |
| `getAll` | ~540 | GET на все узлы, показывает value+lamport+nodeId |
| `clusterDump` | ~570 | DUMP на все узлы с версиями |

---

## 10. Backward compatibility

`VersionedKeyValueStore implements KeyValueStore` — single-leader код использует `put(key, value)` / `get(key)` через интерфейс, ничего не знает о версиях.

`NodeApp.java:21-35` — создаёт **оба** координатора:
```java
VersionedKeyValueStore versionedKeyValueStore = new VersionedKeyValueStore();
DefaultReplicationCoordinator singleCoord = new DefaultReplicationCoordinator(..., versionedKeyValueStore, ...);
MultiLeaderReplicationCoordinator multiCoord = new MultiLeaderReplicationCoordinator(..., versionedKeyValueStore, ...);
requestHandler.setMultiLeaderCoordinator(multiCoord);
```

---

## 11. Потокобезопасность

| Компонент | Механизм |
|-----------|----------|
| `LamportClock` | `AtomicLong` + CAS-loop |
| `VersionedKeyValueStore` | `ConcurrentHashMap` + `putIfAbsent`/`replace` CAS |
| `seenOperationExpirations` | `ConcurrentHashMap` + CAS в `registerAndCheckDuplicate` |
| `replicationExecutor` | `CachedThreadPool` — каждая отправка в своём потоке |

---

## 12. Быстрые ответы на вопросы

**Почему Lamport, а не Vector Clock?** — Для LWW достаточно упорядочить, не нужна causality. Vector Clock = O(N) на версию, Lamport = O(1).

**Может ли ring зациклиться?** — Нет, дедупликация по `operationId` (`NodeRequestHandler.java:210`).

**Что если lamport совпал?** — Tie-break по nodeId (`VersionedValue.java:11`).

**Зачем operationId если есть version?** — `operationId` для дедупликации сообщений, version для LWW-сравнения значений.

**Почему задержка перед отправкой, а не перед применением?** — В multi-mode задержка в `MultiLeaderReplicationCoordinator.java:127` перед `rpcClient.send()`. Симулирует сетевую задержку.

**Что при setMode single после multi?** — `isMultiMode()` вернёт false, PUT идёт через `DefaultReplicationCoordinator`. Старые данные с версиями остаются.
