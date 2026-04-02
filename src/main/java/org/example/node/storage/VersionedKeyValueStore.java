package org.example.node.storage;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

public class VersionedKeyValueStore implements KeyValueStore {
    private final ConcurrentMap<String, VersionedValue> store = new ConcurrentHashMap<>();

    // ---- KeyValueStore interface (single-leader compatibility) ----

    @Override
    public void put(String key, String value) {
        store.put(key, new VersionedValue(value, 0, ""));
    }

    @Override
    public String get(String key) {
        VersionedValue vv = store.get(key);
        return vv == null ? null : vv.value();
    }

    @Override
    public Map<String, String> dump() {
        Map<String, String> result = new HashMap<>();
        for (Map.Entry<String, VersionedValue> entry : store.entrySet()) {
            result.put(entry.getKey(), entry.getValue().value());
        }
        return Map.copyOf(result);
    }

    // ---- Multi-leader versioned operations ----

    /** Put with LWW: only applies if incoming version is newer. Returns true if applied. */
    public boolean putIfNewer(String key, VersionedValue incoming) {
        while (true) {
            VersionedValue current = store.get(key);
            if (current != null && !incoming.isNewerThan(current)) {
                return false;
            }
            if (current == null) {
                if (store.putIfAbsent(key, incoming) == null) {
                    return true;
                }
                continue;
            }
            if (store.replace(key, current, incoming)) {
                return true;
            }
        }
    }

    /** Versioned put: always applies (for local leader writes). */
    public void putVersioned(String key, VersionedValue vv) {
        store.put(key, vv);
    }

    public VersionedValue getVersioned(String key) {
        return store.get(key);
    }

    /** Dump with versions — for getAll and clusterDump. */
    public Map<String, VersionedValue> dumpVersioned() {
        return Map.copyOf(new HashMap<>(store));
    }
}
