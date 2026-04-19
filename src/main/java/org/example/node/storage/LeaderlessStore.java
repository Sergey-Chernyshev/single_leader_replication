package org.example.node.storage;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class LeaderlessStore {
    private final ConcurrentHashMap<String, LeaderlessVersionedValue> data = new ConcurrentHashMap<>();

    public LeaderlessVersionedValue get(String key) {
        return data.get(key);
    }

    public boolean putIfNewer(String key, LeaderlessVersionedValue incoming) {
        while (true) {
            LeaderlessVersionedValue current = data.get(key);
            if (current == null) {
                if (data.putIfAbsent(key, incoming) == null) return true;
                continue;
            }
            if (!incoming.isNewerThan(current)) return false;
            if (data.replace(key, current, incoming)) return true;
        }
    }

    public Map<String, LeaderlessVersionedValue> dump() {
        return Collections.unmodifiableMap(new HashMap<>(data));
    }

    public List<Map.Entry<String, LeaderlessVersionedValue>> getBucket(int bucketIndex) {
        List<Map.Entry<String, LeaderlessVersionedValue>> result = new ArrayList<>();
        for (Map.Entry<String, LeaderlessVersionedValue> entry : data.entrySet()) {
            if (Math.abs(entry.getKey().hashCode()) % 16 == bucketIndex) {
                result.add(entry);
            }
        }
        result.sort(Comparator.comparing(Map.Entry::getKey));
        return result;
    }

    public int size() {
        return data.size();
    }

    public void clear() {
        data.clear();
    }
}
