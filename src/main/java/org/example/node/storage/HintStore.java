package org.example.node.storage;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

public class HintStore {
    private final ConcurrentHashMap<String, CopyOnWriteArrayList<HintRecord>> hints = new ConcurrentHashMap<>();

    public void addHint(HintRecord hint) {
        hints.computeIfAbsent(hint.intendedHomeNodeId(), k -> new CopyOnWriteArrayList<>()).add(hint);
    }

    public List<HintRecord> getHintsForNode(String homeNodeId) {
        CopyOnWriteArrayList<HintRecord> list = hints.get(homeNodeId);
        return list == null ? Collections.emptyList() : Collections.unmodifiableList(list);
    }

    public Map<String, List<HintRecord>> getAllHints() {
        Map<String, List<HintRecord>> result = new LinkedHashMap<>();
        for (Map.Entry<String, CopyOnWriteArrayList<HintRecord>> entry : hints.entrySet()) {
            result.put(entry.getKey(), Collections.unmodifiableList(entry.getValue()));
        }
        return result;
    }

    public void removeHint(String operationId) {
        for (CopyOnWriteArrayList<HintRecord> list : hints.values()) {
            list.removeIf(h -> h.operationId().equals(operationId));
        }
    }

    public void removeHintsForNode(String homeNodeId) {
        hints.remove(homeNodeId);
    }

    public void clear() {
        hints.clear();
    }

    public boolean isEmpty() {
        return hints.isEmpty() || hints.values().stream().allMatch(List::isEmpty);
    }
}
