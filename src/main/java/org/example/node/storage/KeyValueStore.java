package org.example.node.storage;

import java.util.Map;

public interface KeyValueStore {
    void put(String key, String value);

    String get(String key);

    Map<String, String> dump();
}
