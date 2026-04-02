package org.example.node.storage;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class VersionedKeyValueStoreTest {

    private VersionedKeyValueStore store;

    @BeforeEach
    void setUp() {
        store = new VersionedKeyValueStore();
    }

    @Test
    void putAndGetBasicInterface() {
        store.put("key1", "value1");
        assertEquals("value1", store.get("key1"));
    }

    @Test
    void getReturnsNullForMissingKey() {
        assertNull(store.get("nonexistent"));
    }

    @Test
    void putVersionedAndGetVersioned() {
        VersionedValue vv = new VersionedValue("hello", 5, "nodeA");
        store.putVersioned("k", vv);
        VersionedValue retrieved = store.getVersioned("k");
        assertNotNull(retrieved);
        assertEquals("hello", retrieved.value());
        assertEquals(5, retrieved.lamport());
        assertEquals("nodeA", retrieved.nodeId());
    }

    @Test
    void putIfNewerAcceptsNewerVersion() {
        store.putVersioned("k", new VersionedValue("old", 3, "A"));
        boolean applied = store.putIfNewer("k", new VersionedValue("new", 5, "A"));
        assertTrue(applied);
        assertEquals("new", store.get("k"));
    }

    @Test
    void putIfNewerRejectsOlderVersion() {
        store.putVersioned("k", new VersionedValue("current", 5, "A"));
        boolean applied = store.putIfNewer("k", new VersionedValue("old", 3, "A"));
        assertFalse(applied);
        assertEquals("current", store.get("k"));
    }

    @Test
    void putIfNewerTieBreakByNodeId() {
        store.putVersioned("k", new VersionedValue("valA", 5, "A"));
        boolean applied = store.putIfNewer("k", new VersionedValue("valB", 5, "B"));
        assertTrue(applied);
        assertEquals("valB", store.get("k"));
    }

    @Test
    void putIfNewerOnEmptyKeyAlwaysApplies() {
        boolean applied = store.putIfNewer("newKey", new VersionedValue("val", 1, "X"));
        assertTrue(applied);
        assertEquals("val", store.get("newKey"));
    }

    @Test
    void dumpReturnsPlainValues() {
        store.putVersioned("a", new VersionedValue("v1", 1, "N"));
        store.putVersioned("b", new VersionedValue("v2", 2, "N"));
        Map<String, String> dumped = store.dump();
        assertEquals(2, dumped.size());
        assertEquals("v1", dumped.get("a"));
        assertEquals("v2", dumped.get("b"));
    }

    @Test
    void dumpVersionedReturnsVersionedValues() {
        VersionedValue vv1 = new VersionedValue("v1", 1, "N1");
        VersionedValue vv2 = new VersionedValue("v2", 2, "N2");
        store.putVersioned("a", vv1);
        store.putVersioned("b", vv2);
        Map<String, VersionedValue> dumped = store.dumpVersioned();
        assertEquals(2, dumped.size());
        assertEquals(vv1, dumped.get("a"));
        assertEquals(vv2, dumped.get("b"));
    }
}
