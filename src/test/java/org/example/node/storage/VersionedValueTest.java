package org.example.node.storage;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class VersionedValueTest {

    @Test
    void higherLamportWins() {
        VersionedValue v1 = new VersionedValue("val", 5, "A");
        VersionedValue v2 = new VersionedValue("val", 3, "B");
        assertTrue(v1.isNewerThan(v2));
    }

    @Test
    void lowerLamportLoses() {
        VersionedValue v1 = new VersionedValue("val", 3, "A");
        VersionedValue v2 = new VersionedValue("val", 5, "B");
        assertFalse(v1.isNewerThan(v2));
    }

    @Test
    void equalLamportHigherNodeIdWins() {
        VersionedValue v1 = new VersionedValue("val", 5, "B");
        VersionedValue v2 = new VersionedValue("val", 5, "A");
        assertTrue(v1.isNewerThan(v2));
    }

    @Test
    void equalLamportLowerNodeIdLoses() {
        VersionedValue v1 = new VersionedValue("val", 5, "A");
        VersionedValue v2 = new VersionedValue("val", 5, "B");
        assertFalse(v1.isNewerThan(v2));
    }

    @Test
    void equalLamportAndNodeIdReturnsFalse() {
        VersionedValue v1 = new VersionedValue("val", 5, "A");
        VersionedValue v2 = new VersionedValue("val", 5, "A");
        assertFalse(v1.isNewerThan(v2));
    }

    @Test
    void nullComparisonReturnsTrue() {
        VersionedValue v1 = new VersionedValue("val", 1, "A");
        assertTrue(v1.isNewerThan(null));
    }
}
