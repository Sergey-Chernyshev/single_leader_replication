package org.example.node.storage;

public record HintRecord(
        String key,
        String value,
        long lamport,
        String nodeId,
        String operationId,
        String intendedHomeNodeId
) {}
