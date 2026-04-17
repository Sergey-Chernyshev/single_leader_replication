package org.example.node.storage;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;

public class MerkleTree {
    private static final int BUCKET_COUNT = 16;
    private final String[] leafHashes = new String[BUCKET_COUNT];
    private String rootHash;

    private MerkleTree() {}

    public static MerkleTree build(LeaderlessStore store) {
        MerkleTree tree = new MerkleTree();
        Map<String, LeaderlessVersionedValue> data = store.dump();

        @SuppressWarnings("unchecked")
        List<Map.Entry<String, LeaderlessVersionedValue>>[] buckets = new List[BUCKET_COUNT];
        for (int i = 0; i < BUCKET_COUNT; i++) buckets[i] = new ArrayList<>();

        for (Map.Entry<String, LeaderlessVersionedValue> entry : data.entrySet()) {
            int bucket = Math.abs(entry.getKey().hashCode()) % BUCKET_COUNT;
            buckets[bucket].add(entry);
        }

        for (int i = 0; i < BUCKET_COUNT; i++) {
            buckets[i].sort(Comparator.comparing(Map.Entry::getKey));
            StringBuilder sb = new StringBuilder();
            for (Map.Entry<String, LeaderlessVersionedValue> entry : buckets[i]) {
                LeaderlessVersionedValue v = entry.getValue();
                sb.append(entry.getKey()).append("|")
                  .append(v.value()).append("|")
                  .append(v.lamport()).append("|")
                  .append(v.nodeId()).append("|")
                  .append(v.operationId());
            }
            tree.leafHashes[i] = sha256(sb.toString());
        }

        String[] level = Arrays.copyOf(tree.leafHashes, BUCKET_COUNT);
        while (level.length > 1) {
            String[] parent = new String[level.length / 2];
            for (int i = 0; i < parent.length; i++) {
                parent[i] = sha256(level[2 * i] + level[2 * i + 1]);
            }
            level = parent;
        }
        tree.rootHash = level[0];
        return tree;
    }

    public String getRootHash() {
        return rootHash;
    }

    public Map<Integer, String> getLeafHashes() {
        Map<Integer, String> result = new LinkedHashMap<>();
        for (int i = 0; i < BUCKET_COUNT; i++) result.put(i, leafHashes[i]);
        return result;
    }

    public List<Integer> findDifferingBuckets(Map<Integer, String> otherLeafHashes) {
        List<Integer> differing = new ArrayList<>();
        for (int i = 0; i < BUCKET_COUNT; i++) {
            String other = otherLeafHashes.get(i);
            if (other == null || !leafHashes[i].equals(other)) {
                differing.add(i);
            }
        }
        return differing;
    }

    public static int bucketFor(String key) {
        return Math.abs(key.hashCode()) % BUCKET_COUNT;
    }

    private static String sha256(String input) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(input.getBytes(StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder();
            for (byte b : hash) hex.append(String.format("%02x", b));
            return hex.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException("SHA-256 not available", e);
        }
    }
}
