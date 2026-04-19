package org.example.benchmark;

import org.example.cli.CliNodeClient;
import org.example.cluster.NodeEndpoint;
import org.example.node.network.JsonLineCodec;
import org.example.protocol.ClusterConfig;
import org.example.protocol.ProtocolConstants;
import org.example.protocol.ProtocolConstants.ClusterMode;
import org.example.protocol.ProtocolConstants.MessageType;
import org.example.protocol.ProtocolConstants.ReplicationMode;
import org.example.protocol.ProtocolConstants.Topology;
import org.example.protocol.ProtocolValidator;
import org.example.protocol.ValidationError;
import org.example.protocol.model.ProtocolMessages;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.text.DecimalFormat;
import java.text.DecimalFormatSymbols;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

public class BenchmarkRunner {
    private static final String CSV_HEADER =
            "timestamp,clusterMode,topology,replicationMode,rf,k,threads,putRatio,totalOps,keySpace,throughputOpsSec,avgMs,p50Ms,p75Ms,p95Ms,p99Ms,successOps,errorOps,convergenceMs";

    private final CliNodeClient nodeClient = new CliNodeClient(new JsonLineCodec());

    public void run(String[] args) {
        RuntimeConfig runtimeConfig = RuntimeConfig.parse(args);
        if (runtimeConfig == null) {
            printUsage();
            return;
        }

        if (runtimeConfig.runMultiMatrix()) {
            runMultiLeaderMatrix(runtimeConfig);
            return;
        }

        if (runtimeConfig.runRequiredMatrix()) {
            runRequiredMatrix(runtimeConfig);
            return;
        }

        BenchmarkConfig config = runtimeConfig.singleBenchmarkConfig();
        if (config == null) {
            printUsage();
            return;
        }
        runSingleBenchmark(config, runtimeConfig);
    }

    private void runRequiredMatrix(RuntimeConfig runtimeConfig) {
        if (runtimeConfig.nodes().size() < 3) {
            System.out.println("requiredMatrix requires at least 3 nodes.");
            return;
        }
        int threads = runtimeConfig.threads();
        int totalOps = runtimeConfig.totalOps();
        int keySpace = runtimeConfig.keySpace();

        List<BenchmarkConfig> matrix = new ArrayList<BenchmarkConfig>();
        double[] putRatios = new double[]{0.8, 0.2};

        for (ReplicationMode mode : new ReplicationMode[]{ReplicationMode.SYNC, ReplicationMode.ASYNC}) {
            for (int rf : new int[]{1, 2, 3}) {
                for (double putRatio : putRatios) {
                    matrix.add(new BenchmarkConfig(mode, rf, null, threads, putRatio, totalOps, keySpace));
                }
            }
        }

        for (ReplicationMode mode : new ReplicationMode[]{ReplicationMode.ASYNC, ReplicationMode.SEMI_SYNC, ReplicationMode.SYNC}) {
            for (double putRatio : putRatios) {
                Integer k = mode == ReplicationMode.SEMI_SYNC ? 1 : null;
                matrix.add(new BenchmarkConfig(mode, 3, k, threads, putRatio, totalOps, keySpace));
            }
        }

        System.out.printf("Running required matrix benchmarks: %d scenarios%n", matrix.size());
        for (int i = 0; i < matrix.size(); i++) {
            BenchmarkConfig config = matrix.get(i);
            System.out.printf(Locale.US, "Scenario %d/%d: mode=%s rf=%d k=%s putRatio=%.2f%n",
                    i + 1,
                    matrix.size(),
                    config.replicationMode().name(),
                    config.replicationFactor(),
                    config.semiSyncAcks(),
                    config.putRatio());
            runSingleBenchmark(config, runtimeConfig);
        }
    }

    private void runMultiLeaderMatrix(RuntimeConfig runtimeConfig) {
        if (runtimeConfig.nodes().size() < 3) {
            System.out.println("multiMatrix requires at least 3 nodes.");
            return;
        }
        int threads = 16;
        int totalOps = 200000;
        int keySpace = 10000;

        List<String> sortedNodes = new ArrayList<>(runtimeConfig.nodes().keySet());
        Collections.sort(sortedNodes);
        String starCenter = runtimeConfig.starCenter() != null ? runtimeConfig.starCenter() : sortedNodes.get(0);

        List<BenchmarkConfig> matrix = new ArrayList<>();

        // Part A (6 runs): multi, mesh/ring/star, putRatio=0.8 and 0.2
        for (Topology topo : new Topology[]{Topology.MESH, Topology.RING, Topology.STAR}) {
            for (double putRatio : new double[]{0.8, 0.2}) {
                matrix.add(new BenchmarkConfig(ReplicationMode.ASYNC, 1, null, threads, putRatio, totalOps, keySpace));
            }
        }

        // Part B (2 runs): multi, mesh, putRatio=1.0, threads=32, keySpace=5 and 10000
        matrix.add(new BenchmarkConfig(ReplicationMode.ASYNC, 1, null, 32, 1.0, totalOps, 5));
        matrix.add(new BenchmarkConfig(ReplicationMode.ASYNC, 1, null, 32, 1.0, totalOps, 10000));

        // Part C (4 runs): single async RF1, single sync RF3, multi mesh, multi star
        // These are comparison runs; first two are single-leader
        matrix.add(new BenchmarkConfig(ReplicationMode.ASYNC, 1, null, threads, 0.8, totalOps, keySpace));
        matrix.add(new BenchmarkConfig(ReplicationMode.SYNC, 3, null, threads, 0.8, totalOps, keySpace));
        matrix.add(new BenchmarkConfig(ReplicationMode.ASYNC, 1, null, threads, 0.8, totalOps, keySpace));
        matrix.add(new BenchmarkConfig(ReplicationMode.ASYNC, 1, null, threads, 0.8, totalOps, keySpace));

        // Topologies and cluster modes for Part A/B/C
        Topology[] topologies = new Topology[]{
                // Part A: mesh, mesh, ring, ring, star, star
                Topology.MESH, Topology.MESH, Topology.RING, Topology.RING, Topology.STAR, Topology.STAR,
                // Part B: mesh, mesh
                Topology.MESH, Topology.MESH,
                // Part C: mesh(single), mesh(single), mesh(multi), star(multi)
                Topology.MESH, Topology.MESH, Topology.MESH, Topology.STAR
        };
        ClusterMode[] clusterModes = new ClusterMode[]{
                // Part A
                ClusterMode.MULTI, ClusterMode.MULTI, ClusterMode.MULTI, ClusterMode.MULTI, ClusterMode.MULTI, ClusterMode.MULTI,
                // Part B
                ClusterMode.MULTI, ClusterMode.MULTI,
                // Part C
                ClusterMode.SINGLE, ClusterMode.SINGLE, ClusterMode.MULTI, ClusterMode.MULTI
        };

        System.out.printf("Running multi-leader matrix benchmarks: %d scenarios%n", matrix.size());
        for (int i = 0; i < matrix.size(); i++) {
            BenchmarkConfig config = matrix.get(i);
            ClusterMode cm = clusterModes[i];
            Topology topo = topologies[i];

            System.out.printf(Locale.US, "Scenario %d/%d: clusterMode=%s topology=%s mode=%s rf=%d putRatio=%.2f keySpace=%d%n",
                    i + 1, matrix.size(), cm.name(), topo.name(),
                    config.replicationMode().name(), config.replicationFactor(),
                    config.putRatio(), config.keySpace());

            RuntimeConfig scenarioConfig = new RuntimeConfig(
                    runtimeConfig.nodes(), runtimeConfig.leaderNodeId(), runtimeConfig.outputPath(),
                    null, config.replicationMode(), null,
                    config.threads(), config.putRatio(), config.totalOps(),
                    false, false,
                    cm, topo, config.keySpace(), topo == Topology.STAR ? starCenter : null
            );
            runSingleBenchmark(config, scenarioConfig);
        }
    }

    private void runSingleBenchmark(
            BenchmarkConfig benchmarkConfig,
            RuntimeConfig runtimeConfig
    ) {
        Map<String, NodeEndpoint> nodes = runtimeConfig.nodes();
        String leaderNodeId = runtimeConfig.leaderNodeId();
        String outputPath = runtimeConfig.outputPath();

        if (!nodes.containsKey(leaderNodeId)) {
            System.out.println("Leader node is not present in --nodes list: " + leaderNodeId);
            return;
        }

        ClusterConfig clusterConfig;
        if (runtimeConfig.clusterMode() == ClusterMode.MULTI) {
            List<String> sortedNodes = new ArrayList<>(nodes.keySet());
            Collections.sort(sortedNodes);
            Set<String> leaders = new LinkedHashSet<>();
            for (int i = 0; i < Math.min(4, sortedNodes.size()); i++) {
                leaders.add(sortedNodes.get(i));
            }
            String star = runtimeConfig.starCenter() != null ? runtimeConfig.starCenter() : sortedNodes.get(0);
            clusterConfig = new ClusterConfig(
                    benchmarkConfig.replicationMode(), benchmarkConfig.replicationFactor(),
                    benchmarkConfig.semiSyncAcks(), 0, 0,
                    ClusterMode.MULTI, runtimeConfig.topology(), star, leaders,
                    Set.of(), Set.of(), 3, 3, ProtocolConstants.WriteQuorumMode.STRICT
            );
        } else {
            clusterConfig = new ClusterConfig(
                    benchmarkConfig.replicationMode(), benchmarkConfig.replicationFactor(),
                    benchmarkConfig.semiSyncAcks(), 0, 0,
                    ClusterMode.SINGLE, Topology.MESH, null, Set.of(),
                    Set.of(), Set.of(), 3, 3, ProtocolConstants.WriteQuorumMode.STRICT
            );
        }

        Optional<ValidationError> configValidation = ProtocolValidator.validateClusterConfig(clusterConfig, nodes.size());
        if (configValidation.isPresent()) {
            System.out.println("Benchmark config is invalid: " + configValidation.get().message());
            return;
        }

        ProtocolMessages.ClusterUpdate update = new ProtocolMessages.ClusterUpdate(leaderNodeId, nodes, clusterConfig);
        Optional<ValidationError> updateValidation = ProtocolValidator.validateClusterUpdate(update);
        if (updateValidation.isPresent()) {
            System.out.println("Cluster update is invalid: " + updateValidation.get().message());
            return;
        }

        broadcastClusterUpdate(nodes, update);
        BenchmarkResult result = executeWorkload(benchmarkConfig, nodes, leaderNodeId, runtimeConfig);

        // Measure convergence time
        long convergenceMs = 0;
        if (runtimeConfig.clusterMode() == ClusterMode.MULTI) {
            String testKey = "bench-convergence-" + UUID.randomUUID();
            // Write a convergence test value to a leader
            try {
                NodeEndpoint leader = nodes.get(leaderNodeId);
                ProtocolMessages.ClientRequest putReq = new ProtocolMessages.ClientRequest(
                        UUID.randomUUID().toString(), "benchmark", MessageType.CLIENT_PUT,
                        testKey, "convergence-test-value"
                );
                nodeClient.sendClientRequest(leader, putReq);
            } catch (IOException ignored) {
            }
            convergenceMs = measureConvergenceTimeMs(nodes, testKey);
        }

        appendResultToCsv(outputPath, benchmarkConfig, result, runtimeConfig, convergenceMs);
        printResult(benchmarkConfig, result, outputPath, runtimeConfig, convergenceMs);
    }

    private void broadcastClusterUpdate(Map<String, NodeEndpoint> nodes, ProtocolMessages.ClusterUpdate update) {
        for (NodeEndpoint endpoint : nodes.values()) {
            String requestId = UUID.randomUUID().toString();
            try {
                ProtocolMessages.NodeResponse response = nodeClient.sendClusterUpdate(endpoint, requestId, update);
                if (response.status() != ProtocolConstants.ResponseStatus.OK) {
                    System.out.printf(
                            "WARN: CLUSTER_UPDATE failed for %s: %s %s%n",
                            endpoint.nodeId(),
                            response.errorCode(),
                            response.errorMessage()
                    );
                }
            } catch (IOException e) {
                System.out.printf("WARN: CLUSTER_UPDATE delivery failed for %s: %s%n", endpoint.nodeId(), e.getMessage());
            }
        }
    }

    private BenchmarkResult executeWorkload(
            BenchmarkConfig benchmarkConfig,
            Map<String, NodeEndpoint> nodes,
            String leaderNodeId,
            RuntimeConfig runtimeConfig
    ) {
        NodeEndpoint leader = nodes.get(leaderNodeId);
        List<NodeEndpoint> nodeEndpoints = new ArrayList<NodeEndpoint>(nodes.values());
        List<Long> latenciesMs = Collections.synchronizedList(new ArrayList<Long>());
        AtomicLong successOps = new AtomicLong();
        AtomicLong errorOps = new AtomicLong();
        AtomicLong counter = new AtomicLong();
        AtomicLong keySpaceCounter = new AtomicLong();

        int keySpace = benchmarkConfig.keySpace();

        // Build leader endpoints for multi-leader mode
        List<NodeEndpoint> leaderEndpoints = new ArrayList<>();
        if (runtimeConfig.clusterMode() == ClusterMode.MULTI) {
            List<String> sortedNodes = new ArrayList<>(nodes.keySet());
            Collections.sort(sortedNodes);
            for (int i = 0; i < Math.min(4, sortedNodes.size()); i++) {
                NodeEndpoint ep = nodes.get(sortedNodes.get(i));
                if (ep != null) leaderEndpoints.add(ep);
            }
        }

        ExecutorService pool = Executors.newFixedThreadPool(benchmarkConfig.threads());
        long startedAtNanos = System.nanoTime();

        for (int t = 0; t < benchmarkConfig.threads(); t++) {
            final int threadId = t;
            pool.submit(() -> {
                java.util.concurrent.ThreadLocalRandom random = java.util.concurrent.ThreadLocalRandom.current();
                while (true) {
                    long opNumber = counter.getAndIncrement();
                    if (opNumber >= benchmarkConfig.totalOps()) {
                        break;
                    }

                    boolean isPut = random.nextDouble() < benchmarkConfig.putRatio();
                    long startedAt = System.nanoTime();
                    try {
                        if (isPut) {
                            NodeEndpoint putTarget;
                            if (!leaderEndpoints.isEmpty()) {
                                putTarget = leaderEndpoints.get(random.nextInt(leaderEndpoints.size()));
                            } else {
                                putTarget = leader;
                            }
                            String key = "bench-key-" + random.nextInt(Math.max(1, keySpace));
                            String value = "bench-value-" + threadId + "-" + opNumber;
                            ProtocolMessages.ClientRequest request = new ProtocolMessages.ClientRequest(
                                    UUID.randomUUID().toString(),
                                    "benchmark",
                                    MessageType.CLIENT_PUT,
                                    key,
                                    value
                            );
                            ProtocolMessages.NodeResponse response = nodeClient.sendClientRequest(putTarget, request);
                            if (response.status() == ProtocolConstants.ResponseStatus.OK) {
                                successOps.incrementAndGet();
                            } else {
                                errorOps.incrementAndGet();
                            }
                        } else {
                            String key = "bench-key-" + random.nextInt(Math.max(1, keySpace));
                            NodeEndpoint target = nodeEndpoints.get(random.nextInt(nodeEndpoints.size()));
                            ProtocolMessages.ClientRequest request = new ProtocolMessages.ClientRequest(
                                    UUID.randomUUID().toString(),
                                    "benchmark",
                                    MessageType.CLIENT_GET,
                                    key,
                                    null
                            );
                            ProtocolMessages.NodeResponse response = nodeClient.sendClientRequest(target, request);
                            if (response.status() == ProtocolConstants.ResponseStatus.OK) {
                                successOps.incrementAndGet();
                            } else {
                                errorOps.incrementAndGet();
                            }
                        }
                    } catch (IOException e) {
                        errorOps.incrementAndGet();
                    } finally {
                        long latencyMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt);
                        latenciesMs.add(latencyMs);
                    }
                }
            });
        }

        pool.shutdown();
        try {
            pool.awaitTermination(30, TimeUnit.MINUTES);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        long elapsedNanos = System.nanoTime() - startedAtNanos;
        double throughputOpsSec = benchmarkConfig.totalOps() * 1_000_000_000.0 / Math.max(1, elapsedNanos);

        return BenchmarkResult.fromMeasurements(latenciesMs, throughputOpsSec, successOps.get(), errorOps.get());
    }

    private long measureConvergenceTimeMs(Map<String, NodeEndpoint> nodes, String testKey) {
        long start = System.currentTimeMillis();
        long timeout = 30_000;
        while (System.currentTimeMillis() - start < timeout) {
            Set<String> values = new HashSet<>();
            for (NodeEndpoint ep : nodes.values()) {
                try {
                    ProtocolMessages.ClientRequest req = ProtocolMessages.ClientRequest.get(
                            UUID.randomUUID().toString(), "benchmark", testKey);
                    ProtocolMessages.NodeResponse resp = nodeClient.sendClientRequest(ep, req);
                    values.add(resp.value());
                } catch (IOException ignored) {
                    values.add("<error>");
                }
            }
            if (values.size() <= 1) {
                return System.currentTimeMillis() - start;
            }
            try { Thread.sleep(50); } catch (InterruptedException e) { break; }
        }
        return System.currentTimeMillis() - start;
    }

    private void appendResultToCsv(String outputPath, BenchmarkConfig benchmarkConfig, BenchmarkResult result,
                                    RuntimeConfig runtimeConfig, long convergenceMs) {
        Path path = Paths.get(outputPath);
        Path parent = path.getParent();
        try {
            if (parent != null) {
                Files.createDirectories(parent);
            }

            boolean fileExists = Files.exists(path);
            List<String> lines = new ArrayList<String>();
            if (!fileExists) {
                lines.add(CSV_HEADER);
            }

            lines.add(toCsvRow(benchmarkConfig, result, runtimeConfig, convergenceMs));
            Files.write(
                    path,
                    lines,
                    StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND
            );
        } catch (IOException e) {
            throw new IllegalStateException("Failed to write benchmark results CSV: " + e.getMessage(), e);
        }
    }

    private String toCsvRow(BenchmarkConfig benchmarkConfig, BenchmarkResult result,
                            RuntimeConfig runtimeConfig, long convergenceMs) {
        DecimalFormat decimalFormat = new DecimalFormat("0.###", DecimalFormatSymbols.getInstance(Locale.US));
        return String.join(",",
                Instant.now().toString(),
                runtimeConfig.clusterMode().name(),
                runtimeConfig.topology().name(),
                benchmarkConfig.replicationMode().name(),
                Integer.toString(benchmarkConfig.replicationFactor()),
                benchmarkConfig.semiSyncAcks() == null ? "" : Integer.toString(benchmarkConfig.semiSyncAcks()),
                Integer.toString(benchmarkConfig.threads()),
                decimalFormat.format(benchmarkConfig.putRatio()),
                Long.toString(benchmarkConfig.totalOps()),
                Integer.toString(benchmarkConfig.keySpace()),
                decimalFormat.format(result.throughputOpsSec()),
                decimalFormat.format(result.avgMs()),
                Long.toString(result.p50Ms()),
                Long.toString(result.p75Ms()),
                Long.toString(result.p95Ms()),
                Long.toString(result.p99Ms()),
                Long.toString(result.successOps()),
                Long.toString(result.errorOps()),
                Long.toString(convergenceMs)
        );
    }

    private void printResult(BenchmarkConfig benchmarkConfig, BenchmarkResult result, String outputPath,
                             RuntimeConfig runtimeConfig, long convergenceMs) {
        System.out.printf(
                Locale.US,
                "Benchmark finished: clusterMode=%s topology=%s mode=%s rf=%d k=%s threads=%d putRatio=%.2f totalOps=%d keySpace=%d%n",
                runtimeConfig.clusterMode().name(),
                runtimeConfig.topology().name(),
                benchmarkConfig.replicationMode().name(),
                benchmarkConfig.replicationFactor(),
                benchmarkConfig.semiSyncAcks(),
                benchmarkConfig.threads(),
                benchmarkConfig.putRatio(),
                benchmarkConfig.totalOps(),
                benchmarkConfig.keySpace()
        );
        System.out.printf(
                Locale.US,
                "throughput=%.2f ops/sec avg=%dms p50=%dms p75=%dms p95=%dms p99=%dms success=%d error=%d convergence=%dms%n",
                result.throughputOpsSec(),
                Math.round(result.avgMs()),
                result.p50Ms(),
                result.p75Ms(),
                result.p95Ms(),
                result.p99Ms(),
                result.successOps(),
                result.errorOps(),
                convergenceMs
        );
        System.out.println("Results appended to: " + outputPath);
    }

    private void printUsage() {
        System.out.println("Usage:");
        System.out.println("  benchmark --nodes <nodeId=host:port,...> --leader <nodeId> --mode async|semi-sync|sync --rf <int> [--k <int>]");
        System.out.println("            [--threads <int>] [--putRatio <0..1>] [--totalOps <int>] [--output <path>]");
        System.out.println("            [--clusterMode single|multi] [--topology mesh|ring|star] [--keySpace <int>] [--starCenter <nodeId>]");
        System.out.println("  benchmark --nodes <...> --leader <nodeId> --requiredMatrix true [--threads <int>] [--totalOps <int>] [--output <path>]");
        System.out.println("  benchmark --nodes <...> --leader <nodeId> --multiMatrix true [--output <path>] [--starCenter <nodeId>]");
    }

    private record RuntimeConfig(
            Map<String, NodeEndpoint> nodes,
            String leaderNodeId,
            String outputPath,
            Integer rf,
            ReplicationMode mode,
            Integer k,
            int threads,
            double putRatio,
            int totalOps,
            boolean runRequiredMatrix,
            boolean runMultiMatrix,
            ClusterMode clusterMode,
            Topology topology,
            int keySpace,
            String starCenter
    ) {
        static RuntimeConfig parse(String[] args) {
            Map<String, String> options = parseOptions(args);

            Map<String, NodeEndpoint> nodes = parseNodes(options.get("--nodes"));
            if (nodes.isEmpty()) {
                System.out.println("Missing or invalid --nodes argument.");
                return null;
            }

            String leaderNodeId = options.get("--leader");
            if (leaderNodeId == null || leaderNodeId.isBlank()) {
                leaderNodeId = nodes.keySet().iterator().next();
            }

            boolean requiredMatrix = Boolean.parseBoolean(options.getOrDefault("--requiredMatrix", "false"));
            boolean multiMatrix = Boolean.parseBoolean(options.getOrDefault("--multiMatrix", "false"));
            String output = options.getOrDefault("--output", "benchmarks/results.csv");
            int threads = parseInt(options.getOrDefault("--threads", "16"), 16);
            int totalOps = parseInt(options.getOrDefault("--totalOps", "10000"), 10000);
            double putRatio = parseDouble(options.getOrDefault("--putRatio", "0.5"), 0.5);

            Integer rf = options.containsKey("--rf") ? parseInt(options.get("--rf"), 0) : null;
            Integer k = options.containsKey("--k") ? parseInt(options.get("--k"), 0) : null;
            ReplicationMode mode = parseReplicationMode(options.get("--mode"));

            String rawClusterMode = options.get("--clusterMode");
            ClusterMode clusterMode = ClusterMode.SINGLE;
            if (rawClusterMode != null) {
                try { clusterMode = ClusterMode.valueOf(rawClusterMode.toUpperCase()); }
                catch (Exception ignored) {}
            }
            String rawTopology = options.get("--topology");
            Topology topology = Topology.MESH;
            if (rawTopology != null) {
                try { topology = Topology.valueOf(rawTopology.toUpperCase()); }
                catch (Exception ignored) {}
            }
            int keySpace = parseInt(options.getOrDefault("--keySpace", "10000"), 10000);
            String starCenter = options.get("--starCenter");

            // Also trigger multi matrix via --requiredMatrix true --clusterMode multi
            if (requiredMatrix && clusterMode == ClusterMode.MULTI) {
                multiMatrix = true;
                requiredMatrix = false;
            }

            return new RuntimeConfig(nodes, leaderNodeId, output, rf, mode, k, threads, putRatio, totalOps,
                    requiredMatrix, multiMatrix, clusterMode, topology, keySpace, starCenter);
        }

        BenchmarkConfig singleBenchmarkConfig() {
            if (rf == null || mode == null) {
                return null;
            }
            return new BenchmarkConfig(mode, rf, k, threads, putRatio, totalOps, keySpace);
        }

        private static Map<String, String> parseOptions(String[] args) {
            Map<String, String> options = new HashMap<String, String>();
            List<String> values = new ArrayList<String>(Arrays.asList(args));
            for (int i = 0; i < values.size(); i++) {
                String token = values.get(i);
                if (!token.startsWith("--")) {
                    continue;
                }
                if (i + 1 >= values.size()) {
                    options.put(token, "");
                    continue;
                }
                options.put(token, values.get(++i));
            }
            return options;
        }

        private static Map<String, NodeEndpoint> parseNodes(String rawNodes) {
            if (rawNodes == null || rawNodes.isBlank()) {
                return Map.of();
            }

            Map<String, NodeEndpoint> result = new LinkedHashMap<String, NodeEndpoint>();
            String[] nodeSpecs = rawNodes.split(",");
            for (String nodeSpec : nodeSpecs) {
                String trimmed = nodeSpec.trim();
                if (trimmed.isEmpty()) {
                    continue;
                }

                String[] idAndAddress = trimmed.split("=", 2);
                if (idAndAddress.length != 2) {
                    continue;
                }
                String nodeId = idAndAddress[0].trim();
                String[] hostAndPort = idAndAddress[1].trim().split(":", 2);
                if (hostAndPort.length != 2) {
                    continue;
                }
                int port = parseInt(hostAndPort[1].trim(), -1);
                if (nodeId.isEmpty() || hostAndPort[0].trim().isEmpty() || port <= 0) {
                    continue;
                }
                result.put(nodeId, new NodeEndpoint(nodeId, hostAndPort[0].trim(), port));
            }
            return result;
        }

        private static ReplicationMode parseReplicationMode(String rawMode) {
            if (rawMode == null || rawMode.isBlank()) {
                return null;
            }
            return switch (rawMode.toLowerCase(Locale.ROOT)) {
                case "async" -> ReplicationMode.ASYNC;
                case "semi-sync" -> ReplicationMode.SEMI_SYNC;
                case "sync" -> ReplicationMode.SYNC;
                default -> null;
            };
        }

        private static int parseInt(String rawValue, int fallback) {
            try {
                return Integer.parseInt(rawValue);
            } catch (Exception e) {
                return fallback;
            }
        }

        private static double parseDouble(String rawValue, double fallback) {
            try {
                double value = Double.parseDouble(rawValue);
                if (value < 0.0 || value > 1.0) {
                    return fallback;
                }
                return value;
            } catch (Exception e) {
                return fallback;
            }
        }
    }

    private record BenchmarkConfig(
            ReplicationMode replicationMode,
            int replicationFactor,
            Integer semiSyncAcks,
            int threads,
            double putRatio,
            int totalOps,
            int keySpace
    ) {
    }

    private record BenchmarkResult(
            double throughputOpsSec,
            double avgMs,
            long p50Ms,
            long p75Ms,
            long p95Ms,
            long p99Ms,
            long successOps,
            long errorOps
    ) {
        static BenchmarkResult fromMeasurements(
                List<Long> latenciesMs,
                double throughputOpsSec,
                long successOps,
                long errorOps
        ) {
            if (latenciesMs.isEmpty()) {
                return new BenchmarkResult(throughputOpsSec, 0, 0, 0, 0, 0, successOps, errorOps);
            }

            List<Long> sorted = new ArrayList<Long>(latenciesMs);
            sorted.sort(Long::compareTo);
            long sum = 0;
            for (Long latency : sorted) {
                sum += latency;
            }

            return new BenchmarkResult(
                    throughputOpsSec,
                    sum / (double) sorted.size(),
                    percentile(sorted, 50),
                    percentile(sorted, 75),
                    percentile(sorted, 95),
                    percentile(sorted, 99),
                    successOps,
                    errorOps
            );
        }

        private static long percentile(List<Long> sorted, int percentile) {
            if (sorted.isEmpty()) {
                return 0;
            }
            int index = (int) Math.ceil((percentile / 100.0) * sorted.size()) - 1;
            int bounded = Math.max(0, Math.min(index, sorted.size() - 1));
            return sorted.get(bounded);
        }
    }
}
