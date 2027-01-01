// Copyright (c) 2026, Alibaba Cloud and its affiliates.
// SPDX-License-Identifier: Apache-2.0

package com.aliyun.odps.ivmark.engine.direct;

import com.aliyun.odps.ivmark.metadata.Schema;
import com.aliyun.odps.ivmark.util.JsonCodec;
import java.io.*;
import java.lang.instrument.Instrumentation;
import java.lang.reflect.*;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.util.*;
import static com.aliyun.odps.ivmark.delta.DeltaConfig.*;

public final class GeneratorBenchmark {
    private static Instrumentation instrumentation;
    private static volatile long blackhole;
    private static final BigInteger MASK = BigInteger.ONE.shiftLeft(256).subtract(BigInteger.ONE);

    public static void premain(String arguments, Instrumentation value) { instrumentation = value; }

    public static void main(String[] arguments) throws Exception {
        BufferedReader input = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        Map<String, Object> spec = object(JsonCodec.read(input.readLine()));
        String mode = (String) spec.get("mode");
        Map<String, Object> result;
        if ("plan".equals(mode)) { result = plan(spec); }
        else if ("returns".equals(mode)) { result = returns(spec); }
        else if ("generate".equals(mode)) { result = generate(spec); }
        else { throw new IllegalArgumentException("Unknown benchmark mode: " + mode); }
        System.out.println(metricsJson(result));
    }

    private static String metricsJson(Object value) { return JsonCodec.write(metricValue(value)); }

    private static Object metricValue(Object value) {
        if (value instanceof Double || value instanceof Float) { return java.math.BigDecimal.valueOf(((Number) value).doubleValue()); }
        if (value instanceof Map) {
            Map<String, Object> result = new LinkedHashMap<>();
            for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
                result.put((String) entry.getKey(), metricValue(entry.getValue()));
            }
            return result;
        }
        if (value instanceof Iterable) {
            List<Object> result = new ArrayList<>();
            for (Object item : (Iterable<?>) value) { result.add(metricValue(item)); }
            return result;
        }
        if (value != null && value.getClass().isArray()) {
            List<Object> result = new ArrayList<>();
            for (int i = 0; i < Array.getLength(value); i++) { result.add(metricValue(Array.get(value, i))); }
            return result;
        }
        return value;
    }

    private static int number(Map<String, Object> spec, String key, int fallback) {
        return spec.containsKey(key) ? ((Number) spec.get(key)).intValue() : fallback;
    }

    private static Map<String, Object> config(Map<String, Object> spec, int scale) {
        Map<String, Object> config = object(JsonCodec.read(JsonCodec.write(spec.get("config"))));
        object(config.get("generate")).put("scale", (long) scale);
        return config;
    }

    private static Map<String, Object> mechanisms() {
        return map("category_count", 10L, "class_count", 40L, "brand_count", 400L,
                "manufacturer_count", 1000L, "market_count", 6L, "division_count", 5L, "company_count", 3L);
    }

    private static Map<String, Object> request(Map<String, Object> config, String action, String table,
                                               int batch, int parallel, int shard) {
        Map<String, Object> request = map("version", DirectDataGenerator.REQUEST_VERSION,
                "config", config, "mechanisms", mechanisms(), "action", action,
                "batch_id", (long) batch, "shards", (long) parallel, "shard", (long) shard);
        if (!"metadata".equals(action)) { request.put("table", table); request.put("framing", "none"); }
        return request;
    }

    private static double median(double[] values) {
        double[] sorted = values.clone();
        Arrays.sort(sorted);
        int middle = sorted.length / 2;
        return sorted.length % 2 == 0 ? (sorted[middle - 1] + sorted[middle]) / 2 : sorted[middle];
    }

    private static Map<String, Object> plan(Map<String, Object> spec) throws Exception {
        List<Object> measurements = new ArrayList<>();
        for (int scale : new int[]{1, 10, 100, 1000, 10000}) {
            measurements.add(planCase(spec, scale, 1, "scale"));
        }
        for (int horizon : new int[]{1, 10, 30, 64, 128}) {
            measurements.add(planCase(spec, 1000, horizon, "horizon"));
        }
        return map("measurements", measurements);
    }

    private static Map<String, Object> planCase(Map<String, Object> spec, int scale, int horizon, String sweep) throws Exception {
        Map<String, Object> config = config(spec, scale);
        Map<String, Object> mechanisms = mechanisms();
        Map<String, Object> request = request(config, "metadata", null, horizon, 1, 0);
        int warmup = number(spec, "warmup", 5), iterations = number(spec, "iterations", 20);
        for (int i = 0; i < warmup; i++) {
            blackhole ^= new DirectGenerationPlan(config, mechanisms, horizon).numericCells;
            blackhole ^= ((Number) new DirectDataGenerator(request).metadata().get("numeric_cells")).longValue();
        }
        double[] planMs = new double[iterations], constructorMs = new double[iterations], metadataMs = new double[iterations];
        DirectGenerationPlan last = null;
        Map<String, Object> metadata = null;
        for (int i = 0; i < iterations; i++) {
            long start = System.nanoTime();
            last = new DirectGenerationPlan(config, mechanisms, horizon);
            planMs[i] = (System.nanoTime() - start) / 1e6;
            blackhole ^= last.numericCells;
            start = System.nanoTime();
            DirectDataGenerator generator = new DirectDataGenerator(request);
            constructorMs[i] = (System.nanoTime() - start) / 1e6;
            start = System.nanoTime();
            metadata = generator.metadata();
            metadataMs[i] = (System.nanoTime() - start) / 1e6;
        }
        Map<String, Object> result = map("sweep", sweep, "scale", scale, "horizon", horizon,
                "plan_median_ms", median(planMs), "constructor_median_ms", median(constructorMs),
                "metadata_median_ms", median(metadataMs), "plan_samples_ms", planMs,
                "constructor_samples_ms", constructorMs, "metadata_samples_ms", metadataMs,
                "numeric_cells", last.numericCells, "plan_reachable_bytes_excluding_schema", reachableBytes(last),
                "plan_cost", metadata.get("plan_cost"));
        System.err.println(metricsJson(result));
        return result;
    }

    private static long reachableBytes(Object root) throws Exception {
        Set<Object> visited = Collections.newSetFromMap(new IdentityHashMap<Object, Boolean>());
        ArrayDeque<Object> queue = new ArrayDeque<>();
        queue.add(root);
        long bytes = 0;
        while (!queue.isEmpty()) {
            Object value = queue.removeFirst();
            if (value instanceof Schema || !visited.add(value)) { continue; }
            bytes += instrumentation.getObjectSize(value);
            Class<?> type = value.getClass();
            if (type.isArray()) {
                if (!type.getComponentType().isPrimitive()) {
                    for (int i = 0; i < Array.getLength(value); i++) {
                        Object element = Array.get(value, i);
                        if (element != null) { queue.add(element); }
                    }
                }
                continue;
            }
            for (Class<?> owner = type; owner != null; owner = owner.getSuperclass()) {
                for (Field field : owner.getDeclaredFields()) {
                    if (Modifier.isStatic(field.getModifiers()) || field.getType().isPrimitive()) { continue; }
                    field.setAccessible(true);
                    Object child = field.get(value);
                    if (child != null) { queue.add(child); }
                }
            }
        }
        return bytes;
    }

    private static Map<String, Object> returns(Map<String, Object> spec) throws Exception {
        List<Object> measurements = new ArrayList<>();
        int operations = number(spec, "operations", 100000), repeats = number(spec, "repeats", 3);
        for (long size : new long[]{1000000L, 10000000L, 100000000L, 1000000000L, 3000000000L}) {
            for (String pattern : new String[]{"sequential", "random"}) {
                for (String operation : new String[]{"selectAvailable", "rankAvailable", "selected"}) {
                    ReturnSelection selection = new ReturnSelection(size, 42L, "benchmark/" + size, 64);
                    long bound = "selectAvailable".equals(operation) ? size - selection.totalReturns() : size;
                    long[] queries = new long[operations];
                    Random random = new Random(42L);
                    for (int i = 0; i < operations; i++) {
                        queries[i] = "sequential".equals(pattern) ? i % bound : Math.floorMod(random.nextLong(), bound);
                    }
                    long[] warm = Arrays.copyOf(queries, Math.min(5000, operations));
                    for (int i = 0; i < 5; i++) { query(selection, operation, warm); }
                    double[] samples = new double[repeats];
                    for (int i = 0; i < repeats; i++) {
                        long start = System.nanoTime();
                        query(selection, operation, queries);
                        samples[i] = (System.nanoTime() - start) / (1000.0 * operations);
                    }
                    Map<String, Object> result = map("size", size, "operation", operation, "pattern", pattern,
                            "operations", operations, "median_us_per_op", median(samples), "samples_us_per_op", samples,
                            "cache_capacity", 64, "cached_nodes", selection.cachedNodes(),
                            "tree_reachable_bytes", reachableBytes(selection), "total_returns", selection.totalReturns(),
                            "bitmap_bytes", (size + 7) / 8, "checksum", blackhole);
                    measurements.add(result);
                    System.err.println(metricsJson(result));
                }
            }
        }
        return map("measurements", measurements);
    }

    private static void query(ReturnSelection selection, String operation, long[] queries) {
        long result = 0;
        for (long q : queries) {
            if ("selectAvailable".equals(operation)) { result ^= selection.selectAvailable(q); }
            else if ("rankAvailable".equals(operation)) { result ^= selection.rankAvailable(q); }
            else { result ^= selection.selected(q) ? 1 : 0; }
        }
        blackhole ^= result;
    }

    private static final class Sink extends OutputStream {
        long bytes, rows;
        final MessageDigest digest;
        final ByteArrayOutputStream line = new ByteArrayOutputStream();
        BigInteger xor = BigInteger.ZERO, sum = BigInteger.ZERO;
        final OutputStream disk;
        Sink(boolean hash, Path path) throws Exception {
            digest = hash ? MessageDigest.getInstance("SHA-256") : null;
            disk = path == null ? null : new BufferedOutputStream(Files.newOutputStream(path));
        }
        public void write(int value) throws IOException { write(new byte[]{(byte) value}, 0, 1); }
        public void write(byte[] data, int offset, int length) throws IOException {
            bytes += length;
            if (disk != null) { disk.write(data, offset, length); }
            int start = offset;
            for (int i = offset; i < offset + length; i++) {
                if (data[i] == '\n') {
                    rows++;
                    if (digest != null) {
                        line.write(data, start, i - start + 1);
                        BigInteger hash = new BigInteger(1, digest.digest(line.toByteArray()));
                        xor = xor.xor(hash); sum = sum.add(hash).and(MASK);
                        line.reset();
                    }
                    start = i + 1;
                }
            }
            if (digest != null && start < offset + length) { line.write(data, start, offset + length - start); }
        }
        public void flush() throws IOException { if (disk != null) { disk.flush(); } }
        public void close() throws IOException { if (disk != null) { disk.close(); } }
    }

    private static Map<String, Object> generate(Map<String, Object> spec) throws Exception {
        int scale = number(spec, "scale", 1), parallel = number(spec, "parallel", 1), shard = number(spec, "shard", 0);
        String phase = (String) spec.get("phase");
        int batch = "history".equals(phase) ? 0 : 1;
        Map<String, Object> config = config(spec, scale);
        Set<String> selected = new HashSet<>();
        if (spec.containsKey("tables")) { for (Object table : (List<?>) spec.get("tables")) { selected.add((String) table); } }
        List<Object> tables = new ArrayList<>();
        for (Schema.Spec table : Schema.getInstance().tables().values()) {
            if (!selected.isEmpty() && !selected.contains(table.name)) { continue; }
            Map<String, Object> packet = request(config, phase, table.name, batch, parallel, shard);
            long start = System.nanoTime();
            DirectDataGenerator generator = new DirectDataGenerator(packet);
            double constructorSeconds = (System.nanoTime() - start) / 1e9;
            Path path = spec.containsKey("disk") ? Paths.get((String) spec.get("disk"), table.name + "-" + shard + ".dat") : null;
            Sink sink = new Sink(Boolean.TRUE.equals(spec.get("hash")), path);
            StringWriter diagnostics = new StringWriter();
            start = System.nanoTime();
            try (PrintWriter writer = new PrintWriter(new OutputStreamWriter(sink, StandardCharsets.UTF_8))) {
                generator.write(writer, new PrintWriter(diagnostics));
            }
            Map<String, Object> receipt = object(JsonCodec.read(diagnostics.toString()));
            if (!Boolean.TRUE.equals(receipt.get("complete")) || !DirectDataGenerator.RECEIPT_VERSION.equals(receipt.get("receipt_version"))
                    || ((Number) receipt.get("physical_count")).longValue() != sink.rows) {
                throw new IllegalStateException("Incomplete generation receipt");
            }
            Map<String, Object> result = map("table", table.name, "rows", sink.rows, "bytes", sink.bytes,
                    "generation_seconds", (System.nanoTime() - start) / 1e9,
                    "constructor_seconds", constructorSeconds, "receipt", receipt);
            if (sink.digest != null) { result.put("sha256_xor", sink.xor.toString(16)); result.put("sha256_sum", sink.sum.toString(16)); }
            tables.add(result);
            System.err.println(metricsJson(result));
        }
        return map("tables", tables, "resolved_config", config, "mechanisms", mechanisms());
    }
}
