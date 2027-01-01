package com.aliyun.odps.ivmark.engine.direct;

import com.aliyun.odps.ivmark.metadata.Schema;
import com.aliyun.odps.ivmark.util.JsonCodec;

import com.aliyun.odps.ivmark.engine.direct.DirectGenerationPlan.Cohort;
import com.aliyun.odps.ivmark.engine.direct.DirectGenerationPlan.Group;
import com.aliyun.odps.ivmark.engine.direct.DirectGenerationPlan.ReturnRange;
import com.aliyun.odps.ivmark.engine.direct.DirectGenerationPlan.StockDay;
import org.testng.annotations.Test;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.io.Writer;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import static com.aliyun.odps.ivmark.delta.DeltaConfig.*;
import static com.aliyun.odps.ivmark.engine.direct.DirectGenerationPlan.*;
import static org.testng.Assert.*;

public class DirectDataGeneratorTest
{
    static final Schema SCHEMA = Schema.getInstance();

    public static Map<String, Object> config(long sample, long seed)
    {
        List<String> groups = new ArrayList<>(ENTITIES);
        for (Channel c : CHANNELS) { groups.add(c.name + "_orders"); groups.add(c.name + "_returns"); }
        groups.add("inventory");
        Map<String, Object> options = new LinkedHashMap<>();
        for (String group : ENTITIES) {
            if (!SCHEMA.table("s_" + group).scd) { options.put(group, map("profile", "update")); }
        }
        return map("type", "generate", "generate", map("data_model", "ods_v1", "scale", 1L, "seed", seed, "jar", "", "sample_limit", sample),
                "cdc", map("profile", "mixed", "delta_size", "size", "profiles", map("mixed", Arrays.asList(2L, 2L, 1L),
                        "update", Arrays.asList(0L, 1L, 0L), "delete", Arrays.asList(0L, 0L, 1L)),
                        "delta_sizes", map("size", "0.5"), "groups", groups, "group_options", options, "schedule", map(),
                        "round_granularity", "day", "lookback_days", 365L, "intensity", "1"));
    }

    public static Map<String, Object> mechanisms()
    {
        return map("category_count", 10L, "class_count", 40L, "brand_count", 400L, "manufacturer_count", 1000L,
                "market_count", 6L, "division_count", 5L, "company_count", 3L);
    }

    public static Map<String, Object> request(Map<String, Object> config, String action, String table, int batch, int shards, int shard)
    {
        Map<String, Object> r = map("version", "generator-request-v2", "config", config, "mechanisms", mechanisms(), "action", action,
                "batch_id", (long) batch, "shards", (long) shards, "shard", (long) shard);
        if (table != null) { r.put("table", table); }
        if (!action.equals("metadata")) { r.put("framing", "none"); }
        return r;
    }

    private static Map<String, Object> copy(Map<String, Object> value) { return object(JsonCodec.read(JsonCodec.write(value))); }
    private static Map<String, Object> cdc(Map<String, Object> cfg) { return object(cfg.get("cdc")); }
    private static void scope(Map<String, Object> cfg, String... groups)
    {
        cdc(cfg).put("groups", Arrays.asList(groups));
        object(cdc(cfg).get("group_options")).keySet().retainAll(Arrays.asList(groups));
    }
    private static void profile(Map<String, Object> cfg, String value)
    {
        cdc(cfg).put("profile", value);
        for (String group : new ArrayList<>(object(cdc(cfg).get("group_options")).keySet())) {
            object(cdc(cfg).get("group_options")).put(group, map("profile", value));
        }
    }
    private static void sizes(Map<String, Object> cfg, String ratio)
    {
        cdc(cfg).put("delta_sizes", map("size", ratio, "zero", "0.000001", "half", "0.5", "full", "1"));
    }
    private static Map<String, Object> hourlyOverrides(String profile)
    {
        Map<String, Object> result = new LinkedHashMap<>();
        for (String group : ENTITIES) {
            if (SCHEMA.table("s_" + group).scd) {
                result.put(group, profile == null ? map("delta_size", "zero") : map("profile", profile));
            }
        }
        return result;
    }
    private static DirectDataGenerator generator(Map<String, Object> cfg, int horizon)
    {
        return new DirectDataGenerator(request(cfg, "metadata", null, horizon, 1, 0));
    }
    private static void fails(Runnable runnable, String reason)
    {
        try { runnable.run(); fail("Expected " + reason); }
        catch (IllegalArgumentException | ArithmeticException | IllegalStateException expected) {
            assertTrue(expected.getMessage() != null && expected.getMessage().contains(reason), "Expected " + reason + "; got " + expected.getClass().getSimpleName());
        }
    }
    private static String tag(String key) { return Schema.sha256(key.getBytes(StandardCharsets.UTF_8)).substring(0, 12); }
    private static Map<String, Map<String, Object>> snapshot(DirectDataGenerator g, String table, int at)
    {
        Map<String, Map<String, Object>> result = new TreeMap<>();
        g.snapshot(table, at, row -> {
            String pk = SCHEMA.table(table).rowKey(row); assertTrue(result.put(pk, new LinkedHashMap<>(row)) == null, table + "/duplicate/" + tag(pk));
        });
        assertEquals((long) result.size(), g.count(table, at), table + "/count"); return result;
    }
    private static List<DirectDataGenerator.Operation> operations(DirectDataGenerator g, String table, int batch)
    {
        List<DirectDataGenerator.Operation> ops = new ArrayList<>(); g.operations(table, batch, ops::add); return ops;
    }
    private static boolean frozen(DirectDataGenerator g, String table)
    {
        return SCHEMA.table(table).kind.equals("static") || g.plan.dictionaryCounts.containsKey(table);
    }
    private static String emittedDigest(DirectDataGenerator g) throws Exception
    {
        MessageDigest data = MessageDigest.getInstance("SHA-256"); StringWriter receipt = new StringWriter();
        java.io.OutputStream discard = new java.io.OutputStream() {
            public void write(int value) {}
            public void write(byte[] bytes, int offset, int length) {}
        };
        PrintWriter out = new PrintWriter(new OutputStreamWriter(new DigestOutputStream(discard, data), StandardCharsets.UTF_8));
        PrintWriter err = new PrintWriter(receipt);
        g.write(out, err); out.flush(); err.flush();
        // Completion receipts bind the full request, unlike the CDC-independent data bytes.
        Map<String, Object> completion = object(JsonCodec.read(receipt.toString()));
        assertEquals(completion.get("receipt_version"), "generator-completion-v1"); assertEquals(completion.get("complete"), true);
        return Schema.sha256(data.digest());
    }
    private static String emittedDigest(Map<String, Object> cfg, String action, String table, int batch) throws Exception
    {
        return emittedDigest(new DirectDataGenerator(request(cfg, action, table, batch, 1, 0)));
    }
    private static List<String> wireRows(DirectDataGenerator g)
    {
        StringWriter data = new StringWriter(), receipt = new StringWriter(); g.write(new PrintWriter(data), new PrintWriter(receipt));
        List<String> result = new ArrayList<>();
        for (String line : data.toString().split("\n")) { if (!line.isEmpty()) { result.add(line); } }
        Collections.sort(result); return result;
    }

    @Test public void historyBytesBindOnlySeedScaleSampleAndMechanisms() throws Exception
    {
        for (long sample : new long[] {12, 24}) {
            List<Map<String, Object>> configs = new ArrayList<>(); List<Integer> horizons = new ArrayList<>();
            for (int h : new int[] {1, 2, 4, 128}) {
                Map<String, Object> cfg = config(sample, 43); sizes(cfg, "0.5");
                if (h == 128) { cdc(cfg).put("intensity", "0"); } configs.add(cfg); horizons.add(h);
            }
            Map<String, Object> quarter = config(sample, 43); sizes(quarter, "0.25"); configs.add(quarter); horizons.add(4);
            for (String mode : Arrays.asList("update", "C-append")) {
                Map<String, Object> cfg = config(sample, 43); profile(cfg, mode); sizes(cfg, mode.equals("update") ? "0.5" : "0.25"); configs.add(cfg); horizons.add(4);
            }
            Map<String, Object> orders = config(sample, 43); sizes(orders, "0.25");
            scope(orders, "store_orders", "store_returns", "web_orders", "web_returns"); configs.add(orders); horizons.add(2);
            Map<String, Object> entities = config(sample, 43); scope(entities, "item", "warehouse", "customer_address");
            profile(entities, "update"); sizes(entities, "0.25"); cdc(entities).put("lookback_days", 1L); configs.add(entities); horizons.add(4);
            Map<String, Object> stock = config(sample, 43); scope(stock, "inventory"); cdc(stock).put("lookback_days", 1L); configs.add(stock); horizons.add(4);
            Map<String, Object> midnight = config(sample, 43); sizes(midnight, "0.25"); cdc(midnight).put("round_granularity", "hour"); configs.add(midnight); horizons.add(1);
            Map<String, Object> hour = config(sample, 43); sizes(hour, "0.25"); cdc(hour).put("round_granularity", "hour"); Map<String, Object> schedule = map();
            for (int b = 2; b <= 4; b++) { schedule.put(Integer.toString(b), map("groups", hourlyOverrides(null))); }
            cdc(hour).put("schedule", schedule); configs.add(hour); horizons.add(4);
            Map<String, Object> sparse = config(sample, 43); scope(sparse, "inventory"); sizes(sparse, "0.25");
            cdc(sparse).put("round_granularity", "hour"); cdc(sparse).put("lookback_days", 1L); cdc(sparse).put("intensity", "0");
            cdc(sparse).put("schedule", map("1", map("intensity", "1"), "128", map("intensity", "1"))); configs.add(sparse); horizons.add(128);
            assertTrue(configs.size() >= 10); Map<String, String> expected = new LinkedHashMap<>();
            for (int i = 0; i < configs.size(); i++) {
                DirectDataGenerator planned = generator(configs.get(i), horizons.get(i));
                assertEquals(planned.count("time_dim", 0), 86400L); assertEquals(planned.count("date_dim", 0), 219L); assertEquals(planned.rows.rowSeeks, 0L);
                for (String table : SCHEMA.tables().keySet()) {
                    String digest = emittedDigest(configs.get(i), "history", table, 0);
                    if (i == 0) { expected.put(table, digest); } else { assertEquals(digest, expected.get(table), table + "/baseline/config" + i); }
                }
            }
        }
    }

    @Test public void horizonExtensionsAndLargerFutureBudgetsPreserveEveryPrefixByte() throws Exception
    {
        for (String unit : Arrays.asList("day", "hour")) {
            for (int prefix : new int[] {2, 4}) {
                int futureHorizon = prefix * 2;
                Map<String, Object> extended = config(24, 42); sizes(extended, "0.25"); cdc(extended).put("round_granularity", unit); Map<String, Object> schedule = map();
                for (int b = 2; b <= futureHorizon; b++) {
                    if (unit.equals("hour")) { schedule.put(Integer.toString(b), map("groups", hourlyOverrides("C-append"))); }
                }
                Map<String, Object> later = unit.equals("hour") ? hourlyOverrides("C-append") : map();
                later.put("item", map("profile", "C-append", "delta_size", "half")); later.put("warehouse", map("profile", "C-append", "delta_size", "half"));
                later.put("inventory", map("profile", "upsert", "delta_size", "full"));
                schedule.put(Integer.toString(prefix + 1), map("profile", "C-append", "delta_size", "half", "groups", later)); cdc(extended).put("schedule", schedule);
                Map<String, Object> shorter = copy(extended); object(cdc(shorter).get("schedule")).keySet().removeIf(key -> Integer.parseInt(key) > prefix);
                DirectDataGenerator small = generator(shorter, prefix), large = generator(extended, futureHorizon);
                assertTrue(large.plan.groups.get("item").cohorts.stream().anyMatch(c -> c.birth > prefix));
                for (int b = 0; b <= prefix; b++) {
                    for (String table : SCHEMA.tables().keySet()) {
                        if (b > 0 && frozen(small, table)) { assertTrue(operations(large, table, b).isEmpty()); continue; }
                        assertTrue(snapshot(small, table, b).equals(snapshot(large, table, b)), table + "/planned-prefix/" + b);
                        assertEquals(emittedDigest(shorter, "snapshot", table, b), emittedDigest(extended, "snapshot", table, b), table + "/snapshot/prefix" + b + "/" + unit);
                        if (b > 0) { assertEquals(emittedDigest(shorter, "delta", table, b), emittedDigest(extended, "delta", table, b), table + "/delta/prefix" + b + "/" + unit); }
                    }
                }
                for (StockDay old : small.plan.stockDays) {
                    StockDay newer = large.plan.stockDays.stream().filter(day -> day.date.equals(old.date)).findFirst().get();
                    assertEquals(newer.itemCount, old.itemCount); assertEquals(newer.warehouseCount, old.warehouseCount);
                    for (long rank = 0; rank < Math.min(24, old.size); rank++) { assertEquals(newer.pair(rank), old.pair(rank)); }
                }
                for (int shards : new int[] {3, 4}) {
                    for (int shard = 0; shard < shards; shard++) {
                        for (String action : Arrays.asList("snapshot", "delta")) {
                            assertTrue(wireRows(new DirectDataGenerator(request(shorter, action, "s_inventory", prefix, shards, shard))).equals(
                                    wireRows(new DirectDataGenerator(request(extended, action, "s_inventory", prefix, shards, shard)))), "inventory/future-sharding/" + unit);
                        }
                    }
                }
            }
        }
    }

    private static long[] independentBudget(Map<String, Object> cfg, Map<String, Object> baseline, String group, int batch)
    {
        Map<String, Object> c = cdc(cfg), entry = optional(object(c.get("schedule")), Integer.toString(batch));
        String special = group.equals("inventory") ? "upsert" : group.endsWith("_returns") ? "append" : null;
        Map<String, Object> resolved = map("profile", special == null ? c.get("profile") : special, "delta_size", c.get("delta_size"));
        resolved.putAll(optional(object(c.get("group_options")), group));
        if (entry.containsKey("delta_size")) { resolved.put("delta_size", entry.get("delta_size")); }
        if (special == null && entry.containsKey("profile")) { resolved.put("profile", entry.get("profile")); }
        resolved.putAll(optional(optional(entry, "groups"), group));
        BigDecimal ratio = new BigDecimal(object(c.get("delta_sizes")).get(resolved.get("delta_size")).toString());
        BigDecimal intensity = new BigDecimal(entry.getOrDefault("intensity", c.get("intensity")).toString());
        long total = BigDecimal.valueOf(((Number) baseline.get(group)).longValue()).multiply(ratio).multiply(intensity).toBigInteger().longValueExact();
        List<?> weights = special != null || resolved.get("profile").equals("C-append") ? Arrays.asList(1L, 0L, 0L) : (List<?>) object(c.get("profiles")).get(resolved.get("profile"));
        BigInteger sum = BigInteger.ZERO; for (Object weight : weights) { sum = sum.add(new BigInteger(weight.toString())); }
        long[] result = new long[4]; result[3] = total; BigInteger[] remainder = new BigInteger[3]; long assigned = 0;
        for (int i = 0; i < 3; i++) {
            BigInteger[] qr = BigInteger.valueOf(total).multiply(new BigInteger(weights.get(i).toString())).divideAndRemainder(sum);
            result[i] = qr[0].longValueExact(); remainder[i] = qr[1]; assigned += result[i];
        }
        List<Integer> order = new ArrayList<>(Arrays.asList(0, 1, 2));
        order.sort((a, b) -> { int comparison = remainder[b].compareTo(remainder[a]); return comparison == 0 ? Integer.compare(a, b) : comparison; });
        for (int i = 0; i < total - assigned; i++) { result[order.get(i)]++; } return result;
    }

    private static final class Observations
    {
        long realUpdates, scdDeletes, historicalDeletes, earlierBirthReferences, lateItemReturns, independentReturns, upserts;
        final Set<String> kinds = new HashSet<>();
    }

    private static Observations independentOracle(Map<String, Object> cfg, int horizon, boolean python) throws Exception
    {
        DirectDataGenerator g = generator(cfg, horizon); Observations seen = new Observations();
        Map<String, Map<String, Map<String, Object>>> state = new LinkedHashMap<>();
        Map<String, String> frozenHashes = new LinkedHashMap<>(); Set<Long> publishedSequences = new HashSet<>(); long maximum = 0;
        for (String table : SCHEMA.tables().keySet()) {
            state.put(table, snapshot(g, table, 0)); if (frozen(g, table)) { frozenHashes.put(table, stateHash(state.get(table))); }
            for (Map<String, Object> row : state.get(table).values()) {
                if (row.containsKey("source_sequence")) {
                    long seq = (Long) row.get("source_sequence"); assertTrue(publishedSequences.add(seq), table + "/baseline/sequence"); maximum = Math.max(maximum, seq);
                }
            }
        }
        verifyForeignKeys(state); verifyAmounts(state); verifyScdDays(state);
        Map<String, Map<String, Integer>> deleted = new HashMap<>();
        for (Schema.Spec spec : SCHEMA.tables().values()) { if (spec.scd) { deleted.put(spec.name, new HashMap<>()); } }
        List<Object> frames = new ArrayList<>(); frames.add(pythonDynamicSnapshot(g, state)); Map<String, Object> staticInput = pythonStaticSnapshot(g, state);
        for (int batch = 1; batch <= horizon; batch++) {
            long priorMaximum = maximum; Set<Long> afterSequences = new HashSet<>(); boolean active = false;
            Map<String, List<DirectDataGenerator.Operation>> batchOps = new LinkedHashMap<>();
            for (String table : SCHEMA.tables().keySet()) {
                Schema.Spec spec = SCHEMA.table(table); List<DirectDataGenerator.Operation> ops = operations(g, table, batch); batchOps.put(table, ops);
                if (frozen(g, table)) { assertTrue(ops.isEmpty(), table + "/static-delta"); continue; }
                active |= !ops.isEmpty(); Map<String, Map<String, Object>> materialized = state.get(table); Set<String> touched = new HashSet<>(); long[] actual = new long[4];
                for (DirectDataGenerator.Operation op : ops) {
                    seen.kinds.add(op.logical); Map<String, Object> image = op.after == null ? op.before : op.after;
                    String pk = spec.rowKey(image), context = table + "/b" + batch + "/" + tag(pk); assertTrue(touched.add(pk), context + "/duplicate");
                    if (op.logical.equals("I")) { assertTrue(op.before == null, context + "/insert-before"); }
                    if (op.logical.equals("U") || op.logical.equals("D")) { assertTrue(op.before != null, context + "/missing-before"); }
                    if (op.logical.equals("U") && Arrays.asList("head", "line", "return").contains(spec.kind)) {
                        for (Schema.ForeignKey ref : Schema.foreignKeys(SCHEMA)) {
                            if (!ref.source.equals(table) || !SCHEMA.table(ref.target).scd) { continue; }
                            assertTrue(fk(op.before, ref.columns, ref.encoding, true).equals(fk(op.after, ref.columns, ref.encoding, true)), context + "/moved-binding");
                        }
                    }
                    if (op.before != null) {
                        assertTrue(op.before.equals(materialized.get(spec.rowKey(op.before))), context + "/before");
                        if (op.logical.equals("U") && !spec.kind.equals("head")) {
                            boolean changed = false;
                            for (Schema.Column field : spec.columns) {
                                if (!field.audit && !Arrays.asList("source_version", "effective_from_raw", "source_valid_to_raw").contains(field.name)
                                        && !Objects.equals(op.before.get(field.name), op.after.get(field.name))) { changed = true; }
                            }
                            assertTrue(changed, context + "/audit-only"); seen.realUpdates++;
                        }
                    }
                    if (spec.scd && op.logical.equals("D")) {
                        seen.scdDeletes++; String business = op.before.get(spec.businessKey.get(0)).toString();
                        if (referenced(state, table, op.before)) { seen.historicalDeletes++; } assertTrue(deleted.get(table).put(business, batch) == null, context + "/redelete");
                    }
                    if (op.after != null) {
                        long seq = (Long) op.after.get("source_sequence"); assertTrue(seq > priorMaximum, context + "/past-sequence");
                        assertTrue(afterSequences.add(seq), context + "/duplicate-sequence"); assertTrue(publishedSequences.add(seq), context + "/reused-sequence"); maximum = Math.max(maximum, seq);
                        assertEquals(op.after.get("batch_id"), (long) batch, context + "/batch"); assertEquals(op.after.get("gmt_modified"), TIME.format(g.plan.windows[batch].start), context + "/time");
                        if (spec.scd && op.before != null) {
                            assertEquals(op.op, "I", context + "/physical"); assertEquals(op.after.get("op_type"), op.logical, context + "/logical");
                            assertEquals((Long) op.after.get("source_version"), Long.valueOf((Long) op.before.get("source_version") + 1), context + "/version");
                            assertEquals(op.after.get("gmt_create"), op.after.get("gmt_modified"), context + "/new-version-created"); assertTrue(materialized.containsKey(spec.rowKey(op.before)), context + "/history");
                        }
                        else if (op.before != null) { assertEquals(op.after.get("gmt_create"), op.before.get("gmt_create"), context + "/created"); }
                    }
                    if (op.op.equals("I")) { assertTrue(materialized.put(pk, new LinkedHashMap<>(op.after)) == null, context + "/insert-existing"); }
                    else if (op.op.equals("D")) { assertTrue(materialized.remove(pk) != null, context + "/delete-absent"); }
                    else { assertEquals(op.op, "U"); assertTrue(materialized.put(pk, new LinkedHashMap<>(op.after)) != null, context + "/update-absent"); }
                    if (spec.scd && op.before != null) { assertTrue(op.before.equals(materialized.get(spec.rowKey(op.before))), context + "/history-mutated"); }
                    int index = op.logical.equals("I") ? 0 : op.logical.equals("U") ? 1 : op.logical.equals("D") ? 2 : 3; actual[index]++;
                    if (spec.kind.equals("return") && op.logical.equals("I")) { seen.independentReturns++; } if (op.logical.equals("UPSERT")) { seen.upserts++; }
                }
                if (spec.kind.equals("head") || spec.kind.equals("entity") && !table.equals("s_inventory")) {
                    long[] budget = ((List<?>) cdc(cfg).get("groups")).contains(spec.group) ? independentBudget(cfg, g.plan.counts, spec.group, batch) : new long[4];
                    for (int i = 0; i < 3; i++) { assertEquals(actual[i], budget[i], table + "/logical-budget/" + i); }
                }
                if (spec.kind.equals("return")) {
                    long[] budget = ((List<?>) cdc(cfg).get("groups")).contains(spec.group) ? independentBudget(cfg, g.plan.counts, spec.group, batch) : new long[4]; assertEquals(actual[0], budget[0], table + "/independent-return-budget");
                }
                if (table.equals("s_inventory")) {
                    long[] budget = ((List<?>) cdc(cfg).get("groups")).contains("inventory") ? independentBudget(cfg, g.plan.counts, "inventory", batch) : new long[4]; assertEquals(actual[3], budget[3], table + "/upsert-budget");
                }
                assertTrue(snapshot(g, table, batch).equals(materialized), table + "/snapshot/b" + batch);
            }
            observeNewReferences(g, batchOps, deleted, batch, seen); verifyForeignKeys(state); verifyAmounts(state); verifyScdDays(state);
            if (active || batch == horizon) { frames.add(pythonDynamicSnapshot(g, state)); }
        }
        for (String table : frozenHashes.keySet()) { assertEquals(stateHash(snapshot(g, table, horizon)), frozenHashes.get(table), table + "/static-final"); }
        if (python) { verifyWithPython(Arrays.asList(staticInput, frames)); } return seen;
    }
    private static String stateHash(Map<String, Map<String, Object>> rows) { return Schema.sha256(JsonCodec.write(rows).getBytes(StandardCharsets.UTF_8)); }
    private static boolean referenced(Map<String, Map<String, Map<String, Object>>> state, String table, Map<String, Object> target)
    {
        for (Schema.ForeignKey ref : Schema.foreignKeys(SCHEMA)) {
            if (!ref.target.equals(table) || !ref.targetColumns.contains("source_version") || SCHEMA.table(ref.source).kind.equals("snapshot")) { continue; }
            List<Object> expected = fk(target, ref.targetColumns, ref.encoding, false);
            for (Map<String, Object> row : state.get(ref.source).values()) { if (fk(row, ref.columns, ref.encoding, true).equals(expected)) { return true; } }
        }
        return false;
    }
    private static void observeNewReferences(DirectDataGenerator g, Map<String, List<DirectDataGenerator.Operation>> operations,
            Map<String, Map<String, Integer>> deleted, int batch, Observations seen)
    {
        Map<String, Object> roles = object(SCHEMA.registry().get("temporal_reference_roles"));
        for (Schema.ForeignKey ref : Schema.foreignKeys(SCHEMA)) {
            Schema.Spec target = SCHEMA.table(ref.target), source = SCHEMA.table(ref.source);
            if (!target.scd || !ref.targetColumns.contains("source_version") || source.kind.equals("snapshot")) { continue; }
            String role = optional(roles, ref.source).getOrDefault(ref.columns.get(0), "IDENTITY_ONLY").toString();
            for (DirectDataGenerator.Operation op : operations.get(ref.source)) {
                if (!op.logical.equals("I") && !op.logical.equals("UPSERT")) { continue; }
                List<Object> key = fk(op.after, ref.columns, ref.encoding, true); if (key.contains(null)) { continue; }
                String business = key.get(ref.targetColumns.indexOf(target.businessKey.get(0))).toString();
                long virtual = scdVirtualKey(decodeBusinessNumber(business)); Cohort cohort = g.plan.groups.get(target.group).cohort(virtual);
                if (cohort.birth > 0 && cohort.birth < batch) { seen.earlierBirthReferences++; }
                if (role.equals("EVENT")) { assertFalse(deleted.get(ref.target).containsKey(business), ref.source + "/new-deleted-reference/" + tag(business)); }
                if (source.kind.equals("return") && ref.target.equals("s_item") && deleted.get(ref.target).containsKey(business)) { assertEquals(role, "SALE_LINE"); seen.lateItemReturns++; }
            }
        }
    }

    @Test public void threeSeedAll36SequentialBusinessOracleAndPythonSourceGate() throws Exception
    {
        long updates = 0, historical = 0, laterReferences = 0, returns = 0, upserts = 0; Set<String> kinds = new HashSet<>();
        for (long seed : new long[] {42, 43, 89}) {
            Observations seen = independentOracle(config(24, seed), 4, true);
            updates += seen.realUpdates; historical += seen.historicalDeletes; laterReferences += seen.earlierBirthReferences;
            returns += seen.independentReturns; upserts += seen.upserts; kinds.addAll(seen.kinds); assertTrue(seen.scdDeletes > 0);
        }
        assertTrue(kinds.containsAll(Arrays.asList("I", "U", "D", "UPSERT")));
        assertTrue(updates > 0); assertTrue(historical > 0); assertTrue(laterReferences > 0); assertTrue(returns > 0); assertTrue(upserts > 0);
    }

    @Test public void independentPythonVerifierRejectsManualBusinessCorruption() throws Exception
    {
        DirectDataGenerator g = generator(config(24, 43), 4);
        Map<String, Map<String, Map<String, Object>>> state = new LinkedHashMap<>();
        for (String table : SCHEMA.tables().keySet()) { state.put(table, snapshot(g, table, 0)); }
        String script = "import json,sys,copy\nfrom ivmark.data.verify import verify_snapshot\n" +
                "static,frames=json.load(sys.stdin)\nframe=dict(static); frame.update(frames[0])\n" +
                "assert not verify_snapshot(frame,temporal=True)\n" +
                "for fault in ('quantity','amount','refund','orphan','version','chronology','mask','snapshot','duplicate'):\n" +
                "    bad=copy.deepcopy(frame)\n    ret=bad['s_store_returns'][0]\n" +
                "    if fault=='quantity': ret['sret_return_qty']=1000000\n" +
                "    elif fault=='amount': ret['sret_return_amt']='0.01'\n" +
                "    elif fault=='refund': ret['sret_refunded_cash']='99999.99'\n" +
                "    elif fault=='orphan': ret['sret_purchase_id']='999999999999'\n" +
                "    elif fault=='version': ret['source_item_version']=999999\n" +
                "    elif fault=='chronology': ret['sret_return_date']='1900-01-01'\n" +
                "    elif fault=='mask': bad['s_warehouse'][0]['source_null_mask']='{}'\n" +
                "    elif fault=='snapshot': bad['s_product'][0]['snapshot_id']='broken'\n" +
                "    else: bad['s_store_returns'].append(copy.deepcopy(ret))\n" +
                "    assert verify_snapshot(bad,temporal=True),fault\nprint('[]')\n";
        runPythonOracle(Arrays.asList(pythonStaticSnapshot(g, state), Arrays.asList(pythonDynamicSnapshot(g, state))), script);
    }

    @Test public void historyReturnsEnumerateFullFlatDomainAndMetadataCountsExactly()
    {
        long zeroOrders = 0, multiOrders = 0, nonFirstLines = 0;
        for (long seed : new long[] {42, 43, 89}) {
            DirectDataGenerator g = generator(config(24, seed), 0);
            assertEquals(g.plan.horizon, 0); assertEquals(g.plan.windows.length, 1);
            for (Channel channel : CHANNELS) {
                Set<String> expected = new HashSet<>();
                for (Cohort c : g.plan.groups.get(channel.name + "_orders").cohorts) {
                    List<long[]> lines = new ArrayList<>();
                    for (long rank = 0; rank < c.size; rank++) {
                        for (int line = 1; line <= lineCount(channel, c.offset + rank + 1); line++) { lines.add(new long[] {c.key(rank), line}); }
                    }
                    ReturnSelection selection = new ReturnSelection(lines.size(), seed, channel.name + "/0/" + c.offset + "/" + c.size, 64);
                    Map<Long, Long> counts = new HashMap<>();
                    for (int flat = 0; flat < lines.size(); flat++) {
                        if (!selection.selected(flat)) { continue; } long[] target = lines.get(flat);
                        expected.add(JsonCodec.write(Arrays.asList(channel.name.equals("store") ? Long.toString(target[0]) : target[0], target[1])));
                        counts.put(target[0], counts.getOrDefault(target[0], 0L) + 1); if (target[1] != 1) { nonFirstLines++; }
                    }
                    for (long rank = 0; rank < c.size; rank++) { long count = counts.getOrDefault(c.key(rank), 0L); if (count == 0) { zeroOrders++; } if (count > 1) { multiOrders++; } }
                }
                Map<String, Map<String, Object>> actual = snapshot(g, channel.returns, 0);
                assertEquals(actual.keySet(), expected, channel.returns + "/explicit-flat-membership");
                Map<String, Object> metadata = ((List<?>) g.metadata().get("tables")).stream().map(Schema::object)
                        .filter(t -> channel.returns.equals(t.get("table"))).findFirst().get();
                assertEquals(((Number) metadata.get("history_count")).longValue(), (long) expected.size());
                assertEquals(((Number) g.plan.counts.get(channel.name + "_returns")).longValue(), g.plan.groups.get(channel.name + "_orders").baseline, "Return budget denominator remains orders");
            }
        }
        assertTrue(zeroOrders > 0); assertTrue(multiOrders > 0); assertTrue(nonFirstLines > 0);
    }

    @Test public void aZeroReturnExampleIsValidAndCompletesWithoutSyntheticRows()
    {
        boolean emptyExample = false;
        for (long seed = 1; seed <= 64; seed++) {
            DirectDataGenerator g = generator(config(1, seed), 0); long total = 0;
            for (Channel c : CHANNELS) { total += g.count(c.returns, 0); }
            if (total != 0) { continue; }
            emptyExample = true;
            for (Channel c : CHANNELS) {
                DirectDataGenerator data = new DirectDataGenerator(request(config(1, seed), "history", c.returns, 0, 1, 0));
                StringWriter out = new StringWriter(), err = new StringWriter(); data.write(new PrintWriter(out), new PrintWriter(err));
                assertEquals(out.toString(), "");
                Map<String, Object> receipt = object(JsonCodec.read(err.toString()));
                assertEquals(receipt.get("physical_count"), 0L); assertEquals(receipt.get("complete"), true);
                Map<String, Object> framed = request(config(1, seed), "history", c.returns, 0, 1, 0);
                framed.put("framing", "records"); out.getBuffer().setLength(0); err.getBuffer().setLength(0);
                new DirectDataGenerator(framed).write(new PrintWriter(out), new PrintWriter(err));
                assertTrue(out.toString().startsWith("C|0|0|")); assertEquals(out.toString().split("\n").length, 1);
                assertEquals(object(JsonCodec.read(err.toString())).get("physical_count"), 0L);
            }
            break;
        }
        assertTrue(emptyExample, "Small deterministic seed grid must include a naturally empty return sample");
    }

    @Test public void deletedItemsKeepSaleVersionIdentityForLateReturns() throws Exception
    {
        Map<String, Object> roles = object(SCHEMA.registry().get("temporal_reference_roles"));
        assertEquals(object(roles.get("s_store_returns")).get("sret_item_id"), "SALE_LINE"); assertEquals(object(roles.get("s_store_returns")).get("sret_store_id"), "EVENT");
        long late = 0, historical = 0;
        for (long seed : new long[] {42, 43, 89}) {
            Map<String, Object> cfg = config(24, seed); scope(cfg, "item", "store_returns", "catalog_returns", "web_returns"); sizes(cfg, "0.25"); cdc(cfg).put("intensity", "0");
            cdc(cfg).put("schedule", map("2", map("intensity", "1", "groups", map("item", map("profile", "delete"))),
                    "3", map("intensity", "1", "groups", map("item", map("delta_size", "zero"), "store_returns", map("delta_size", "half"),
                            "catalog_returns", map("delta_size", "half"), "web_returns", map("delta_size", "half")))));
            Observations seen = independentOracle(cfg, 3, true); late += seen.lateItemReturns; historical += seen.historicalDeletes;
        }
        assertTrue(late > 0); assertTrue(historical > 0);
    }

    @Test public void hourlyMidnightChangesAndTwentyFiveBatchOracle() throws Exception
    {
        Map<String, Object> cfg = config(12, 43); sizes(cfg, "0.25"); cdc(cfg).put("round_granularity", "hour"); cdc(cfg).put("intensity", "0");
        cdc(cfg).put("schedule", map("1", map("intensity", "1"), "2", map("intensity", "1", "groups", hourlyOverrides(null)), "25", map("intensity", "1")));
        Observations seen = independentOracle(cfg, 25, true); assertTrue(seen.scdDeletes > 0); assertTrue(seen.upserts > 0);
    }

    private static Map<String, Object> pythonStaticSnapshot(DirectDataGenerator g, Map<String, Map<String, Map<String, Object>>> state)
    {
        Map<String, Object> result = new LinkedHashMap<>(); for (String table : state.keySet()) { if (frozen(g, table)) { result.put(table, new ArrayList<>(state.get(table).values())); } } return result;
    }
    private static Map<String, Object> pythonDynamicSnapshot(DirectDataGenerator g, Map<String, Map<String, Map<String, Object>>> state)
    {
        Map<String, Object> result = new LinkedHashMap<>(); for (String table : state.keySet()) { if (!frozen(g, table)) { result.put(table, new ArrayList<>(state.get(table).values())); } } return result;
    }
    private static void verifyWithPython(List<Object> snapshots) throws Exception
    {
        String script = "import json,sys,hashlib,duckdb\n" +
                "from ivmark.data.verify import verify_snapshot\n" +
                "from ivmark.workload import verify as pipeline\n" +
                "static,frames=json.load(sys.stdin)\nerrors=[]\n" +
                "with duckdb.connect(':memory:') as connection:\n" +
                "    connection.execute('SET threads=2')\n" +
                "    pipeline.create_inputs(connection)\n" +
                "    for table,rows in static.items():\n" +
                "        pipeline.insert_rows(connection,table,rows)\n" +
                "    for i,dynamic in enumerate(frames):\n" +
                "        frame=dict(static); frame.update(dynamic)\n" +
                "        errors.extend(str(i)+'/verify/'+hashlib.sha256(str(e).encode()).hexdigest()[:12] for e in verify_snapshot(frame,temporal=True))\n" +
                "        for table,rows in dynamic.items():\n" +
                "            connection.execute('DELETE FROM \\\"'+table+'\\\"')\n" +
                "            pipeline.insert_rows(connection,table,rows)\n" +
                "        errors.extend(str(i)+'/source/'+hashlib.sha256(str(e).encode()).hexdigest()[:12] for e in pipeline.source_errors(connection))\n" +
                "print(json.dumps(errors))\nsys.exit(bool(errors))\n";
        runPythonOracle(snapshots, script);
    }
    private static void runPythonOracle(List<Object> snapshots, String script) throws Exception
    {
        java.nio.file.Path root = java.nio.file.Paths.get(System.getProperty("user.dir")); if (root.getFileName().toString().equals("generator")) { root = root.getParent(); }
        script = "import sys; assert sys.version_info[:2] == (3,10), 'Independent oracle requires Python 3.10'\n" + script;
        Process process = new ProcessBuilder(System.getProperty("generator.python", "python3.10"), "-c", script)
                .directory(root.toFile()).redirectErrorStream(true).start();
        java.util.concurrent.ExecutorService io = java.util.concurrent.Executors.newFixedThreadPool(2);
        try {
            java.util.concurrent.Future<byte[]> output = io.submit(() -> com.google.common.io.ByteStreams.toByteArray(process.getInputStream()));
            java.util.concurrent.Future<?> input = io.submit(() -> {
                try (java.io.OutputStream sink = process.getOutputStream()) { sink.write(JsonCodec.write(snapshots).getBytes(StandardCharsets.UTF_8)); } return null;
            });
            try { input.get(120, java.util.concurrent.TimeUnit.SECONDS); }
            catch (java.util.concurrent.ExecutionException error) {
                assertTrue(process.waitFor(120, java.util.concurrent.TimeUnit.SECONDS), "Python oracle input-failure timeout");
                byte[] detail = output.get(30, java.util.concurrent.TimeUnit.SECONDS);
                throw new AssertionError("Python oracle input failure/" + Schema.sha256(detail).substring(0, 12), error.getCause());
            }
            assertTrue(process.waitFor(120, java.util.concurrent.TimeUnit.SECONDS), "Python oracle timeout");
            String result = new String(output.get(30, java.util.concurrent.TimeUnit.SECONDS), StandardCharsets.UTF_8);
            if (process.exitValue() != 0 || !result.trim().equals("[]")) {
                java.nio.file.Path diagnostic = java.nio.file.Paths.get(System.getProperty("ods.direct.oracle.output", "target"), "oracle-" + tag(result)).toAbsolutePath();
                java.nio.file.Files.createDirectories(diagnostic);
                java.nio.file.Files.write(diagnostic.resolve("output.txt"), result.getBytes(StandardCharsets.UTF_8));
                java.nio.file.Files.write(diagnostic.resolve("snapshots.json"), JsonCodec.write(snapshots).getBytes(StandardCharsets.UTF_8));
                java.nio.file.Files.write(diagnostic.resolve("oracle.py"), script.getBytes(StandardCharsets.UTF_8));
            }
            assertTrue(process.exitValue() == 0 && result.trim().equals("[]"), "Python oracle rejected/" + tag(result));
        }
        finally { process.destroyForcibly(); io.shutdownNow(); }
    }

    private static List<Object> fk(Map<String, Object> row, List<String> fields, String encoding, boolean source)
    {
        List<Object> key = new ArrayList<>();
        for (String field : fields) {
            Object value = row.get(field);
            if (source && value != null) {
                if (encoding.equals("date")) { value = LocalDate.parse(value.toString()).toEpochDay() + 2440588; }
                if (encoding.equals("clock")) { value = (long) LocalTime.parse(value.toString()).toSecondOfDay(); }
                if (encoding.equals("integer")) { value = Long.valueOf(value.toString()); }
            }
            key.add(value);
        }
        return key;
    }
    private static void verifyForeignKeys(Map<String, Map<String, Map<String, Object>>> state)
    {
        for (Schema.ForeignKey reference : Schema.foreignKeys(SCHEMA)) {
            Set<List<Object>> targets = new HashSet<>(); for (Map<String, Object> row : state.get(reference.target).values()) { targets.add(fk(row, reference.targetColumns, reference.encoding, false)); }
            for (Map<String, Object> row : state.get(reference.source).values()) {
                List<Object> key = fk(row, reference.columns, reference.encoding, true);
                if (key.contains(null)) {
                    if (reference.targetColumns.contains("source_version")) { assertTrue(key.stream().allMatch(Objects::isNull), reference.source + "/partial-null"); } continue;
                }
                assertTrue(targets.contains(key), reference.source + "/FK/" + tag(JsonCodec.write(key)));
            }
        }
        for (Schema.Spec spec : SCHEMA.tables().values()) {
            for (Map<String, Object> row : state.get(spec.name).values()) {
                if (!row.containsKey("source_null_mask")) { continue; }
                Map<String, Object> mask = object(JsonCodec.read(row.get("source_null_mask").toString())); String domain = spec.kind.equals("snapshot") ? row.get("source_domain").toString() : spec.generator;
                assertEquals(row.get("source_null_mask"), com.aliyun.odps.ivmark.row.SourceRow.nullMask(domain, 0), spec.name + "/mask"); assertEquals(mask.get("version"), "named-native-v3");
                if (spec.kind.equals("snapshot")) { assertEquals(row.get("snapshot_id"), Schema.sha256(spec.snapshotPayload(row).getBytes(StandardCharsets.UTF_8)), spec.name + "/content-address"); }
            }
        }
    }
    private static void verifyAmounts(Map<String, Map<String, Map<String, Object>>> state)
    {
        for (Channel c : CHANNELS) {
            for (Map<String, Object> ret : state.get(c.returns).values()) {
                long order = Long.parseLong(ret.get(c.rid).toString()), line = (Long) ret.get(c.rp + "_line_number");
                Map<String, Object> sale = state.get(c.line).get(JsonCodec.write(Arrays.asList(order, line))); assertTrue(sale != null, c.returns + "/sale/" + tag(Long.toString(order)));
                checkReturn(c, ret, sale); assertEquals(ret.get(c.rp + "_item_id"), sale.get(c.lp + "_item_id")); assertEquals(ret.get("source_item_version"), sale.get("source_item_version"));
                assertEquals(new BigDecimal(ret.get(c.rp + "_return_amt").toString()), new BigDecimal(sale.get(c.price).toString()).multiply(BigDecimal.valueOf((Long) ret.get(c.rp + "_return_qty"))));
                Map<String, Object> head = state.get(c.head).get(JsonCodec.write(Arrays.asList(order)));
                assertNotNull(head); LocalDateTime sold = LocalDate.parse(head.get(c.date).toString()).atStartOfDay().plusSeconds((Long) head.get(c.time));
                LocalDateTime returned = LocalDate.parse(ret.get(c.rp + "_return_date").toString()).atTime(LocalTime.parse(ret.get(c.rp + "_return_time").toString()));
                assertFalse(returned.isBefore(sold), c.returns + "/chronology");
                if (c.name.equals("catalog")) {
                    assertEquals(ret.get("cret_call_center_id"), head.get("cord_call_center_id")); assertEquals(ret.get("source_call_center_version"), head.get("source_call_center_version"));
                }
                if (c.name.equals("web")) {
                    assertEquals(ret.get("web_page_id"), sale.get("wlin_web_page_id")); assertEquals(ret.get("source_web_page_version"), sale.get("source_web_page_version"));
                    assertEquals(ret.get("wret_web_site_id"), sale.get("web_site_id"));
                }
            }
        }
    }
    private static BigDecimal amount(Map<String, Object> row, String field) { return new BigDecimal(row.get(field).toString()); }
    private static void checkReturn(Channel c, Map<String, Object> ret, Map<String, Object> sale)
    {
        long quantity = ((Number) ret.get(c.rp + "_return_qty")).longValue();
        assertTrue(quantity > 0 && quantity <= ((Number) sale.get(c.lp + "_quantity")).longValue(), c.returns + "/quantity");
        BigDecimal gross = amount(sale, c.price).multiply(BigDecimal.valueOf(quantity));
        assertEquals(amount(ret, c.rp + "_return_amt"), gross);
        assertEquals(amount(ret, c.rp + "_return_tax"), gross.multiply(amount(sale, "tax_percentage")).setScale(2, java.math.RoundingMode.DOWN));
        String credit = c.name.equals("store") ? "store_credit" : c.name.equals("catalog") ? "merchant_credit" : "account_credit";
        assertEquals(amount(ret, c.rp + "_refunded_cash").add(amount(ret, c.rp + "_reversed_charge")).add(amount(ret, c.rp + "_" + credit)), gross);
        assertTrue(amount(ret, c.rp + "_return_fee").signum() >= 0); assertTrue(amount(ret, c.rp + "_return_ship_cost").signum() >= 0);
    }
    private static void verifyScdDays(Map<String, Map<String, Map<String, Object>>> state)
    {
        Map<String, List<Map<String, Object>>> raw = new LinkedHashMap<>(), daily = new LinkedHashMap<>();
        for (Schema.Spec spec : SCHEMA.tables().values()) {
            raw.put(spec.name, new ArrayList<>(state.get(spec.name).values())); List<Map<String, Object>> images = new ArrayList<>(); Set<String> days = new HashSet<>();
            Map<Object, Long> lastVersion = new HashMap<>(); Map<Object, String> lastTime = new HashMap<>(); List<Map<String, Object>> ordered = new ArrayList<>(state.get(spec.name).values());
            if (spec.scd) { ordered.sort(java.util.Comparator.comparingLong(row -> (Long) row.get("source_version"))); }
            for (Map<String, Object> row : ordered) {
                if (!spec.scd) { images.add(row); continue; }
                Object business = row.get(spec.businessKey.get(0)); String time = row.get("effective_from_raw").toString();
                assertTrue(days.add(business + "/" + time.substring(0, 10)), spec.name + "/same-day/" + tag(business.toString())); long version = (Long) row.get("source_version");
                assertEquals(version, lastVersion.getOrDefault(business, 0L) + 1, spec.name + "/version-gap");
                if (lastTime.containsKey(business)) { assertTrue(time.compareTo(lastTime.get(business)) > 0, spec.name + "/time-order"); }
                lastVersion.put(business, version); lastTime.put(business, time); Map<String, Object> image = new LinkedHashMap<>(row);
                image.put("effective_from_raw", time.substring(0, 10) + "T00:00:00"); images.add(image);
            }
            daily.put(spec.name, images);
        }
        Map<String, Object> temporal = new com.aliyun.odps.ivmark.util.TemporalValidator(SCHEMA).temporalReport(raw), dailyTemporal = new com.aliyun.odps.ivmark.util.TemporalValidator(SCHEMA).temporalReport(daily);
        assertEquals(temporal.get("status"), "NO_OBSERVED_RISK_IN_SAMPLE", "raw temporal"); assertEquals(dailyTemporal.get("status"), "NO_OBSERVED_RISK_IN_SAMPLE", "DWD date temporal");
        assertTrue((Long) temporal.get("checked") > 0); assertTrue((Long) dailyTemporal.get("checked") > 0);
    }

    @Test public void cohortRankPrefixesUpdatesAndReturnSlotsMatchIndependentCounters()
    {
        DirectDataGenerator g = generator(config(24, 89), 4);
        for (Group group : g.plan.groups.values()) {
            assertEquals(group.cohorts.stream().filter(c -> c.birth == 0).count(), group.name.endsWith("_orders") ? Math.min(2160, group.baseline) : 1L);
            Map<Cohort, Long> cumulativeU = new HashMap<>(), deleted = new HashMap<>(); Map<Long, Long> revisions = new HashMap<>();
            Map<Long, Integer> changed = new HashMap<>(), retired = new HashMap<>();
            for (Cohort c : group.cohorts) {
                for (long rank = 0; rank < c.size; rank++) {
                    long key = c.key(rank); assertEquals(c.rank(key), rank); assertEquals(c.lineOrdinal(key), c.offset + rank + 1); assertTrue(group.cohort(key) == c); assertEquals(c.event(key, c.birth), key);
                }
            }
            for (int b = 1; b <= 4; b++) {
                Budget budget = g.plan.windows[b].budgets.get(group.name); long d = budget == null ? 0 : budget.delete, u = budget == null ? 0 : budget.update;
                boolean scd = ENTITIES.contains(group.name) && SCHEMA.table("s_" + group.name).scd;
                for (Cohort c : group.cohorts) {
                    long before = deleted.getOrDefault(c, 0L); boolean eligible = c.birth < b;
                    if (scd) { eligible &= c.time().toLocalDate().isBefore(g.plan.windows[b].start.toLocalDate()); }
                    if (group.name.endsWith("_orders")) { eligible &= !c.time().isBefore(g.plan.windows[b].lookback); }
                    long take = eligible ? Math.min(d, c.size - before) : 0; d -= take; long now = before + take; deleted.put(c, now); assertEquals(c.deleted[b], now);
                    for (long rank = before; rank < now; rank++) { retired.put(c.key(rank), b); }
                }
                for (Cohort c : group.cohorts) {
                    boolean eligible = c.birth < b && (!scd || c.time().toLocalDate().isBefore(g.plan.windows[b].start.toLocalDate()));
                    if (group.name.endsWith("_orders")) { eligible &= !c.time().isBefore(g.plan.windows[b].lookback); }
                    long floor = deleted.get(c); if (group.name.equals("customer_address") && c.birth == 0) { floor = Math.max(floor, Math.max(1, c.size / 2)); }
                    long alive = c.size - floor, oldU = cumulativeU.getOrDefault(c, 0L), take = eligible ? Math.min(u, alive) : 0; u -= take; Set<Long> selected = new HashSet<>();
                    for (long i = 0; i < take; i++) {
                        long key = c.key(floor + (oldU + i) % alive); assertTrue(selected.add(key)); assertEquals(c.updateKey(b, i), key);
                        revisions.put(key, revisions.getOrDefault(key, 0L) + 1); changed.put(key, b);
                    }
                    cumulativeU.put(c, oldU + take); assertEquals(c.updateCount(b), take); assertEquals(c.updates[b], oldU + take);
                    for (long rank = 0; rank < c.size; rank++) {
                        long key = c.key(rank); assertEquals(c.updated(key, b), selected.contains(key)); assertEquals(c.revision(key, b), (long) revisions.getOrDefault(key, 0L));
                        assertEquals(c.changed(key, b), (int) changed.getOrDefault(key, c.birth)); assertEquals(c.retired(key, b), retired.containsKey(key));
                        assertEquals(c.retiredAt(key, b), (int) retired.getOrDefault(key, 129)); assertEquals(c.event(key, b), key);
                    }
                }
                assertEquals(d, 0L); assertEquals(u, 0L);
            }
        }
        for (Channel channel : CHANNELS) {
            Map<Cohort, List<long[]>> all = new HashMap<>(), available = new HashMap<>();
            Map<Cohort, Set<Integer>> historical = new HashMap<>();
            for (Cohort c : g.plan.groups.get(channel.name + "_orders").cohorts) {
                List<long[]> lines = new ArrayList<>(), slots = new ArrayList<>(); Set<Integer> selected = new HashSet<>();
                for (long rank = 0; rank < c.size; rank++) {
                    for (int line = 1; line <= lineCount(channel, c.offset + rank + 1); line++) { lines.add(new long[] {c.key(rank), line}); }
                }
                ReturnSelection tree = c.birth == 0 ? new ReturnSelection(lines.size(), 89,
                        channel.name + "/" + c.birth + "/" + c.offset + "/" + c.size, 64)
                        : ReturnSelection.empty(lines.size(), 89, channel.name + "/" + c.birth + "/" + c.offset + "/" + c.size);
                long prefix = 0;
                for (int flat = 0; flat < lines.size(); flat++) {
                    long[] target = lines.get(flat); assertTrue(Arrays.equals(c.returns.targetLine(flat), target));
                    if (tree.selected(flat)) { selected.add(flat); assertEquals(c.returns.event(target[0], (int) target[1]), -1L); }
                    else { assertEquals(c.returns.event(target[0], (int) target[1]), prefix++); slots.add(target); }
                }
                assertEquals(c.returns.size, (long) slots.size()); assertEquals(tree.totalReturns(), (long) selected.size());
                for (int slot = 0; slot < slots.size(); slot++) { assertTrue(Arrays.equals(c.returns.target(slot), slots.get(slot))); }
                long enumeratedPrefix = 0;
                for (long rank = 0; rank <= c.size; rank++) {
                    assertEquals(c.returns.prefix(c.offset + rank), enumeratedPrefix);
                    if (rank < c.size) {
                        long key = c.key(rank); for (long[] slot : slots) { if (slot[0] == key) { enumeratedPrefix++; } }
                    }
                }
                all.put(c, lines); available.put(c, slots); historical.put(c, selected);
            }
            Map<Cohort, Long> previousEnds = new HashMap<>(), appendCounts = new HashMap<>();
            for (int b = 1; b <= 4; b++) {
                long need = independentBudget(config(24, 89), g.plan.counts, channel.name + "_returns", b)[0];
                for (Cohort c : g.plan.groups.get(channel.name + "_orders").cohorts) {
                    ReturnRange range = c.returns;
                    long end = previousEnds.getOrDefault(c, 0L), start = end, take = 0, deletedSlots = 0;
                    for (long[] slot : available.get(c)) { if (c.rank(slot[0]) < c.deleted[b]) { deletedSlots++; } }
                    if (need > 0 && c.birth < b && !c.time().isBefore(g.plan.windows[b].lookback)) {
                        start = Math.max(end, deletedSlots); take = Math.min(need, available.get(c).size() - start); end = start + take; need -= take;
                    }
                    previousEnds.put(c, end); appendCounts.put(c, appendCounts.getOrDefault(c, 0L) + take);
                    assertEquals(range.starts[b], start); assertEquals(range.ends[b], end); assertEquals(range.prefix[b], (long) appendCounts.get(c));
                }
                assertEquals(need, 0L);
            }
            for (Cohort c : g.plan.groups.get(channel.name + "_orders").cohorts) {
                ReturnRange r = c.returns; List<long[]> slots = available.get(c), lines = all.get(c);
                for (int b = c.birth; b <= 4; b++) {
                    long live = 0;
                    for (int flat = 0; flat < lines.size(); flat++) {
                        long[] target = lines.get(flat); int born = historical.get(c).contains(flat) ? 0 : -1;
                        for (int slot = 0; slot < slots.size(); slot++) {
                            if (!Arrays.equals(slots.get(slot), target)) { continue; }
                            for (int at = c.birth + 1; at <= b; at++) { if (r.starts[at] <= slot && slot < r.ends[at]) { born = at; break; } }
                        }
                        assertEquals(r.born(target[0], (int) target[1], b), born);
                        if (born >= 0 && c.rank(target[0]) >= c.deleted[b]) { live++; }
                    }
                    assertEquals(r.liveCount(b), live);
                    if (b > c.birth) { assertTrue(r.starts[b] <= r.ends[b]); for (long slot = r.starts[b]; slot < r.ends[b]; slot++) { assertFalse(c.retired(r.target(slot)[0], b)); } }
                }
            }
        }
    }

    @Test public void fixedSequenceBlocksAndPrpOrderLineOrdinals()
    {
        Map<String, Object> cfg = config(0, 43); cdc(cfg).put("intensity", "0"); DirectDataGenerator g = generator(cfg, 2);
        assertEquals(g.plan.objectBlock, 129L * ID_STRIDE * 32); assertEquals(g.plan.sequenceBlock, g.plan.objectBlock * 36);
        List<String> tables = new ArrayList<>(SCHEMA.tables().keySet()); Set<Long> sequences = new HashSet<>();
        for (int index = 0; index < tables.size(); index++) {
            for (int birth : new int[] {0, 1, 128}) {
                for (int batch : new int[] {0, 1, 128}) {
                    long event = id(birth, ID_STRIDE - 1);
                    for (int line : new int[] {0, 1, 31}) {
                        long expected = index * g.plan.objectBlock + event * 32 + line + batch * g.plan.sequenceBlock;
                        long actual = g.plan.sequence(tables.get(index), "ignored", event, line, batch); assertEquals(actual, expected); assertTrue(sequences.add(actual));
                    }
                }
            }
        }
        long mismatchedOrdinals = 0;
        for (Channel channel : CHANNELS) {
            Group orders = g.plan.groups.get(channel.name + "_orders");
            for (Cohort c : orders.cohorts.subList(0, Math.min(8, orders.cohorts.size()))) {
                for (long rank = 0; rank < Math.min(16, c.size); rank++) {
                    long key = c.key(rank); int count = lineCount(channel, c.lineOrdinal(key)); Map<String, Object> row = g.rows.sale(channel, key, count, 0);
                    assertEquals(row.get(channel.lp + "_line_number"), (long) count); fails(() -> g.rows.sale(channel, key, count + 1, 0), "Invalid sale line");
                    if (count != lineCount(channel, key % ID_STRIDE)) { mismatchedOrdinals++; }
                }
            }
        }
        assertTrue(mismatchedOrdinals > 0);
        fails(() -> g.plan.sequence("s_item", "item", 0, 0, 0), "SEQUENCE_CAPACITY");
        fails(() -> g.plan.sequence("s_item", "item", 129 * ID_STRIDE, 0, 0), "SEQUENCE_CAPACITY"); fails(() -> g.plan.sequence("s_item", "item", 1, 32, 0), "SEQUENCE_CAPACITY");
    }

    @Test public void inventoryRankTouchesAreAbsoluteAndDailyDomainIsFixed()
    {
        Map<String, Object> cfg = config(24, 42); scope(cfg, "inventory", "item", "warehouse"); sizes(cfg, "0.25"); cdc(cfg).put("round_granularity", "hour"); profile(cfg, "C-append");
        cdc(cfg).put("schedule", map("2", map("groups", map("inventory", map("delta_size", "full"))), "3", map("groups", map("inventory", map("delta_size", "half")))));
        DirectDataGenerator g = generator(cfg, 25); StockDay day = g.plan.stockDays.get(0);
        assertEquals(day.counts[1], 6L); assertEquals(day.counts[2], 24L); assertEquals(day.counts[3], 12L);
        assertEquals(day.itemCount, g.plan.groups.get("item").baseline); assertEquals(day.warehouseCount, g.plan.groups.get("warehouse").baseline); Set<Long> pairs = new HashSet<>();
        for (long rank = 0; rank < 24; rank++) {
            assertTrue(pairs.add(day.pair(rank))); assertEquals(day.rank(day.pair(rank)), rank); assertEquals(day.firstTouch(rank, 3), rank < 6 ? 1 : 2); assertEquals(day.lastTouch(rank, 3), rank < 12 ? 3 : 2);
        }
        Map<String, Map<String, Object>> state = snapshot(g, "s_inventory", 0);
        for (int batch = 1; batch <= 25; batch++) {
            for (DirectDataGenerator.Operation op : operations(g, "s_inventory", batch)) {
                String pk = SCHEMA.table("s_inventory").rowKey(op.after); assertEquals(op.logical, "UPSERT"); assertTrue(Objects.equals(op.before, state.get(pk)), "inventory/before/" + tag(pk));
                if (op.before != null) {
                    assertEquals(op.after.get("source_item_version"), op.before.get("source_item_version"));
                    assertEquals((Long) op.after.get("invn_qty_on_hand") - (Long) op.before.get("invn_qty_on_hand"), (Long) op.after.get("batch_id") - (Long) op.before.get("batch_id"));
                }
                state.put(pk, op.after);
            }
            assertTrue(snapshot(g, "s_inventory", batch).equals(state), "inventory/b" + batch);
        }
        assertTrue(operations(g, "s_inventory", 25).stream().allMatch(op -> op.before == null && op.op.equals("I"))); assertTrue(g.plan.stockDays.get(1).itemCount > day.itemCount);
    }

    @Test public void referenceDomainsIncludeAllBaselineScdAndOnlyEarlierLiveBirths()
    {
        DirectDataGenerator g = generator(config(24, 89), 4);
        for (String name : ENTITIES) {
            Group group = g.plan.groups.get(name); Set<Long> baseline = new HashSet<>();
            for (long rank = 0; rank < group.referenceCount(BASELINE_START); rank++) { baseline.add(group.reference(rank, BASELINE_START)); }
            assertEquals((long) baseline.size(), name.equals("customer_address") ? Math.max(1, group.baseline / 2) : group.baseline);
            for (int b = 1; b <= 4; b++) {
                LocalDateTime time = g.plan.windows[b].start; Set<Long> actual = new HashSet<>(), expected = new HashSet<>();
                for (Cohort c : group.cohorts) {
                    if (c.birth >= b || name.equals("customer_address") && c.birth != 0) { continue; }
                    long end = name.equals("customer_address") ? Math.max(1, c.size / 2) : c.size; for (long rank = c.deleted[b]; rank < end; rank++) { expected.add(c.key(rank)); }
                }
                for (long rank = 0; rank < expected.size(); rank++) { actual.add(group.reference(rank, time)); } assertTrue(actual.equals(expected), name + "/reference/b" + b);
            }
        }
    }

    @Test public void midnightOnlyScdUpdatesDeletesAndSameDayBirthExclusion()
    {
        for (String mode : Arrays.asList("update", "delete")) {
            Map<String, Object> cfg = config(24, 42); scope(cfg, "item"); profile(cfg, mode); sizes(cfg, "0.25"); cdc(cfg).put("round_granularity", "hour");
            assertFalse(operations(generator(cfg, 1), "s_item", 1).isEmpty()); fails(() -> generator(cfg, 2), "SCD_DAILY_BOUNDARY");
            cdc(cfg).put("intensity", "0"); cdc(cfg).put("schedule", map("2", map("intensity", "1"))); fails(() -> generator(cfg, 2), "SCD_DAILY_BOUNDARY");
            cdc(cfg).put("schedule", map("1", map("intensity", "1"), "25", map("intensity", "1"))); DirectDataGenerator legal = generator(cfg, 25);
            assertFalse(operations(legal, "s_item", 25).isEmpty()); assertEquals(legal.plan.windows[25].start.toLocalTime(), LocalTime.MIDNIGHT);
        }
        Map<String, Object> cfg = config(24, 89); scope(cfg, "item"); profile(cfg, "C-append"); sizes(cfg, "1"); cdc(cfg).put("round_granularity", "hour"); cdc(cfg).put("intensity", "0");
        cdc(cfg).put("schedule", map("1", map("intensity", "1"), "25", map("intensity", "1", "profile", "delete"), "49", map("intensity", "1", "profile", "update")));
        DirectDataGenerator g = generator(cfg, 49); List<DirectDataGenerator.Operation> inserted = operations(g, "s_item", 1); assertEquals(inserted.size(), 24);
        for (DirectDataGenerator.Operation op : inserted) {
            long key = scdVirtualKey(decodeBusinessNumber(op.after.get(SCHEMA.table("s_item").businessKey.get(0)).toString())); Cohort c = g.plan.groups.get("item").cohort(key);
            for (int at = 1; at <= 24; at++) { assertEquals(c.revision(key, at), 0L); assertFalse(c.retired(key, at)); }
        }
        List<DirectDataGenerator.Operation> nextDayUpdates = operations(g, "s_item", 49); assertFalse(nextDayUpdates.isEmpty());
        assertTrue(nextDayUpdates.stream().allMatch(op -> (Long) op.after.get("source_version") == 2));
        Map<String, Object> deletedBirth = copy(cfg);
        object(object(cdc(deletedBirth).get("schedule")).get("49")).put("profile", "delete");
        DirectDataGenerator deletion = generator(deletedBirth, 49);
        for (DirectDataGenerator.Operation op : operations(deletion, "s_item", 49)) {
            long key = scdVirtualKey(decodeBusinessNumber(op.after.get(SCHEMA.table("s_item").businessKey.get(0)).toString()));
            assertEquals(key / ID_STRIDE, 1L); assertEquals(op.logical, "D"); assertEquals(op.op, "I");
            assertEquals(op.before.get("source_version"), 1L); assertEquals(op.after.get("source_version"), 2L);
        }
        Map<String, Object> sameDay = copy(cfg);
        object(cdc(sameDay).get("schedule")).put("2", map("intensity", "1", "profile", "update"));
        fails(() -> generator(sameDay, 2), "SCD_DAILY_BOUNDARY");
    }

    @Test public void futureCapacityFailureCannotBlockHistoryOrChangeItsRows()
    {
        Map<String, Object> cfg = config(24, 43); scope(cfg, "item"); sizes(cfg, "1"); profile(cfg, "delete"); cdc(cfg).put("schedule", map("1", map("intensity", "0")));
        DirectDataGenerator legal = generator(cfg, 1); assertEquals(legal.rows.rowSeeks, 0L); fails(() -> generator(cfg, 4), "SCHEDULE_CAPACITY");
        DirectDataGenerator history = new DirectDataGenerator(request(cfg, "history", "s_item", 0, 1, 0));
        assertEquals(history.plan.horizon, 0); assertEquals(history.plan.windows.length, 1);
        assertEquals(wireRows(history), wireRows(new DirectDataGenerator(request(config(24, 43), "history", "s_item", 0, 1, 0))));
        assertEquals(wireRows(history), wireRows(new DirectDataGenerator(request(cfg, "snapshot", "s_item", 0, 1, 0))));
        for (String group : ENTITIES) {
            if (SCHEMA.table("s_" + group).scd) { continue; }
            Map<String, Object> ordinary = config(24, 43); scope(ordinary, group); profile(ordinary, "delete"); fails(() -> generator(ordinary, 1), "physical dimension delete unsupported");
        }
        Map<String, Object> slots = config(12, 43); scope(slots, "catalog_returns"); sizes(slots, "1"); fails(() -> generator(slots, 128), "SCHEDULE_CAPACITY");
        Map<String, Object> stock = config(12, 43); scope(stock, "item", "inventory"); sizes(stock, "1"); profile(stock, "delete"); fails(() -> generator(stock, 1), "SCHEDULE_CAPACITY");
    }

    @Test public void strictRequestsZeroNoopsAndOrdinalBounds()
    {
        Map<String, Object> cfg = config(12, 42); cdc(cfg).put("intensity", "0"); cdc(cfg).put("schedule", map("2", map("intensity", "1"))); DirectDataGenerator g = generator(cfg, 4);
        for (String table : SCHEMA.tables().keySet()) { for (int b : new int[] {1, 3, 4}) { assertTrue(operations(g, table, b).isEmpty(), table + "/noop"); } }
        assertFalse(operations(g, "s_purchase", 2).isEmpty()); Map<String, Object> valid = request(config(12, 1), "metadata", null, 0, 1, 0);
        for (String field : Arrays.asList("state", "eligible", "operation_logs", "baseline_counts", "global_sequence")) {
            Map<String, Object> bad = copy(valid); bad.put(field, map()); fails(() -> new DirectDataGenerator(bad), "未知字段");
        }
        for (String section : Arrays.asList("generate", "cdc")) {
            Map<String, Object> bad = copy(valid); object(object(bad.get("config")).get(section)).put("extra", 1L);
            fails(() -> new DirectDataGenerator(bad), "fields are incomplete or unknown");
        }
        Map<String, Object> obsolete = copy(valid); obsolete.put("horizon", 4L); fails(() -> new DirectDataGenerator(obsolete), "未知字段");
        Map<String, Object> history = request(config(12, 1), "history", "s_purchase", 1, 1, 0);
        fails(() -> new DirectDataGenerator(history), "history requires batch_id=0");
        Map<String, Object> unknownTable = request(config(12, 1), "snapshot", "not_an_ods_table", 0, 1, 0);
        fails(() -> new DirectDataGenerator(unknownTable), "未知 ODS 表");
        for (Object version : Arrays.asList("ods-direct-v1", "ods-direct-v2", "ods-direct-v3", "ods-direct-v123", "123", 123L)) {
            Map<String, Object> bad = copy(valid); bad.put("version", version); fails(() -> new DirectDataGenerator(bad), "Unsupported");
        }
        for (String field : Arrays.asList("shards", "batch_id", "shard")) {
            Map<String, Object> bad = copy(valid); bad.put(field, Long.MAX_VALUE); fails(() -> new DirectDataGenerator(bad), "超出范围");
        }
        for (String field : Arrays.asList("batch_id", "shards")) {
            Map<String, Object> bad = copy(valid); bad.put(field, 129L); fails(() -> new DirectDataGenerator(bad), "超出范围"); bad.put(field, new BigDecimal("1.0")); fails(() -> new DirectDataGenerator(bad), "严格整数");
        }
        for (Object framing : Arrays.asList("unknown", 1L, false, null)) {
            Map<String, Object> bad = request(config(12, 1), "history", "s_purchase", 0, 1, 0);
            bad.put("framing", framing); fails(() -> new DirectDataGenerator(bad), "framing must be none or records");
        }
        Map<String, Object> missingFraming = request(config(12, 1), "history", "s_purchase", 0, 1, 0);
        missingFraming.remove("framing"); fails(() -> new DirectDataGenerator(missingFraming), "Missing generation request field: framing");
        Map<String, Object> metadataFraming = copy(valid); metadataFraming.put("framing", "none");
        fails(() -> new DirectDataGenerator(metadataFraming), "metadata does not accept");
        Map<String, Object> delta = request(config(12, 1), "delta", "s_purchase", 0, 1, 0); fails(() -> new DirectDataGenerator(delta), "batch_id>=1");
        fails(() -> DirectDataGenerator.request("{\"version\":\"ods-direct-v4\",\"version\":\"ods-direct-v4\"}"), "无效 JSON");
        fails(() -> id(129, 1), "ID_CAPACITY"); fails(() -> id(0, 0), "ID_CAPACITY"); fails(() -> id(0, ID_STRIDE), "ID_CAPACITY"); assertEquals(id(128, ID_STRIDE - 1), 129 * ID_STRIDE - 1);
        fails(() -> g.plan.groups.get("item").cohort(ID_STRIDE), "Unknown direct object key"); fails(() -> g.plan.groups.get("item").cohorts.get(0).key(24), "no D/R wrapping");
    }

    private static long decodeBusinessNumber(String key)
    {
        assertEquals(key.length(), 16); long number = 0;
        for (int i = 0; i < 8; i++) { number |= (long) (key.charAt(i) - 'A') << (32 + 4 * i); number |= (long) (key.charAt(8 + i) - 'A') << (4 * i); } return number;
    }
    private static long dwdScdKey(long number, long version)
    {
        int nativeVersions = number % 6 == 1 ? 1 : number % 6 == 2 ? 2 : 3;
        return version <= nativeVersions ? Math.addExact(number, version - 1) : Math.negateExact(Math.addExact(Math.multiplyExact(number, 1000000L), version));
    }

    @Test public void invertiblePermutationScdEncodingAndMetadataPreflightBoundaries()
    {
        for (long seed : new long[] {0, 42, -1, Long.MIN_VALUE}) {
            for (int size : new int[] {1, 2, 3, 12, 24, 37, 128, 1001}) {
                DirectRandom.Permutation permutation = new DirectRandom.Permutation(size, seed); Set<Long> seen = new HashSet<>();
                for (long rank = 0; rank < size; rank++) { assertTrue(seen.add(permutation.forward(rank))); assertEquals(permutation.inverse(permutation.forward(rank)), rank); }
                fails(() -> permutation.forward(size), "no D/R wrapping"); fails(() -> permutation.inverse(-1), "no D/R wrapping");
            }
        }
        assertEquals(SCD_BIRTH_STRIDE, 68719476732L); assertEquals(SCD_BIRTH_STRIDE % 6, 0L); Set<Long> surrogates = new HashSet<>(); long maximum = SCD_BIRTH_STRIDE / 2;
        for (int birth = 0; birth <= 128; birth++) {
            for (long ordinal : new long[] {1, 2, 3, 24, maximum - 2, maximum - 1, maximum}) {
                long virtual = id(birth, ordinal), external = scdBusinessNumber(virtual); assertEquals(scdVirtualKey(external), virtual);
                assertTrue(external > birth * SCD_BIRTH_STRIDE && external < (birth + 1L) * SCD_BIRTH_STRIDE);
                assertTrue(external <= SCD_MAX_BUSINESS_NUMBER); assertTrue(Math.addExact(Math.multiplyExact(external, 1000000L), 999999L) <= Long.MAX_VALUE);
                for (long version : new long[] {1, 2, 3, 4, 128, 999999}) { assertTrue(surrogates.add(dwdScdKey(external, version)), "SCD surrogate collision"); }
            }
        }
        for (long invalid : new long[] {0, -1, Long.MIN_VALUE, ID_STRIDE, id(0, maximum + 1), id(128, ID_STRIDE - 1), Long.MAX_VALUE}) { fails(() -> scdBusinessNumber(invalid), "DWD_KEY_CAPACITY"); }
        for (long invalid : new long[] {0, -1, 3, 5, 6, SCD_BIRTH_STRIDE, SCD_BIRTH_STRIDE + 3, SCD_MAX_BUSINESS_NUMBER, Long.MAX_VALUE}) { fails(() -> scdVirtualKey(invalid), "DWD_KEY_CAPACITY"); }
        Map<String, Object> cfg = config(24, 43); cdc(cfg).put("intensity", "0"); DirectDataGenerator g = generator(cfg, 4);
        for (String group : ENTITIES) {
            if (!SCHEMA.table("s_" + group).scd) { continue; }
            Group largest = g.plan.new Group(group, maximum); assertEquals(largest.cohorts.size(), 1); fails(() -> g.plan.new Group(group, maximum + 1), "DWD_KEY_CAPACITY");
        }
        assertEquals(g.rows.rowSeeks, 0L); assertEquals(g.rows.entitySeeks, 0L); assertEquals(g.rows.staticSeeks, 0L);
    }

    @Test public void baselineFixedHourBucketsStaticDatesAndMetadataGenerateNoRows()
    {
        for (String unit : Arrays.asList("day", "hour")) {
            Map<String, Object> cfg = config(24, 43); cdc(cfg).put("intensity", "0"); cdc(cfg).put("round_granularity", unit); DirectDataGenerator g = generator(cfg, 128); Map<String, Object> metadata = g.metadata();
            assertEquals(metadata.get("model"), "generator-v6"); assertEquals(object(metadata.get("history_time_domain")).get("buckets"), 2160L);
            assertEquals(object(metadata.get("history_time_domain")).get("unit"), "hour"); assertEquals(g.rows.rowSeeks, 0L); assertEquals(g.rows.entitySeeks, 0L); assertEquals(g.rows.staticSeeks, 0L); assertEquals(g.rows.cachedRows(), 0);
            assertEquals(((List<?>) metadata.get("tables")).size(), 36); assertEquals(object(metadata.get("history_business_counts")).size(), 17); assertEquals(g.count("time_dim", 0), 86400L); assertEquals(g.count("date_dim", 0), 219L);
            for (Channel channel : CHANNELS) {
                Set<Integer> months = new HashSet<>();
                for (Cohort cohort : g.plan.groups.get(channel.name + "_orders").cohorts) {
                    assertEquals(cohort.birth, 0); assertTrue(cohort.baselineBucket >= 0 && cohort.baselineBucket < 2160);
                    for (long rank = 0; rank < cohort.size; rank++) {
                        Map<String, Object> row = g.rows.head(channel, cohort.key(rank), 0); LocalDateTime time = LocalDate.parse(row.get(channel.date).toString()).atStartOfDay().plusSeconds((Long) row.get(channel.time));
                        assertFalse(time.isBefore(BASELINE_START.plusHours(cohort.baselineBucket))); assertTrue(time.isBefore(BASELINE_START.plusHours(cohort.baselineBucket + 1L))); months.add(time.getMonthValue());
                    }
                }
                assertEquals(months.size(), 3);
            }
            Set<String> dates = new HashSet<>(); for (Map<String, Object> row : snapshot(g, "date_dim", 0).values()) { dates.add(row.get("d_date").toString()); }
            assertTrue(dates.contains("2003-01-01")); assertTrue(dates.contains(BASE_END.plusDays(128).toLocalDate().toString()));
            for (Map<String, Object> row : snapshot(g, "s_promotion", 0).values()) { assertEquals(row.get("prom_end_date"), BASE_END.plusDays(128).toLocalDate().toString()); }
        }
        Map<String, Object> cfg = config(0, 43); cdc(cfg).put("intensity", "0"); object(cfg.get("generate")).put("scale", 100L); DirectDataGenerator full = generator(cfg, 128); full.metadata();
        assertEquals(full.count("time_dim", 0), 86400L); assertEquals(full.rows.rowSeeks, 0L); assertEquals(full.rows.entitySeeks, 0L); assertEquals(full.rows.staticSeeks, 0L);
        assertEquals(full.count("date_dim", 0), 219L);
        assertTrue(full.plan.numericCells < 10000000); assertTrue(full.plan.groups.get("store_orders").baseline > 1000000);
        assertEquals(full.rows.staticRow("date_dim", 1).get("d_date"), "2003-01-01");
        assertEquals(full.rows.staticRow("date_dim", 219).get("d_date"), BASE_END.plusDays(128).toLocalDate().toString());
    }

    @Test public void sf1000WebSitesMatchExactWireMultisetsAcrossShardCounts()
    {
        Map<String, Object> cfg = config(0, 42);
        object(cfg.get("generate")).put("scale", 1000L);
        List<String> expected = wireRows(new DirectDataGenerator(request(cfg, "history", "s_web_site", 0, 1, 0)));
        assertFalse(expected.isEmpty());
        for (int shards : new int[] {2, 8, 16, 32}) {
            List<String> merged = new ArrayList<>();
            for (int shard = 0; shard < shards; shard++) {
                merged.addAll(wireRows(new DirectDataGenerator(request(cfg, "history", "s_web_site", 0, shards, shard))));
            }
            Collections.sort(merged);
            assertEquals(merged, expected, "SF1000 s_web_site, shards=" + shards);
        }
    }

    @Test public void all36TableShardsThreeAndFourMatchWireByteMultisets()
    {
        Map<String, Object> cfg = config(24, 89); List<String> tables = new ArrayList<>(SCHEMA.tables().keySet()); Collections.reverse(tables);
        for (String table : tables) {
            for (String action : Arrays.asList("history", "snapshot", "delta")) {
                int batch = action.equals("history") ? 0 : 3; List<String> expected = wireRows(new DirectDataGenerator(request(cfg, action, table, batch, 1, 0)));
                for (int shards : new int[] {3, 4}) {
                    List<String> merged = new ArrayList<>(); for (int shard = shards - 1; shard >= 0; shard--) { merged.addAll(wireRows(new DirectDataGenerator(request(cfg, action, table, batch, shards, shard)))); }
                    Collections.sort(merged); assertTrue(merged.equals(expected), table + "/" + action + "/shards" + shards);
                }
            }
        }
    }

    @Test public void partyBindingsMatchActualCustomerContextWithoutUnusedAttributeMaterialization()
    {
        for (long seed : new long[] {42, 43, 89}) {
            DirectDataGenerator g = generator(config(24, seed), 4);
            for (Channel channel : CHANNELS) {
                for (int birth : new int[] {0, 2}) {
                    Cohort cohort = g.plan.groups.get(channel.name + "_orders").cohorts.stream().filter(c -> c.birth == birth).findFirst().get(); long key = cohort.key(cohort.size - 1);
                    long rows = g.rows.rowSeeks, entities = g.rows.entitySeeks, statics = g.rows.staticSeeks; Map<String, Object> head = g.rows.head(channel, key, 3);
                    assertEquals(g.rows.rowSeeks - rows, 1L); assertEquals(g.rows.entitySeeks, entities); assertEquals(g.rows.staticSeeks, statics);
                    LocalDateTime time = LocalDate.parse(head.get(channel.date).toString()).atStartOfDay().plusSeconds((Long) head.get(channel.time));
                    for (String prefix : channel.name.equals("store") ? Arrays.asList("") : Arrays.asList("bill_", "ship_")) {
                        String field = channel.name.equals("store") ? "purc_customer_id" : channel.hp + "_" + prefix + "customer_id";
                        long customer = decodeBusinessNumber(head.get(field).toString()); Map<String, Object> context = g.rows.entity("customer", customer, g.plan.eventBatch(time));
                        for (String part : Arrays.asList("demographics", "household", "address")) { assertEquals(head.get(prefix + part + "_id"), context.get("current_" + part + "_id"), channel.name + "/party/" + part); }
                        Object original = head.get(prefix + "demographics_id"); head.put(prefix + "demographics_id", -1L); assertEquals(g.rows.head(channel, key, 3).get(prefix + "demographics_id"), original);
                    }
                }
            }
        }
    }

    @Test public void cacheBoundEvictionCallerMutationAndAllOutputAfterClear() throws Exception
    {
        Map<String, Object> cfg = config(24, 43); DirectDataGenerator g = generator(cfg, 4); long key = g.plan.groups.get("warehouse").cohorts.get(0).key(0);
        Map<String, Object> expected = new LinkedHashMap<>(g.rows.entity("warehouse", key, 0)); long misses = g.rows.entitySeeks;
        g.rows.entity("warehouse", key, 0).put("wrhs_warehouse_sq_ft", -1L); assertTrue(g.rows.entity("warehouse", key, 0).equals(expected)); assertEquals(g.rows.entitySeeks, misses);
        for (long ordinal = 1; ordinal <= g.plan.staticCounts.get("date_dim"); ordinal++) { g.rows.staticRow("date_dim", ordinal); assertTrue(g.rows.cachedRows() <= 64); }
        assertTrue(g.rows.entity("warehouse", key, 0).equals(expected)); assertTrue(g.rows.entitySeeks > misses);
        Map<String, Object> date = new LinkedHashMap<>(g.rows.staticRow("date_dim", 1));
        g.rows.staticRow("date_dim", 1).put("d_date", "mutated"); assertTrue(g.rows.staticRow("date_dim", 1).equals(date));
        Map<String, Object> dictionary = new LinkedHashMap<>(g.rows.sharedGraph("s_category", 1)); g.rows.sharedGraph("s_category", 1).put("category_name", "mutated");
        assertTrue(g.rows.sharedGraph("s_category", 1).equals(dictionary)); assertTrue(g.rows.derivedCacheHits > 0);
        java.lang.reflect.Field derived = DirectRowGenerator.class.getDeclaredField("derived"); derived.setAccessible(true);
        for (String table : SCHEMA.tables().keySet()) {
            for (String action : Arrays.asList("history", "snapshot", "delta")) {
                DirectDataGenerator data = new DirectDataGenerator(request(cfg, action, table, action.equals("history") ? 0 : 3, 1, 0));
                String first = emittedDigest(data); ((Map<?, ?>) derived.get(data.rows)).clear(); assertEquals(data.rows.cachedRows(), 0);
                assertEquals(emittedDigest(data), first, table + "/cache-clear/" + action); assertTrue(data.rows.cachedRows() <= 64);
            }
        }
    }

    @Test public void sharedZipMappingPreservesFullDomainHashAndIndependentAddressOffsets() throws Exception
    {
        Map<String, Object> cfg = config(0, 43); cdc(cfg).put("intensity", "0"); DirectDataGenerator g = generator(cfg, 0);
        assertEquals(g.count("s_zip_to_gmt", 0), 99400L);
        java.io.ByteArrayOutputStream bytes = new java.io.ByteArrayOutputStream(); Set<Object> keys = new HashSet<>();
        for (int ordinal = 1; ordinal <= 99400; ordinal++) {
            Map<String, Object> row = g.rows.staticRow("s_zip_to_gmt", ordinal); String zip = String.format(java.util.Locale.ROOT, "%05d", ordinal + 599);
            assertEquals(row.get("zipg_zip"), zip); assertTrue(keys.add(row.get("zipg_zip")));
            assertEquals(row.get("source_null_mask"), com.aliyun.odps.ivmark.row.SourceRow.nullMask("S_ZIPG", 0));
            bytes.write((zip + "|" + row.get("zipg_gmt_offset") + "\n").getBytes(StandardCharsets.UTF_8));
        }
        assertEquals(Schema.sha256(bytes.toByteArray()), "28d3e554b72772d48851857b1d2e5b31e52e723721790934776d02a80da700f2");
        assertTrue(Schema.foreignKeys(SCHEMA).stream().noneMatch(fk -> fk.target.equals("s_zip_to_gmt")));
        int[][] boundaries = {{600,-5},{33999,-5},{34090,-6},{34095,-6},{34999,-6},{35000,-6},{39532,-6},{42799,-6},{42800,-5},{42999,-5},{58499,-6},{58500,-7},{58999,-7},{59999,-7},{60000,-6},{61749,-6},{62999,-6},{96700,-10},{96899,-10},{96900,-8},{99999,-9}};
        for (int[] pair : boundaries) { assertEquals(g.rows.staticRow("s_zip_to_gmt", pair[0] - 599).get("zipg_gmt_offset"), (long) pair[1]); }
        for (int bad : new int[] {-1, 0, 599, 100000}) { fails(() -> com.aliyun.odps.ivmark.row.generator.StaticRowGenerator.zipOffset(bad), "ZIP"); }
        for (int scale : new int[] {1, 10, 100}) {
            com.aliyun.odps.ivmark.engine.Session session = com.aliyun.odps.ivmark.engine.Session.getDefaultSession().withScale(scale).withModel(com.aliyun.odps.ivmark.metadata.Table.Model.ODS);
            Set<Long> offsets = new HashSet<>();
            java.util.Iterator<com.aliyun.odps.ivmark.engine.Results.TypedStep> rows = com.aliyun.odps.ivmark.engine.Results.constructResults(com.aliyun.odps.ivmark.metadata.Table.S_CUSTOMER_ADDRESS, 1, 60, session).typedIterator(42);
            while (rows.hasNext()) {
                List<com.aliyun.odps.ivmark.row.TableRow> step = rows.next().result.getRowAndChildRows(); assertEquals(step.size(), 1);
                Map<String, Object> row = ((com.aliyun.odps.ivmark.row.SourceRow) step.get(0)).rawValues();
                if ("61749".equals(row.get("cadr_zip"))) { offsets.add(new BigDecimal(row.get("gmt_offset").toString()).longValueExact()); }
            }
            assertEquals(offsets, new HashSet<>(Arrays.asList(-6L, -7L)));
        }
    }

    @Test public void dictionaryHierarchyMechanismStrictnessAndFrozenBudgets()
    {
        Map<String, Object> req = request(config(24, 43), "metadata", null, 2, 1, 0);
        object(req.get("mechanisms")).put("category_count", 2L); object(req.get("mechanisms")).put("class_count", 4L); object(req.get("mechanisms")).put("brand_count", 6L); DirectDataGenerator g = new DirectDataGenerator(req);
        Map<String, Map<String, Object>> categories = snapshot(g, "s_category", 0), classes = snapshot(g, "s_class", 0), brands = snapshot(g, "s_brand", 0); Set<Object> used = new HashSet<>();
        for (Map<String, Object> product : snapshot(g, "s_product", 0).values()) {
            Map<String, Object> cls = classes.get(JsonCodec.write(Arrays.asList(product.get("class_ref")))), brand = brands.get(JsonCodec.write(Arrays.asList(product.get("brand_ref"))));
            assertEquals(brand.get("class_ref"), product.get("class_ref")); assertEquals(cls.get("category_ref"), product.get("category_ref")); used.add(product.get("brand_ref"));
        }
        assertEquals(used.size(), 6);
        for (Map<String, Object> cls : classes.values()) { assertEquals(categories.get(JsonCodec.write(Arrays.asList(cls.get("category_ref")))).get("category_id"), 1 + ((Long) cls.get("class_id") - 1) % 2); }
        for (Map<String, Object> brand : brands.values()) { assertEquals(classes.get(JsonCodec.write(Arrays.asList(brand.get("class_ref")))).get("class_id"), 1 + ((Long) brand.get("brand_id") - 1) % 4); }
        Map<String, Object> changedReq = copy(req); object(changedReq.get("mechanisms")).put("brand_count", 7L); DirectDataGenerator changed = new DirectDataGenerator(changedReq);
        assertTrue(changed.plan.counts.equals(g.plan.counts)); assertTrue(changed.metadata().get("logical_counts").equals(g.metadata().get("logical_counts"))); assertFalse(snapshot(changed, "s_product", 0).equals(snapshot(g, "s_product", 0)));
        Map<String, Object> valid = request(config(12, 43), "metadata", null, 0, 1, 0);
        for (Object value : Arrays.asList(0L, -1L, ID_STRIDE, Long.MAX_VALUE, "10", new BigDecimal("10.0"), true)) {
            Map<String, Object> bad = copy(valid); object(bad.get("mechanisms")).put("manufacturer_count", value); fails(() -> new DirectDataGenerator(bad), "mechanisms.manufacturer_count");
        }
        Map<String, Object> extra = copy(valid); object(extra.get("mechanisms")).put("extra", 1L); fails(() -> new DirectDataGenerator(extra), "exactly seven");
        Map<String, Object> hierarchy = copy(valid); object(hierarchy.get("mechanisms")).put("class_count", 9L); fails(() -> new DirectDataGenerator(hierarchy), "class_count must be >=");
    }

    @Test public void bothFramingsPreserveOriginalRowsAndBoundFullRequestReceipts()
    {
        Map<String, Object> cfg = config(12, 43);
        for (String action : Arrays.asList("history", "snapshot", "delta")) {
            for (String table : SCHEMA.tables().keySet()) {
                int batch = action.equals("history") ? 0 : 2;
                Map<String, Object> packet = request(cfg, action, table, batch, 1, 0);
                String plainBytes = null;
                for (String framing : Arrays.asList("none", "records")) {
                    packet.put("framing", framing); DirectDataGenerator g = new DirectDataGenerator(packet);
                    StringWriter out = new StringWriter(), err = new StringWriter();
                    g.write(new PrintWriter(out), new PrintWriter(err));
                    List<Map<String, Object>> expected = new ArrayList<>(); List<String> kinds = new ArrayList<>();
                    if (action.equals("delta")) {
                        g.operations(table, batch, op -> { kinds.add(op.op); expected.add(op.after == null ? op.before : op.after); });
                    }
                    else { g.snapshot(table, batch, row -> { kinds.add("R"); expected.add(row); }); }
                    Map<String, Object> receipt = object(JsonCodec.read(err.toString()));
                    assertEquals(receipt.get("receipt_version"), "generator-completion-v1"); assertEquals(receipt.get("complete"), true);
                    assertEquals(receipt.get("model"), "generator-v6"); assertEquals(receipt.get("data_format"), "generator-dat-v1");
                    assertEquals(receipt.get("action"), action); assertEquals(receipt.get("table"), table); assertEquals(receipt.get("batch_id"), (long) batch);
                    assertEquals(receipt.get("shards"), 1L); assertEquals(receipt.get("shard"), 0L); assertEquals(receipt.get("framing"), framing);
                    assertEquals(receipt.get("physical_count"), (long) expected.size());
                    assertEquals(receipt.get("request_sha256"), Schema.sha256(JsonCodec.canonical(packet).getBytes(StandardCharsets.UTF_8)));
                    assertEquals(err.toString().split("\n").length, 1);
                    String[] lines = out.toString().isEmpty() ? new String[0] : out.toString().split("\n");
                    assertEquals(lines.length, expected.size() + (framing.equals("records") ? 1 : 0));
                    StringBuilder unframed = new StringBuilder();
                    for (int r = 0; r < expected.size(); r++) {
                        String[] cells = com.aliyun.odps.ivmark.util.DatCodecTest.cells(lines[r]);
                        int offset = framing.equals("records") ? 3 : action.equals("delta") ? 1 : 0;
                        assertEquals(cells.length, SCHEMA.table(table).columns.size() + offset);
                        if (offset > 0) { assertEquals(cells[0], kinds.get(r)); }
                        if (framing.equals("records")) { assertEquals(cells[1], "0"); assertEquals(cells[2], "\\N"); }
                        if (action.equals("delta")) { unframed.append(kinds.get(r)).append('|'); }
                        for (int c = 0; c < SCHEMA.table(table).columns.size(); c++) {
                            Schema.Column field = SCHEMA.table(table).columns.get(c);
                            String decoded = com.aliyun.odps.ivmark.util.DatCodecTest.decodeCell(cells[offset + c]);
                            Object normalized = field.normalize(expected.get(r).get(field.name));
                            assertEquals(decoded, normalized == null ? null : normalized.toString(), table + "/" + field.name);
                            unframed.append(cells[offset + c]).append('|');
                        }
                        unframed.append('\n');
                    }
                    if (framing.equals("none")) { plainBytes = out.toString(); }
                    else {
                        assertEquals(unframed.toString(), plainBytes, table + "/" + action + "/business bytes");
                        String[] completion = com.aliyun.odps.ivmark.util.DatCodecTest.cells(lines[expected.size()]);
                        assertEquals(completion.length, SCHEMA.table(table).columns.size() + 3);
                        assertEquals(completion[0], "C"); assertEquals(completion[1], "0"); assertEquals(completion[2], Integer.toString(expected.size()));
                        for (int c = 3; c < completion.length; c++) { assertEquals(completion[c], "\\N"); }
                    }
                }
            }
        }
    }

    @Test public void encodedRecordLimitUsesUtf8BytesIncludingDelimiterAndLf() throws Exception
    {
        java.lang.reflect.Method write = DirectDataGenerator.class.getDeclaredMethod("writeRecord", PrintWriter.class, StringBuilder.class);
        write.setAccessible(true);
        for (String unit : Arrays.asList("a", "中", "\uD83D\uDE00", "\\p")) {
            int bytes = unit.getBytes(StandardCharsets.UTF_8).length;
            int repeats = (1048576 - 2) / bytes, padding = 1048576 - 2 - repeats * bytes;
            StringBuilder line = new StringBuilder(); for (int i = 0; i < repeats; i++) { line.append(unit); }
            for (int i = 0; i < padding; i++) { line.append('a'); } line.append("|\n");
            StringWriter out = new StringWriter(); write.invoke(null, new PrintWriter(out), line);
            assertEquals(out.toString().getBytes(StandardCharsets.UTF_8).length, 1048576);
            line.insert(0, 'a'); StringWriter rejected = new StringWriter();
            try { write.invoke(null, new PrintWriter(rejected), line); fail("Accepted oversized UTF-8 record"); }
            catch (java.lang.reflect.InvocationTargetException expected) { assertTrue(expected.getCause() instanceof IllegalArgumentException); }
            assertEquals(rejected.toString(), "", "oversized records must be rejected before output");
        }
    }

    @Test public void completionFrameAndDiagnosticFailuresCannotReturnSuccess()
    {
        for (String action : Arrays.asList("history", "snapshot", "delta")) {
            Map<String, Object> packet = request(config(12, 43), action, "reason", action.equals("history") ? 0 : 1, 1, 0);
            packet.put("framing", "records"); DirectDataGenerator g = new DirectDataGenerator(packet);
            StringWriter data = new StringWriter(), err = new StringWriter();
            PrintWriter completionFails = new PrintWriter(data) {
                @Override public void write(String text) { if (text.startsWith("C|")) { setError(); } else { super.write(text); } }
            };
            fails(() -> g.write(completionFails, new PrintWriter(err)), "OUTPUT_FAILURE");
            assertEquals(object(JsonCodec.read(err.toString())).get("complete"), true);
            assertFalse(data.toString().startsWith("C|") || data.toString().contains("\nC|"));
            data.getBuffer().setLength(0); err.getBuffer().setLength(0);
            PrintWriter diagnosticsFail = new PrintWriter(err) { @Override public void write(String text) { setError(); } };
            fails(() -> g.write(new PrintWriter(data), diagnosticsFail), "OUTPUT_FAILURE");
            assertFalse(data.toString().startsWith("C|") || data.toString().contains("\nC|")); assertEquals(err.toString(), "");
            data.getBuffer().setLength(0);
            PrintWriter diagnosticsAlreadyFailed = new PrintWriter(err) { @Override public boolean checkError() { return true; } };
            fails(() -> g.write(new PrintWriter(data), diagnosticsAlreadyFailed), "OUTPUT_FAILURE");
            assertFalse(data.toString().contains("C|"), "diagnostics preflight must precede C");
        }
    }

    @Test public void receiptAndInterruptedOutputFailClosed()
    {
        Map<String, Object> cfg = config(12, 42); DirectDataGenerator delta = new DirectDataGenerator(request(cfg, "delta", "s_inventory", 2, 1, 0));
        StringWriter out = new StringWriter(), err = new StringWriter(); delta.write(new PrintWriter(out), new PrintWriter(err));
        assertFalse(out.toString().startsWith("{")); assertFalse(out.toString().contains("\nC|")); assertTrue(err.toString().contains("\"complete\":true"));
        DirectDataGenerator baseline = new DirectDataGenerator(request(cfg, "history", "s_purchase", 0, 1, 0)); StringWriter base = new StringWriter();
        StringWriter baseReceipt = new StringWriter(); baseline.write(new PrintWriter(base), new PrintWriter(baseReceipt));
        assertFalse(base.toString().startsWith("D|")); assertFalse(base.toString().contains("\nC|"));
        assertEquals(base.toString().split("\n").length, 12); assertEquals(object(JsonCodec.read(baseReceipt.toString())).get("physical_count"), 12L);
        Writer failed = new Writer() {
            public void write(char[] chars, int offset, int length) throws java.io.IOException { throw new java.io.IOException("closed"); }
            public void flush() {}
            public void close() {}
        };
        StringWriter receipt = new StringWriter(); fails(() -> delta.write(new PrintWriter(failed), new PrintWriter(receipt)), "OUTPUT_FAILURE"); assertEquals(receipt.toString(), "");
        fails(() -> delta.write(new PrintWriter(new StringWriter()), new PrintWriter(failed)), "OUTPUT_FAILURE"); Thread.currentThread().interrupt();
        try {
            StringWriter partial = new StringWriter(); fails(() -> delta.write(new PrintWriter(partial), new PrintWriter(receipt)), "INTERRUPTED"); assertEquals(partial.toString(), ""); assertEquals(receipt.toString(), "");
        }
        finally { Thread.interrupted(); }
    }

    @Test public void thirtyDailyBatchesMatchCdcCadenceAndShipmentBalances()
    {
        int horizon = 30;
        Map<String, Object> cfg = config(100, 42), settings = cdc(cfg);
        scope(cfg, "store_orders", "catalog_orders", "web_orders", "item", "customer", "inventory",
                "store", "web_page", "web_site", "promotion", "catalog_page");
        settings.put("profile", "C-etl");
        settings.put("profiles", map("C-etl", Arrays.asList(70L, 20L, 10L)));
        settings.put("delta_size", "S5");
        settings.put("delta_sizes", map("S5", "0.1"));
        settings.put("lookback_days", 7L);
        settings.put("inventory_policy", "shipment-v1");
        Map<String, Object> dimensions = map(
                "item", map("fixed_counts", Arrays.asList(1L, 2L, 1L)),
                "customer", map("fixed_counts", Arrays.asList(1L, 3L, 0L)),
                "store", map("fixed_counts", Arrays.asList(0L, 1L, 0L), "cadence", Arrays.asList(5L, 5L)),
                "web_page", map("fixed_counts", Arrays.asList(0L, 1L, 0L), "cadence", Arrays.asList(3L, 5L)),
                "web_site", map("fixed_counts", Arrays.asList(0L, 1L, 0L), "cadence", Arrays.asList(7L, 10L)),
                "promotion", map("fixed_counts", Arrays.asList(2L, 8L, 0L), "cadence", Arrays.asList(4L, 7L)),
                "catalog_page", map("fixed_counts", Arrays.asList(2L, 8L, 0L), "cadence", Arrays.asList(30L, 30L)));
        settings.put("group_options", dimensions);
        DirectDataGenerator g = generator(cfg, horizon);
        String stock = "s_inventory";
        Set<String> changing = new HashSet<>(Arrays.asList(stock, "s_product"));
        for (String dimension : dimensions.keySet()) { changing.add("s_" + dimension); }
        for (Channel c : CHANNELS) { Collections.addAll(changing, c.head, c.line, c.returns); }
        assertEquals(SCHEMA.tables().size(), 36);
        Map<String, Map<String, Map<String, Object>>> state = new HashMap<>();
        for (String table : changing) { state.put(table, snapshot(g, table, 0)); }
        Map<List<Object>, Long> balances = new HashMap<>();
        state.get(stock).values().stream().sorted(java.util.Comparator.comparing(row -> row.get("invn_date").toString()))
                .forEach(row -> balances.put(shipmentPair(row, "invn"), ((Number) row.get("invn_qty_on_hand")).longValue()));
        Set<List<Object>> shipped = new HashSet<>();
        Map<String, Integer> revisions = new HashMap<>();
        boolean replenished = false, recurrent = false;
        for (int batch = 1; batch <= horizon; batch++) {
            String context = "/B" + batch, day = BASE_END.toLocalDate().plusDays(batch - 1L).toString();
            Map<String, List<DirectDataGenerator.Operation>> delta = new HashMap<>();
            for (String table : SCHEMA.tables().keySet()) {
                List<DirectDataGenerator.Operation> ops = operations(g, table, batch);
                if (changing.contains(table)) { delta.put(table, ops); }
                else { assertTrue(ops.isEmpty(), table + context + "/out-of-scope"); }
            }
            assertDailyCounts(delta, "s_item", context, 1, 2, 1);
            assertDailyCounts(delta, "s_customer", context, 1, 3, 0);
            assertDailyCounts(delta, "s_store", context, 0, batch % 5 == 0 ? 1 : 0, 0);
            assertDailyCounts(delta, "s_web_page", context, 0, batch % 5 == 3 ? 1 : 0, 0);
            assertDailyCounts(delta, "s_web_site", context, 0, batch % 10 == 7 ? 1 : 0, 0);
            assertDailyCounts(delta, "s_promotion", context, batch % 7 == 4 ? 2 : 0, batch % 7 == 4 ? 8 : 0, 0);
            assertDailyCounts(delta, "s_catalog_page", context, batch == 30 ? 2 : 0, batch == 30 ? 8 : 0, 0);
            assertDailyCounts(delta, "s_product", context, 4, 0, 0);

            Map<List<Object>, Long> expectedStock = new HashMap<>();
            for (Channel c : CHANNELS) {
                assertDailyCounts(delta, c.head, context, 7, 2, 1);
                Map<String, String> parentChanges = new HashMap<>();
                // Existing returns follow order deletes and only the price-changing revisions (1, 4, 7, ...).
                Set<String> repriced = new HashSet<>();
                for (DirectDataGenerator.Operation op : delta.get(c.head)) {
                    String order = (op.after == null ? op.before : op.after).get(c.hid).toString();
                    assertNull(parentChanges.put(order, op.logical), c.head + context + "/duplicate-order");
                    if (op.logical.equals("U") && revisions.merge(c.head + "/" + order, 1, Integer::sum) % 3 == 1) { repriced.add(order); }
                }
                int minLines = c.name.equals("catalog") ? 4 : 8;
                assertDailyChildren(delta.get(c.line), state.get(c.line), c.lid, parentChanges, null, minLines, c.line + context);
                assertDailyChildren(delta.get(c.returns), state.get(c.returns), c.rid, parentChanges, repriced, 0, c.returns + context);
                if (c.name.equals("store")) { continue; }
                for (DirectDataGenerator.Operation op : delta.get(c.line)) {
                    if (!op.logical.equals("I")) { continue; }
                    assertEquals(op.after.get(c.lp + "_ship_date"), day, c.line + context);
                    expectedStock.merge(shipmentPair(op.after, c.lp), ((Number) op.after.get(c.lp + "_quantity")).longValue(), Long::sum);
                }
            }
            for (Map.Entry<List<Object>, Long> shipment : expectedStock.entrySet()) {
                List<Object> pair = shipment.getKey();
                if (!shipped.add(pair)) { recurrent = true; }
                long closing = balances.getOrDefault(pair, 0L) - shipment.getValue();
                while (closing < 20) { closing += 20; replenished = true; }
                balances.put(pair, closing);
                shipment.setValue(closing);
            }
            Map<List<Object>, Long> actualStock = new HashMap<>();
            for (DirectDataGenerator.Operation op : delta.get(stock)) {
                assertEquals(op.op, "I", stock + context);
                assertEquals(op.logical, "UPSERT", stock + context);
                assertNull(op.before, stock + context);
                assertEquals(op.after.get("invn_date"), day, stock + context);
                assertNull(actualStock.put(shipmentPair(op.after, "invn"), ((Number) op.after.get("invn_qty_on_hand")).longValue()), stock + context);
            }
            assertEquals(actualStock, expectedStock, stock + context + "/closing-balances");
            for (String table : changing) {
                Schema.Spec spec = SCHEMA.table(table);
                Map<String, Map<String, Object>> rows = state.get(table);
                for (DirectDataGenerator.Operation op : delta.get(table)) {
                    if (op.before != null) { assertEquals(rows.get(spec.rowKey(op.before)), op.before, table + context + "/before"); }
                    if (op.op.equals("D")) { assertNotNull(rows.remove(spec.rowKey(op.before)), table + context); }
                    else { assertEquals(rows.put(spec.rowKey(op.after), op.after), op.op.equals("I") ? null : op.before, table + context); }
                }
            }
        }
        assertTrue(replenished, "Fixture must exercise carton replenishment");
        assertTrue(recurrent, "Fixture must exercise carrying a balance between shipment days");
        for (String table : changing) { assertEquals(snapshot(g, table, horizon), state.get(table), table + "/B30 replay"); }
    }

    private static List<Object> shipmentPair(Map<String, Object> row, String prefix)
    {
        return Arrays.asList(row.get(prefix + "_item_id"), row.get(prefix + "_warehouse_id"));
    }

    private static void assertDailyCounts(Map<String, List<DirectDataGenerator.Operation>> delta, String table,
            String context, int inserts, int updates, int deletes)
    {
        Map<String, Integer> counts = new HashMap<>();
        for (DirectDataGenerator.Operation op : delta.get(table)) {
            assertEquals(op.op, SCHEMA.table(table).scd ? "I" : op.logical, table + context + "/physical");
            counts.merge(op.logical, 1, Integer::sum);
        }
        assertEquals(delta.get(table).size(), inserts + updates + deletes, table + context + "/total");
        assertEquals(counts.getOrDefault("I", 0).intValue(), inserts, table + context + "/I");
        assertEquals(counts.getOrDefault("U", 0).intValue(), updates, table + context + "/U");
        assertEquals(counts.getOrDefault("D", 0).intValue(), deletes, table + context + "/D");
    }

    private static void assertDailyChildren(List<DirectDataGenerator.Operation> ops, Map<String, Map<String, Object>> prior,
            String orderField, Map<String, String> parentChanges, Set<String> repriced, int minLines, String context)
    {
        Map<String, Integer> expected = new HashMap<>(), changed = new HashMap<>(), inserted = new HashMap<>();
        for (Map<String, Object> row : prior.values()) {
            String order = row.get(orderField).toString(), parent = parentChanges.get(order);
            if ("D".equals(parent) || "U".equals(parent) && (repriced == null || repriced.contains(order))) {
                expected.merge(order, 1, Integer::sum);
            }
        }
        for (DirectDataGenerator.Operation op : ops) {
            String order = (op.after == null ? op.before : op.after).get(orderField).toString();
            assertEquals(op.op, op.logical, context + "/physical");
            assertEquals(op.logical, parentChanges.get(order), context + "/parent");
            (op.logical.equals("I") ? inserted : changed).merge(order, 1, Integer::sum);
        }
        List<Integer> expectedInserts = new ArrayList<>(), actualInserts = new ArrayList<>(inserted.values());
        if (minLines > 0) { for (int i = 0; i < 7; i++) { expectedInserts.add(minLines + i); } }
        Collections.sort(actualInserts);
        assertEquals(actualInserts, expectedInserts, context + "/inserted-children-per-order");
        assertEquals(changed, expected, context + "/changed-children-per-order");
    }
}
