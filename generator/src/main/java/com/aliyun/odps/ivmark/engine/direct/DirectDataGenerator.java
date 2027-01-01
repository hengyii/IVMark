// Copyright (c) 2026, Alibaba Cloud and its affiliates.
// SPDX-License-Identifier: Apache-2.0

package com.aliyun.odps.ivmark.engine.direct;

import com.aliyun.odps.ivmark.delta.DeltaConfig;
import com.aliyun.odps.ivmark.metadata.Schema;
import com.aliyun.odps.ivmark.util.JsonCodec;

import java.io.PrintWriter;
import com.aliyun.odps.ivmark.engine.direct.DirectGenerationPlan.Cohort;
import com.aliyun.odps.ivmark.engine.direct.DirectGenerationPlan.StockDay;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.LongConsumer;
import static com.aliyun.odps.ivmark.delta.DeltaConfig.*;
import static com.aliyun.odps.ivmark.engine.direct.DirectGenerationPlan.*;

public final class DirectDataGenerator
{
    public static final String VERSION = "generator-v6";
    public static final String REQUEST_VERSION = "generator-request-v2";
    public static final String DATA_FORMAT = "generator-dat-v1";
    public static final String FRAMED_PROTOCOL = "generator-framed-v1";
    public static final String RECEIPT_VERSION = "generator-completion-v1";
    private static final int RECORD_LIMIT = 1048576;
    private final String requestSha256;
    final DirectGenerationPlan plan;
    final DirectRowGenerator rows;
    final String action, table, framing;
    final int batch, shards, shard;

    public static void validateCdcFields(Map<String, Object> cdc)
    {
        java.util.Set<String> fields = new java.util.HashSet<>(Arrays.asList("profile", "delta_size", "profiles", "delta_sizes", "groups", "group_options", "schedule", "round_granularity", "lookback_days", "intensity"));
        if (cdc.containsKey("inventory_policy")) { fields.add("inventory_policy"); }
        require(cdc.keySet().equals(fields), "cdc fields are incomplete or unknown");
    }

    public static Map<String, Object> request(String json)
    {
        Map<String, Object> r = object(JsonCodec.read(json));
        keys(r, "generation request", "version", "config", "mechanisms", "action", "batch_id", "table", "shards", "shard", "framing");
        for (String field : Arrays.asList("version", "config", "mechanisms", "action", "batch_id", "shards", "shard")) {
            require(r.containsKey(field), "Missing generation request field: " + field);
        }
        require(REQUEST_VERSION.equals(r.get("version")), "Unsupported generation request version");
        int b = (int) integer(r.get("batch_id"), "batch_id", 0, MAX_HORIZON);
        require(Arrays.asList("metadata", "history", "delta", "snapshot").contains(r.get("action")), "Unknown generation action");
        int n = (int) integer(r.get("shards"), "shards", 1, 128);
        integer(r.get("shard"), "shard", 0, n - 1);
        if ("metadata".equals(r.get("action"))) {
            require(!r.containsKey("table") && !r.containsKey("framing") && n == 1 && ((Number) r.get("shard")).longValue() == 0, "metadata does not accept table, framing or sharding");
        }
        else {
            require(r.containsKey("framing"), "Missing generation request field: framing");
            require(Arrays.asList("none", "records").contains(r.get("framing")), "framing must be none or records");
            require(r.get("table") instanceof String, "Data action requires one ODS table");
            Schema.getInstance().table((String) r.get("table"));
        }
        require(!"history".equals(r.get("action")) || b == 0, "history requires batch_id=0");
        require(!"delta".equals(r.get("action")) || b > 0, "delta requires batch_id>=1");
        Map<String, Object> config = object(r.get("config"));
        require(config.keySet().equals(new java.util.HashSet<>(Arrays.asList("type", "generate", "cdc"))), "config must contain type, generate and cdc");
        require("generate".equals(config.get("type")), "config.type must describe data generation");
        Map<String, Object> generate = object(config.get("generate")), cdc = object(config.get("cdc"));
        require(generate.keySet().equals(new java.util.HashSet<>(Arrays.asList("data_model", "scale", "seed", "jar", "sample_limit"))), "generate fields are incomplete or unknown");
        require("ods_v1".equals(generate.get("data_model")), "shared source-schema identity mismatch");
        require("".equals(generate.get("jar")), "host JAR paths are not part of a generation request");
        validateCdcFields(cdc);
        require(cdc.get("groups") instanceof List, "change groups must be an array");
        Map<String, Object> zeroCounts = new LinkedHashMap<>();
        for (Object group : (List<?>) cdc.get("groups")) {
            require(group instanceof String, "change group must be a string");
            require(zeroCounts.put((String) group, 0L) == null, "duplicate change group");
        }
        new DeltaConfig(config, zeroCounts, 1L);
        DirectGenerationPlan.validateMechanisms(object(r.get("mechanisms")));
        for (String scheduled : optional(cdc, "schedule").keySet()) {
            integer(Long.parseLong(scheduled), "schedule batch", 1, MAX_HORIZON);
        }
        return r;
    }

    public DirectDataGenerator(Map<String, Object> request)
    {
        Map<String, Object> r = request(JsonCodec.write(request));
        action = (String) r.get("action"); table = (String) r.get("table"); framing = (String) r.get("framing");
        requestSha256 = Schema.sha256(JsonCodec.canonical(r).getBytes(java.nio.charset.StandardCharsets.UTF_8));
        batch = ((Number) r.get("batch_id")).intValue(); shards = ((Number) r.get("shards")).intValue(); shard = ((Number) r.get("shard")).intValue();
        plan = new DirectGenerationPlan(object(r.get("config")), object(r.get("mechanisms")), batch);
        rows = new DirectRowGenerator(plan);
    }

    static final class Operation
    {
        final String table, logical, op;
        final Map<String, Object> before, after;
        Operation(String table, String logical, Map<String, Object> before, Map<String, Object> after)
        {
            this.table = table; this.logical = logical; this.before = before; this.after = after;
            op = Schema.getInstance().table(table).scd && after != null ? "I" : before == null ? "I" : after == null ? "D" : "U";
        }
    }

    private void range(long first, long last, long eventOffset, LongConsumer consumer)
    {
        if (last <= first) { return; }
        long aligned = first + Math.floorMod(shard - Math.floorMod(eventOffset + first, shards), shards);
        for (long i = aligned; i < last; i += shards) { interrupted(); consumer.accept(i); }
    }
    private long shardBoundary(long size, int part)
    {
        return (size / shards) * part + (size % shards) * part / shards;
    }
    private static void interrupted() { if (Thread.currentThread().isInterrupted()) { throw new IllegalStateException("GENERATION_INTERRUPTED: no successful completion"); } }

    private long cohortOffset(Cohort c) { return c.birth * ID_STRIDE + c.offset; }

    void snapshot(String table, int at, Consumer<Map<String, Object>> sink)
    {
        Schema.Spec spec = plan.schema.table(table);
        if (spec.kind.equals("static")) {
            range(0, plan.staticCounts.get(table), 0, i -> sink.accept(rows.staticRow(table, i + 1))); return;
        }
        if (table.equals("s_inventory")) { stockSnapshot(at, sink); return; }
        if (plan.dictionaryCounts.containsKey(table)) {
            range(0, plan.dictionaryCounts.get(table), 0, i -> sink.accept(rows.sharedGraph(table, i + 1))); return;
        }
        if (spec.kind.equals("snapshot") || ENTITIES.contains(spec.group)) {
            String group = spec.kind.equals("snapshot") ? "item" : spec.group;
            for (Cohort c : plan.groups.get(group).cohorts) {
                if (c.birth > at) { continue; }
                long offset = cohortOffset(c);
                if (spec.kind.equals("snapshot") || spec.scd) {
                    range(0, c.size, offset, r -> {
                        long key = c.key(r);
                        sink.accept(spec.scd ? rows.entityVersion(group, key, 0, c.birth, false) : rows.product(key, 1, c.birth));
                    });
                    for (int b = c.birth + 1; b <= at; b++) {
                        final int changed = b;
                        range(0, c.updateCount(b), offset, q -> {
                            long key = c.updateKey(changed, q), revision = c.revision(key, changed);
                            sink.accept(spec.scd ? rows.entityVersion(group, key, revision, changed, false)
                                    : rows.product(key, 1 + revision, changed));
                        });
                        range(c.deleted[b - 1], c.deleted[b], offset, r -> {
                            long key = c.key(r);
                            sink.accept(spec.scd ? rows.entity(group, key, changed) : rows.product(key, 2 + c.revision(key, changed - 1), changed));
                        });
                    }
                }
                else { range(c.deleted[at], c.size, offset, r -> sink.accept(rows.entity(group, c.key(r), at))); }
            }
            return;
        }
        Channel channel = channel(spec.group);
        require(channel != null, "Unimplemented direct table: " + table);
        for (Cohort c : plan.groups.get(channel.name + "_orders").cohorts) {
            if (c.birth > at) { continue; }
            long offset = cohortOffset(c);
            if (spec.kind.equals("return")) {
                if (c.birth == 0) {
                    long lines = c.returns.selection.size();
                    long from = Math.max(c.returns.deletedLines(at), shardBoundary(lines, shard));
                    long to = shardBoundary(lines, shard + 1);
                    if (from < to) {
                        java.util.PrimitiveIterator.OfLong positions = c.returns.selection.returnedIterator(from, to);
                        while (positions.hasNext()) {
                            long[] target = c.returns.targetLine(positions.nextLong());
                            sink.accept(rows.returned(channel, target[0], (int) target[1], at));
                        }
                    }
                }
                for (int b = c.birth + 1; b <= at; b++) {
                    range(Math.max(c.returns.starts[b], c.returns.deletedSlots(at)), c.returns.ends[b], offset, q -> {
                        long[] target = c.returns.target(q); sink.accept(rows.returned(channel, target[0], (int) target[1], at));
                    });
                }
            }
            else {
                range(c.deleted[at], c.size, offset, r -> {
                    long key = c.key(r);
                    if (spec.kind.equals("head")) { sink.accept(rows.head(channel, key, at)); }
                    else { for (int line = 1; line <= lineCount(channel, c.lineOrdinal(key)); line++) { sink.accept(rows.sale(channel, key, line, at)); } }
                });
            }
        }
    }

    void operations(String table, int b, Consumer<Operation> sink)
    {
        require(b >= 1 && b <= plan.horizon, "Invalid operation batch");
        Schema.Spec spec = plan.schema.table(table);
        if (spec.kind.equals("static") || plan.dictionaryCounts.containsKey(table)) { return; }
        if (table.equals("s_inventory")) { stockDelta(b, sink); return; }
        if (spec.kind.equals("snapshot") || ENTITIES.contains(spec.group)) {
            String group = spec.kind.equals("snapshot") ? "item" : spec.group;
            for (Cohort c : plan.groups.get(group).cohorts) {
                if (c.birth > b) { continue; }
                long offset = cohortOffset(c);
                if (c.birth == b) {
                    range(0, c.size, offset, r -> {
                        long key = c.key(r);
                        sink.accept(new Operation(table, "I", null, spec.kind.equals("snapshot") ? rows.product(key, 1, b) : rows.entity(group, key, b)));
                    });
                }
                range(0, c.updateCount(b), offset, q -> {
                    long key = c.updateKey(b, q);
                    sink.accept(spec.kind.equals("snapshot")
                            ? new Operation(table, "I", null, rows.product(key, 1 + c.revision(key, b), b))
                            : new Operation(table, "U", rows.entity(group, key, b - 1), rows.entity(group, key, b)));
                });
                range(c.deleted[b - 1], c.deleted[b], offset, r -> {
                    long key = c.key(r);
                    sink.accept(spec.kind.equals("snapshot")
                            ? new Operation(table, "I", null, rows.product(key, 2 + c.revision(key, b - 1), b))
                            : new Operation(table, "D", rows.entity(group, key, b - 1), spec.scd ? rows.entity(group, key, b) : null));
                });
            }
            return;
        }
        Channel channel = channel(spec.group);
        require(channel != null, "Unimplemented direct table: " + table);
        for (Cohort c : plan.groups.get(channel.name + "_orders").cohorts) {
            if (c.birth > b) { continue; }
            long offset = cohortOffset(c);
            if (!spec.kind.equals("return") && c.birth == b) {
                range(0, c.size, offset, r -> emitOrder(table, channel, c.key(r), b, "I", sink));
            }
            range(0, c.updateCount(b), offset, q -> emitOrder(table, channel, c.updateKey(b, q), b, "U", sink));
            range(c.deleted[b - 1], c.deleted[b], offset, r -> emitOrder(table, channel, c.key(r), b, "D", sink));
            if (spec.kind.equals("return")) {
                range(c.returns.starts[b], c.returns.ends[b], offset, q -> {
                    long[] target = c.returns.target(q);
                    sink.accept(new Operation(table, "I", null, rows.returned(channel, target[0], (int) target[1], b)));
                });
            }
        }
    }

    private void emitOrder(String table, Channel channel, long key, int b, String op, Consumer<Operation> sink)
    {
        Schema.Spec spec = plan.schema.table(table);
        if (spec.kind.equals("head")) {
            sink.accept(new Operation(table, op, op.equals("I") ? null : rows.head(channel, key, b - 1), op.equals("D") ? null : rows.head(channel, key, b)));
            return;
        }
        Cohort c = plan.groups.get(channel.name + "_orders").cohort(key);
        for (int line = 1; line <= lineCount(channel, c.lineOrdinal(key)); line++) {
            if (spec.kind.equals("return")) {
                // New returns consume their own append budget; only existing returns join order closure.
                if (c.returns.born(key, line, b - 1) < 0) { continue; }
                if (op.equals("U") && (c.revision(key, b) - 1) % 3 != 0) { continue; }
                sink.accept(new Operation(table, op, rows.returned(channel, key, line, b - 1), op.equals("D") ? null : rows.returned(channel, key, line, b)));
            }
            else { sink.accept(new Operation(table, op, op.equals("I") ? null : rows.sale(channel, key, line, b - 1), op.equals("D") ? null : rows.sale(channel, key, line, b))); }
        }
    }

    private static final class StockKey
    {
        final long item, warehouse;
        StockKey(long item, long warehouse) { this.item = item; this.warehouse = warehouse; }
        @Override public int hashCode() { return 31 * Long.hashCode(item) + Long.hashCode(warehouse); }
        @Override public boolean equals(Object other)
        {
            if (!(other instanceof StockKey)) { return false; }
            StockKey key = (StockKey) other;
            return item == key.item && warehouse == key.warehouse;
        }
    }

    private List<Long> replayShipments(int through, int emitFrom, Consumer<Map<String, Object>> sink)
    {
        Map<StockKey, Long> balances = sink == null ? null : new HashMap<>();
        List<Long> counts = new ArrayList<>();
        counts.add(0L);
        for (int b = 1; b <= through; b++) {
            final int day = b;
            Map<StockKey, Long> demand = new HashMap<>();
            for (Channel channel : CHANNELS) {
                if (channel.name.equals("store")) { continue; }
                for (Cohort cohort : plan.groups.get(channel.name + "_orders").cohorts) {
                    if (cohort.birth != b) { continue; }
                    for (long rank = 0; rank < cohort.size; rank++) {
                        interrupted();
                        rows.shipmentDemand(channel, cohort, cohort.key(rank),
                                (item, warehouse, quantity) -> demand.merge(new StockKey(item, warehouse), quantity, Math::addExact));
                    }
                }
            }
            counts.add((long) demand.size());
            if (balances == null) { continue; }
            for (Map.Entry<StockKey, Long> entry : demand.entrySet()) {
                StockKey key = entry.getKey();
                Long opening = balances.get(key);
                long closing = Math.subtractExact(opening == null ? rows.openingStock(key.item, key.warehouse) : opening, entry.getValue());
                if (closing < 20) { closing = 20 + Math.floorMod(closing, 20L); }
                balances.put(key, closing);
            }
            if (b >= emitFrom) {
                List<StockKey> keys = new ArrayList<>(demand.keySet());
                keys.sort(Comparator.comparingLong((StockKey key) -> key.warehouse).thenComparingLong(key -> key.item));
                range(0, keys.size(), day * ID_STRIDE, index -> {
                    StockKey key = keys.get((int) index);
                    sink.accept(rows.shipmentStock(key.item, key.warehouse, day, index, balances.get(key)));
                });
            }
        }
        return counts;
    }

    private void stockSnapshot(int at, Consumer<Map<String, Object>> sink)
    {
        range(0, plan.stockBaseCount(), 0, i -> sink.accept(rows.baselineStock(i)));
        if (plan.shipmentInventory) { replayShipments(at, 1, sink); return; }
        for (StockDay day : plan.stockDays) {
            if (day.firstBatch > at) { continue; }
            range(0, day.touchedCount(at), day.firstBatch * ID_STRIDE, rank -> {
                int changed = day.lastTouch(rank, at), born = day.firstTouch(rank, at);
                sink.accept(rows.stock(day, rank, changed, born));
            });
        }
    }
    private void stockDelta(int b, Consumer<Operation> sink)
    {
        if (plan.shipmentInventory) {
            replayShipments(b, b, row -> sink.accept(new Operation("s_inventory", "UPSERT", null, row)));
            return;
        }
        for (StockDay day : plan.stockDays) {
            if (day.firstBatch > b || day.counts[b] == 0) { continue; }
            range(0, day.counts[b], day.firstBatch * ID_STRIDE, rank -> {
                int previous = day.lastTouch(rank, b - 1), born = day.firstTouch(rank, b);
                Map<String, Object> before = previous < 0 ? null : rows.stock(day, rank, previous, born);
                sink.accept(new Operation("s_inventory", "UPSERT", before, rows.stock(day, rank, b, born)));
            });
        }
    }

    long count(String table, int at)
    {
        Schema.Spec spec = plan.schema.table(table);
        if (spec.kind.equals("static")) { return plan.staticCounts.get(table); }
        if (table.equals("s_inventory")) {
            long n = plan.stockBaseCount();
            if (plan.shipmentInventory) {
                for (long daily : replayShipments(at, 1, null)) { n = Math.addExact(n, daily); }
            }
            else { for (StockDay s : plan.stockDays) { if (s.firstBatch <= at) { n = Math.addExact(n, s.touchedCount(at)); } } }
            return n;
        }
        if (plan.dictionaryCounts.containsKey(table)) { return plan.dictionaryCounts.get(table); }
        long n = 0;
        if (spec.kind.equals("snapshot")) {
            for (Cohort c : plan.groups.get("item").cohorts) {
                if (c.birth > at) { continue; }
                n = Math.addExact(n, Math.addExact(c.size, c.updates[at]));
                n = Math.addExact(n, c.deleted[at]);
            }
            return n;
        }
        String group = spec.kind.equals("return") ? channel(spec.group).name + "_orders" : spec.group;
        for (Cohort c : plan.groups.get(group).cohorts) {
            if (c.birth > at) { continue; }
            if (spec.scd) { n = Math.addExact(n, Math.addExact(c.size, Math.addExact(c.updates[at], c.deleted[at]))); }
            else {
                if (spec.kind.equals("return")) { n = Math.addExact(n, c.returns.liveCount(at)); }
                else if (spec.kind.equals("line")) { n = Math.addExact(n, linePrefix(channel(spec.group), c.offset + c.size) - linePrefix(channel(spec.group), c.offset + c.deleted[at])); }
                else { n = Math.addExact(n, c.size - c.deleted[at]); }
            }
        }
        return n;
    }

    public Map<String, Object> metadata()
    {
        List<Long> shipmentCounts = plan.shipmentInventory ? replayShipments(batch, 1, null) : null;
        long shipmentStockCount = plan.stockBaseCount();
        if (shipmentCounts != null) {
            for (long daily : shipmentCounts) { shipmentStockCount = Math.addExact(shipmentStockCount, daily); }
        }
        List<Object> tables = new ArrayList<>();
        for (Schema.Spec spec : plan.schema.tables().values()) {
            long current = shipmentCounts != null && spec.name.equals("s_inventory") ? shipmentStockCount : count(spec.name, batch);
            tables.add(map("table", spec.name, "group", spec.group, "model", VERSION, "protocol", DATA_FORMAT, "data_format", DATA_FORMAT,
                    "history_count", count(spec.name, 0), "count", current));
        }
        Map<String, Object> budgets = new LinkedHashMap<>();
        if (batch > 0) {
            for (Map.Entry<String, Budget> entry : plan.windows[batch].budgets.entrySet()) { budgets.put(entry.getKey(), entry.getValue().logical()); }
            if (shipmentCounts != null) { budgets.put("inventory", map("UPSERT", shipmentCounts.get(batch))); }
        }
        Map<String, Object> result = map("model", VERSION, "request_version", REQUEST_VERSION, "protocol", DATA_FORMAT, "data_format", DATA_FORMAT,
                "framed_protocol", FRAMED_PROTOCOL, "encoding", "UTF-8", "delimiter", "|", "null", "\\N",
                "line_ending", "LF", "trailing_delimiter", true,
                "escapes", map("\\", "\\\\", "|", "\\p", "\n", "\\n", "\r", "\\r", "\t", "\\t"),
                "schema_version", plan.schema.registry().get("schema_version"),
                "generation_version", plan.schema.registry().get("generation_version"), "schema_sha256", plan.schema.checksum(),
                "history_business_counts", plan.counts,
                "horizon", (long) plan.horizon, "max_horizon", (long) MAX_HORIZON, "batch_id", (long) batch,
                "window", batch == 0 ? null : plan.windows[batch].window(),
                "tables", tables, "logical_counts", budgets, "sampling_mode", plan.sample > 0 ? "DIRECT_BOUNDED_MODEL_UNIT_ONLY" : "DIRECT_FULL_DOMAIN_UNVERIFIED",
                "full_sf_admission", false, "metadata_generates_rows", false,
                "history_returns", "historical sale-line Bernoulli(1/10) target through a recomputable count tree; inserted orders have none; independent R consumes remaining eligible lines once",
                "return_sampling", map("algorithm", ReturnSelection.ALGORITHM_VERSION, "probability", "1/10",
                        "persistent_index", false, "finite_budget_failures", true),
                "history_time_domain", map("start", TIME.format(BASELINE_START), "end", TIME.format(BASELINE_END), "end_exclusive", true,
                        "unit", "hour", "buckets", 2160L),
                "mechanisms", map("requested", plan.requestedMechanisms, "effective", plan.effectiveMechanisms),
                "dictionary_counts", plan.dictionaryCounts,
                "dictionary_model", "frozen shared dictionaries, canonical ITEM/STORE schema roots; brand -> class -> category modulo hierarchy; seed/item counter selects brand and independent manufacturer; organisation counters select shared market/division/company; product remains unique per item/version; no dictionary delta",
                "history_event_cohort", "baseline orders span Q1 fixed numeric ordinal/time buckets with within-unit jitter bounded by declared time_dim; entity birth/audit remains Mar31; SCD initial version starts 1900-01-01; inventory enumerates legal preceding date slices",
                "external_SCD_key_rule", map("groups", Arrays.asList("item", "store", "call_center", "web_site", "web_page"),
                        "virtual_key", "birth * 2^36 + ordinal; schedule, PRP, draws, revisions and derived cache remain virtual",
                        "business_number", "birth * SCD_BIRTH_STRIDE + 6 * ((ordinal - 1) / 3) + [1,2,4][(ordinal - 1) % 3]",
                        "birth_stride", SCD_BIRTH_STRIDE, "residues_mod_6", Arrays.asList(1L, 2L, 4L),
                        "other_identities", "unchanged; seven dictionary numeric IDs and hierarchy unchanged"),
                "external_SCD_key_capacity", map("max_ordinal_per_birth", SCD_BIRTH_STRIDE / 2,
                        "max_business_number", SCD_MAX_BUSINESS_NUMBER, "max_source_version", 999999L,
                        "validation", "checked arithmetic; nativeBase < birth_stride and canonical business number <= max; every SCD cohort maximum preflighted before output; DWD_KEY_CAPACITY on domain exhaustion",
                        "compatibility", "v3 external identities are not v1/v2 compatible; frozen old binaries remain separate"),
                "history_binding", "model + seed + scale + sample_limit + requested/effective dictionary mechanisms; independent of horizon and all CDC configuration",
                "prefix_binding", "identical resolved batch configurations through b imply identical data through b; extending horizon does not authorize changing committed configurations or automatically resuming a host session",
                "model_limits", "examples are not full dictionaries; sparse quarter examples may lack lookback/day capacity; non-SCD dimension deletes unsupported; historical address reference half remains immutable; no reference byte equivalence or full-scale admission; precision/rejection exhaustion fails without approximation",
                "reference_domain", "all baseline SCD objects, including later retirement keys; new facts choose objects alive at the event time from baseline and earlier batches; historical explicit versions remain unchanged",
                "SCD_time_policy", "U/D only at the first midnight batch of a day; reject non-midnight changes with SCD_DAILY_BOUNDARY; at most one version per key and date",
                "sequence_identity", "fixed table/batch/virtual-key/line blocks, no future event-count or horizon dependence",
                "scale", plan.scale, "seed", plan.seed, "sample_limit", plan.sample,
                "selected_groups", plan.selectedGroups,
                "null_model", "native nullable attribute values are intrinsic source NULL; zero named-native-v3 overlay",
                "plan_cost", shipmentCounts == null ? "O(H * (active cohorts + schedule entries + groups)), bounded H<=128; no object enumeration or historical operations"
                        : "shipment-v1 projects new catalog/web order lines through the requested batch without materializing row images",
                "numeric_cells", plan.numericCells, "sequence_reservation", plan.sequenceBlock);
        if (shipmentCounts != null) { result.put("shipment_inventory_counts", shipmentCounts); }
        return result;
    }

    public void write(PrintWriter output, PrintWriter diagnostics)
    {
        interrupted();
        if (action.equals("metadata")) {
            output.write(JsonCodec.write(metadata()) + "\n"); flush(output, "metadata"); interrupted(); return;
        }
        Schema.Spec spec = plan.schema.table(table);
        long[] written = {0};
        if (action.equals("delta")) {
            operations(table, batch, op -> writeData(output, spec, op.op, op.after == null ? op.before : op.after, written));
        }
        else { snapshot(table, batch, row -> writeData(output, spec, "R", row, written)); }
        flush(output, "before completion"); interrupted();
        flush(diagnostics, "diagnostics before completion"); interrupted();
        diagnostics.write(JsonCodec.write(map("receipt_version", RECEIPT_VERSION, "complete", true,
                "model", VERSION, "data_format", DATA_FORMAT, "framing", framing, "action", action,
                "table", table, "batch_id", (long) batch, "shards", (long) shards, "shard", (long) shard,
                "request_sha256", requestSha256, "physical_count", written[0])) + "\n");
        flush(diagnostics, "completion receipt"); interrupted();
        // A diagnostics failure must not certify an in-band shard completion.
        if (framing.equals("records")) {
            StringBuilder receipt = new StringBuilder("C|").append(shard).append('|').append(written[0]).append('|');
            for (Schema.Column field : spec.columns) { receipt.append("\\N|"); }
            receipt.append('\n');
            interrupted(); writeRecord(output, receipt); flush(output, "completion frame"); interrupted();
        }
    }

    private void writeData(PrintWriter output, Schema.Spec spec, String kind, Map<String, Object> row, long[] written)
    {
        interrupted();
        StringBuilder line = new StringBuilder();
        if (framing.equals("records")) { line.append(kind).append('|').append(shard).append("|\\N|"); }
        else if (action.equals("delta")) { line.append(kind).append('|'); }
        for (Schema.Column field : spec.columns) {
            line.append(com.aliyun.odps.ivmark.row.SourceRow.encodeField(field, row.get(field.name))).append('|');
        }
        line.append('\n'); writeRecord(output, line); written[0] = Math.addExact(written[0], 1);
        if ((written[0] & 127) == 0) { flush(output, "data"); }
    }

    private static void writeRecord(PrintWriter output, StringBuilder line)
    {
        String record = line.toString();
        require(record.getBytes(java.nio.charset.StandardCharsets.UTF_8).length <= RECORD_LIMIT,
                "DAT record exceeds 1MiB encoded UTF-8 bytes");
        output.write(record);
    }
    private static void flush(PrintWriter output, String stage)
    {
        output.flush();
        if (output.checkError()) { throw new IllegalStateException("ODS_DIRECT_OUTPUT_FAILURE: " + stage + "; discard partial output"); }
    }
}
