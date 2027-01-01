// Copyright (c) 2026, Alibaba Cloud and its affiliates.
// SPDX-License-Identifier: Apache-2.0

package com.aliyun.odps.ivmark.engine.direct;

import com.aliyun.odps.ivmark.delta.DeltaConfig;
import com.aliyun.odps.ivmark.engine.DataGenerator;
import com.aliyun.odps.ivmark.metadata.Schema;

import com.aliyun.odps.ivmark.metadata.Scaling;
import com.aliyun.odps.ivmark.metadata.Table;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import static com.aliyun.odps.ivmark.delta.DeltaConfig.*;

/** Prefix-causal numeric schedule. No row images, object-sized arrays or operation replay. */
final class DirectGenerationPlan
{
    static final int MAX_HORIZON = 128;
    static final long ID_STRIDE = 1L << 36;
    static final long SCD_BIRTH_STRIDE = 6 * (ID_STRIDE / 6);
    static final long SCD_MAX_BUSINESS_NUMBER = 9223372036853L;
    private static final long[] SCD_RESIDUES = {1, 2, 4};
    private static final int BASELINE_BUCKETS = 2160;
    static final LocalDate BASE_DATE = LocalDate.of(2003, 3, 31);
    static final LocalDateTime BASELINE_START = LocalDate.of(2003, 1, 1).atStartOfDay();
    static final LocalDateTime BASELINE_END = BASE_END;
    static final List<String> DICTIONARIES = Collections.unmodifiableList(Arrays.asList(
            "category", "class", "brand", "manufacturer", "market", "division", "company"));
    final Map<String, Object> requestedMechanisms = new LinkedHashMap<>();
    final Map<String, Object> effectiveMechanisms = new LinkedHashMap<>();
    final Map<String, Long> dictionaryCounts = new LinkedHashMap<>();
    final int horizon;
    final long seed, scale, sample;
    final Schema schema = Schema.getInstance();
    final Map<String, Object> counts = new LinkedHashMap<>();
    final List<String> selectedGroups = new ArrayList<>();
    final Map<String, Group> groups = new LinkedHashMap<>();
    final DeltaConfig[] windows;
    final int[] dayFirstBatch;
    final boolean hourly, shipmentInventory;
    final Map<String, Long> staticCounts = new LinkedHashMap<>();
    final List<StockDay> stockDays = new ArrayList<>();
    final long baseStockPairs, stockPairs;
    final long objectBlock, sequenceBlock;
    private final Map<String, Integer> tableIndexes = new LinkedHashMap<>();
    long numericCells;

    static void validateMechanisms(Map<String, Object> mechanisms)
    {
        List<String> fields = new ArrayList<>();
        for (String name : DICTIONARIES) { fields.add(name + "_count"); }
        require(mechanisms.keySet().equals(new java.util.HashSet<>(fields)), "mechanisms must contain exactly seven dictionary counts");
        for (String field : fields) { integer(mechanisms.get(field), "mechanisms." + field, 1, ID_STRIDE - 1); }
        require(((Number) mechanisms.get("class_count")).longValue() >= ((Number) mechanisms.get("category_count")).longValue(), "mechanisms class_count must be >= category_count");
        require(((Number) mechanisms.get("brand_count")).longValue() >= ((Number) mechanisms.get("class_count")).longValue(), "mechanisms brand_count must be >= class_count");
    }

    DirectGenerationPlan(Map<String, Object> config, Map<String, Object> mechanisms, int horizon)
    {
        require(horizon >= 0 && horizon <= MAX_HORIZON, "batch outside 0..128");
        this.horizon = horizon;
        Map<String, Object> generate = object(config.get("generate"));
        scale = integer(generate.get("scale"), "scale", 1, 100000);
        require(DataGenerator.definedScale(scale), "Undefined TPC-DS scale");
        seed = integer(generate.get("seed"), "seed", Long.MIN_VALUE, Long.MAX_VALUE);
        sample = integer(generate.get("sample_limit"), "example", 0, 100);
        Map<String, Object> configuredCdc = object(config.get("cdc"));
        require(configuredCdc.get("groups") instanceof List, "change groups must be an array");
        for (Object value : (List<?>) configuredCdc.get("groups")) {
            require(value instanceof String, "change group must be a string");
            String group = (String) value;
            require(ENTITIES.contains(group) || channel(group) != null || group.equals("inventory"), "unknown change group: " + group);
            require(!selectedGroups.contains(group), "duplicate change group: " + group);
            selectedGroups.add(group);
        }
        require(!selectedGroups.isEmpty(), "change groups must not be empty");
        Collections.sort(selectedGroups);
        validateMechanisms(mechanisms);
        for (String name : DICTIONARIES) {
            String field = name + "_count";
            long requested = ((Number) mechanisms.get(field)).longValue();
            long effective = sample > 0 ? Math.min(requested, sample) : requested;
            requestedMechanisms.put(field, requested);
            effectiveMechanisms.put(field, effective);
            dictionaryCounts.put("s_" + name, effective);
            Schema.Spec spec = schema.table("s_" + name);
            String owner = Arrays.asList("market", "division", "company").contains(name) ? "store" : "item";
            require(spec.group.equals(owner) && Table.getTable(spec.name, Table.Model.ODS).getGeneratorRoots(Table.Model.ODS)
                    .contains(Table.getTable("s_" + owner, Table.Model.ODS)), "Dictionary canonical owner is not a legal schema root: " + name);
        }
        Scaling scaling = new Scaling(scale, Table.Model.ODS);
        List<String> ordinary = new ArrayList<>(ENTITIES);
        for (Channel c : CHANNELS) { ordinary.add(c.name + "_orders"); }
        Collections.sort(ordinary);
        for (String group : ordinary) {
            Channel c = channel(group);
            long n = scaling.getIdCount(Table.getTable(c == null ? "s_" + group : c.head, Table.Model.ODS));
            if (sample > 0) { n = Math.min(n, sample); }
            require(n > 0, "ID_CAPACITY: empty baseline domain: " + group);
            domainSize(n, "baseline " + group);
            counts.put(group, n);
        }
        for (Channel c : CHANNELS) { counts.put(c.name + "_returns", counts.get(c.name + "_orders")); }
        long nativeStock = product(scaling.getIdCount(Table.S_ITEM), scaling.getIdCount(Table.S_WAREHOUSE), "native inventory");
        long baselineStock = sample > 0 ? Math.min(nativeStock, sample) : nativeStock;
        require(baselineStock > 0, "ID_CAPACITY: empty baseline inventory");
        domainSize(baselineStock, "baseline inventory total");
        counts.put("inventory", baselineStock);

        // Only the requested prefix is planned; later schedule entries do not bind a baseline.
        windows = new DeltaConfig[horizon + 1];
        dayFirstBatch = new int[horizon + 1];
        numericCells += 2L * (horizon + 1);
        hourly = "hour".equals(configuredCdc.get("round_granularity"));
        shipmentInventory = "shipment-v1".equals(configuredCdc.get("inventory_policy"));
        for (int b = 1; b <= horizon; b++) {
            windows[b] = new DeltaConfig(config, counts, (long) b);
            dayFirstBatch[b] = b == 1 || !windows[b].start.toLocalDate().equals(windows[b - 1].start.toLocalDate())
                    ? b : dayFirstBatch[b - 1];
        }
        for (String name : ordinary) { groups.put(name, new Group(name, ((Number) counts.get(name)).longValue())); }
        for (Channel c : CHANNELS) {
            Group orders = groups.get(c.name + "_orders");
            for (Cohort cohort : orders.cohorts) { cohort.returns = new ReturnRange(c, cohort); }
            for (int b = 1; b <= horizon; b++) {
                Budget budget = budget(c.name + "_returns", b);
                long need = budget == null ? 0 : budget.insert;
                for (Cohort cohort : orders.cohorts) {
                    ReturnRange r = cohort.returns;
                    r.prefix[b] = r.prefix[b - 1];
                    r.starts[b] = r.ends[b] = r.ends[b - 1];
                    if (need == 0 || !eligible(cohort, b, false)) { continue; }
                    long start = Math.max(r.ends[b - 1], r.deletedSlots(b));
                    long take = Math.min(need, r.size - start);
                    r.starts[b] = start;
                    r.ends[b] = Math.addExact(start, take);
                    r.prefix[b] = Math.addExact(r.prefix[b], take);
                    need -= take;
                }
                capacity(need == 0, c.name + "_returns batch " + b + " unique eligible sale-line capacity short by " + need);
            }
        }

        // Baseline inventory and its date domain depend on baseline counts alone.
        baseStockPairs = product(groups.get("item").baseline, groups.get("warehouse").baseline, "baseline stock pairs");
        domainSize(baseStockPairs, "baseline stock pairs");
        stockPairs = baseStockPairs;
        long baseDays = 1 + (baselineStock - 1) / baseStockPairs;
        capacity(baseDays <= 36500, "inventory baseline needs more than 36500 legal date slices");
        capacity(!BASE_DATE.minusDays(baseDays - 1).isBefore(LocalDate.of(1900, 1, 2)), "inventory baseline date domain overflow");
        StockDay day = null;
        for (int b = 1; b <= horizon; b++) {
            Budget budget = budget("inventory", b);
            long n = budget == null ? 0 : budget.total;
            domainSize(n, "inventory batch " + b + " total");
            if (n == 0) { continue; }
            if (day == null || !day.date.equals(windows[b].start.toLocalDate())) {
                day = new StockDay(windows[b].start.toLocalDate(), dayFirstBatch[b]);
                stockDays.add(day);
            }
            capacity(n <= day.size, "inventory batch " + b + " distinct warehouse-item capacity " + day.size + " < " + n);
            day.counts[b] = n;
        }
        for (Schema.Spec spec : schema.tables().values()) {
            if (!spec.kind.equals("static")) { continue; }
            long n = scaling.getIdCount(Table.getTable(spec.name, Table.Model.ODS));
            if (spec.name.equals("time_dim")) { n = 86400; }
            else if (spec.name.equals("date_dim")) {
                n = 1 + ChronoUnit.DAYS.between(firstDate(), BASE_END.plusDays(MAX_HORIZON).toLocalDate());
            }
            else if (sample > 0) { n = Math.min(n, sample); }
            require(n > 0, "ID_CAPACITY: empty static domain: " + spec.name);
            domainSize(n, "static count " + spec.name);
            domainSize(Math.addExact(staticStart(spec.name), n - 1), "static ordinal " + spec.name);
            staticCounts.put(spec.name, n);
        }
        int index = 0;
        for (String table : schema.tables().keySet()) { tableIndexes.put(table, index++); }
        objectBlock = Math.multiplyExact(Math.multiplyExact(MAX_HORIZON + 1L, ID_STRIDE), 32);
        sequenceBlock = Math.multiplyExact(objectBlock, schema.tables().size());
        Math.addExact(Math.multiplyExact(MAX_HORIZON, sequenceBlock), sequenceBlock - 1);
    }

    private static void capacity(boolean condition, String message) { require(condition, "SCHEDULE_CAPACITY: " + message); }
    private static void domainSize(long size, String name) { require(size >= 0 && size < ID_STRIDE, "ID_CAPACITY: " + name + " must be below 2^36"); }
    private static long product(long a, long b, String name)
    {
        try { return Math.multiplyExact(a, b); }
        catch (ArithmeticException e) { throw new IllegalArgumentException("ID_CAPACITY: " + name + " product overflow", e); }
    }
    private void at(int batch) { require(batch >= 0 && batch <= horizon, "batch outside planned prefix"); }
    Budget budget(String group, int batch) { return windows[batch].budgets.get(group); }
    long insert(String group, int batch) { Budget b = budget(group, batch); return b == null ? 0 : b.insert; }
    LocalDateTime birthTime(int birth) { return birth == 0 ? BASE_DATE.atStartOfDay() : windows[birth].start; }
    boolean eligible(Cohort c, int b, boolean scd)
    {
        if (c.birth >= b) { return false; }
        if (scd && !c.time().toLocalDate().isBefore(windows[b].start.toLocalDate())) { return false; }
        return !c.group.endsWith("_orders") || !c.time().isBefore(windows[b].lookback);
    }

    static long id(int birth, long ordinal)
    {
        require(birth >= 0 && birth <= MAX_HORIZON, "ID_CAPACITY: birth outside 0..128");
        require(ordinal > 0 && ordinal < ID_STRIDE, "ID_CAPACITY: ordinal must be in 1..2^36-1");
        return Math.addExact(Math.multiplyExact(birth, ID_STRIDE), ordinal);
    }

    /** External SCD identities only; schedule, PRP, counters and cache keys stay virtual. */
    static long scdBusinessNumber(long virtualKey)
    {
        long birth = virtualKey / ID_STRIDE, ordinal = virtualKey % ID_STRIDE;
        require(virtualKey > 0 && birth <= MAX_HORIZON && ordinal > 0, "DWD_KEY_CAPACITY: invalid virtual SCD key");
        long index = ordinal - 1;
        long nativeBase = Math.addExact(Math.multiplyExact(6L, index / 3), SCD_RESIDUES[(int) (index % 3)]);
        require(nativeBase < SCD_BIRTH_STRIDE, "DWD_KEY_CAPACITY: SCD ordinal exceeds birth namespace");
        long number = Math.addExact(Math.multiplyExact(birth, SCD_BIRTH_STRIDE), nativeBase);
        require(number <= SCD_MAX_BUSINESS_NUMBER, "DWD_KEY_CAPACITY: external SCD business number exceeds DWD domain");
        return number;
    }

    static long scdVirtualKey(long businessNumber)
    {
        require(businessNumber > 0 && businessNumber <= SCD_MAX_BUSINESS_NUMBER, "DWD_KEY_CAPACITY: external SCD business number outside DWD domain");
        long birth = businessNumber / SCD_BIRTH_STRIDE, low = businessNumber % SCD_BIRTH_STRIDE;
        long residue = low % 6;
        require(low > 0 && (residue == 1 || residue == 2 || residue == 4), "DWD_KEY_CAPACITY: noncanonical external SCD residue");
        long ordinal = Math.addExact(Math.multiplyExact(3L, low / 6), residue == 4 ? 3 : residue);
        return id(Math.toIntExact(birth), ordinal);
    }

    long sequence(String table, String group, long event, int line, int batch)
    {
        Integer tableIndex = tableIndexes.get(table);
        require(tableIndex != null && event > 0 && event < (MAX_HORIZON + 1L) * ID_STRIDE
                && line >= 0 && line < 32 && batch >= 0 && batch <= MAX_HORIZON, "SEQUENCE_CAPACITY");
        long local = Math.addExact(Math.multiplyExact(event, 32), line);
        long offset = Math.addExact(Math.multiplyExact(tableIndex, objectBlock), local);
        return Math.addExact(Math.multiplyExact(batch, sequenceBlock), offset);
    }

    final class Group
    {
        final String name;
        final long baseline;
        final List<Cohort> cohorts = new ArrayList<>();
        private final List<Cohort> baselineCohorts = new ArrayList<>();
        private final Cohort[] inserted = new Cohort[horizon + 1];

        Group(String name, long baseline)
        {
            this.name = name;
            this.baseline = baseline;
            if (name.endsWith("_orders")) {
                for (int bucket = 0; bucket < BASELINE_BUCKETS; bucket++) {
                    long offset = Math.multiplyExact(baseline, bucket) / BASELINE_BUCKETS;
                    long end = Math.multiplyExact(baseline, bucket + 1) / BASELINE_BUCKETS;
                    if (end > offset) { baselineCohorts.add(new Cohort(name, 0, offset, end - offset, bucket)); }
                }
            }
            else { baselineCohorts.add(new Cohort(name, 0, 0, baseline, -1)); }
            cohorts.addAll(baselineCohorts);
            for (int b = 1; b <= horizon; b++) {
                long n = insert(name, b);
                domainSize(n, name + " batch " + b + " inserts");
                if (n > 0) {
                    inserted[b] = new Cohort(name, b, 0, n, -1);
                    cohorts.add(inserted[b]);
                }
            }
            boolean dimension = ENTITIES.contains(name);
            boolean scd = dimension && schema.table("s_" + name).scd;
            if (scd) {
                for (Cohort c : cohorts) { scdBusinessNumber(id(c.birth, Math.addExact(c.offset, c.size))); }
            }
            for (int b = 1; b <= horizon; b++) {
                Budget budget = budget(name, b);
                long deletes = budget == null ? 0 : budget.delete;
                long updates = budget == null ? 0 : budget.update;
                capacity(!dimension || scd || deletes == 0, "physical dimension delete unsupported: " + name + " batch " + b);
                if (scd && (deletes > 0 || updates > 0)) {
                    require(dayFirstBatch[b] == b && windows[b].start.toLocalTime().equals(LocalTime.MIDNIGHT),
                            "SCD_DAILY_BOUNDARY: " + name + " batch " + b + " U/D requires the first midnight batch");
                }
                for (Cohort c : cohorts) {
                    c.deleted[b] = c.deleted[b - 1];
                    c.updates[b] = c.updates[b - 1];
                }
                // Retire a monotonically growing rank prefix; historical references are legal.
                for (Cohort c : cohorts) {
                    if (deletes == 0) { break; }
                    if (!eligible(c, b, scd)) { continue; }
                    long take = Math.min(deletes, c.size - c.deleted[b]);
                    c.deleted[b] = Math.addExact(c.deleted[b], take);
                    deletes -= take;
                }
                capacity(deletes == 0, name + " batch " + b + " delete capacity short by " + deletes);
                // One wrapped interval per surviving suffix: a key is updated at most once per batch.
                for (Cohort c : cohorts) {
                    if (updates == 0) { break; }
                    if (!eligible(c, b, scd)) { continue; }
                    long floor = c.updateFloor(b), alive = c.size - floor;
                    if (alive == 0) { continue; }
                    long take = Math.min(updates, alive);
                    c.updateStart[b] = floor + c.updates[b - 1] % alive;
                    c.updateCount[b] = take;
                    c.updates[b] = Math.addExact(c.updates[b], take);
                    updates -= take;
                }
                capacity(updates == 0, name + " batch " + b + " distinct U/lookback/day capacity short by " + updates);
            }
        }

        Cohort cohort(long key)
        {
            require(key > 0, "Unknown direct object key: " + name + "/" + key);
            long birth = key / ID_STRIDE, ordinal = key % ID_STRIDE;
            require(birth <= horizon && ordinal > 0, "Unknown direct object key: " + name + "/" + key);
            Cohort c;
            if (birth == 0) {
                int low = 0, high = baselineCohorts.size() - 1;
                while (low < high) {
                    int mid = (low + high) >>> 1;
                    Cohort candidate = baselineCohorts.get(mid);
                    if (ordinal > candidate.offset + candidate.size) { low = mid + 1; }
                    else { high = mid; }
                }
                c = baselineCohorts.get(low);
            }
            else { c = inserted[(int) birth]; }
            require(c != null && ordinal > c.offset && ordinal <= c.offset + c.size,
                    "Unknown direct object key: " + name + "/" + key);
            return c;
        }

        private boolean referenceEligible(Cohort c, LocalDateTime time, int batch)
        {
            if (name.equals("customer_address")) { return c.birth == 0; }
            return batch == 0 ? c.birth == 0 : c.birth < batch && !birthTime(c.birth).isAfter(time);
        }
        private long referenceFloor(Cohort c, int batch) { return batch == 0 ? 0 : c.deleted[batch]; }
        private long referenceEnd(Cohort c)
        {
            return name.equals("customer_address") ? Math.max(1, c.size / 2) : c.size;
        }
        long referenceCount(LocalDateTime time)
        {
            int batch = eventBatch(time);
            long total = 0;
            for (Cohort c : cohorts) {
                if (referenceEligible(c, time, batch)) {
                    total = Math.addExact(total, Math.max(0, referenceEnd(c) - referenceFloor(c, batch)));
                }
            }
            return total;
        }
        long referenceByRank(long rank, LocalDateTime time)
        {
            require(rank >= 0, "reference rank must be nonnegative");
            int batch = eventBatch(time);
            for (Cohort c : cohorts) {
                if (!referenceEligible(c, time, batch)) { continue; }
                long floor = referenceFloor(c, batch), size = Math.max(0, referenceEnd(c) - floor);
                if (rank < size) { return c.key(floor + rank); }
                rank -= size;
            }
            capacity(false, name + " reference rank outside live domain at " + time);
            return -1;
        }
        long reference(long counter, LocalDateTime time)
        {
            long total = referenceCount(time);
            capacity(total > 0, name + " empty reference domain at " + time);
            return referenceByRank(Math.floorMod(counter, total), time);
        }
    }

    final class Cohort
    {
        final String group;
        final int birth, baselineBucket;
        final long offset, size;
        final long[] deleted = new long[horizon + 1];
        final long[] updates = new long[horizon + 1];
        final long[] updateStart = new long[horizon + 1];
        final long[] updateCount = new long[horizon + 1];
        final DirectRandom.Permutation permutation;
        ReturnRange returns;

        Cohort(String group, int birth, long offset, long size, int baselineBucket)
        {
            require(size > 0 && offset >= 0, "ID_CAPACITY: invalid cohort interval");
            id(birth, Math.addExact(offset, size));
            this.group = group;
            this.birth = birth;
            this.offset = offset;
            this.size = size;
            this.baselineBucket = baselineBucket;
            permutation = new DirectRandom.Permutation(size, DirectRandom.domain(seed, group + "/" + birth + "/" + offset));
            numericCells += 4L * (horizon + 1) + 5;
        }
        LocalDateTime time() { return baselineBucket >= 0 ? BASELINE_START.plusHours(baselineBucket) : birthTime(birth); }
        long key(long rank) { return id(birth, offset + permutation.forward(rank) + 1); }
        long rank(long key)
        {
            require(key > 0 && key / ID_STRIDE == birth, "key outside cohort birth");
            return permutation.inverse(key % ID_STRIDE - offset - 1);
        }
        private long updateFloor(int batch)
        {
            long protectedRanks = birth == 0 && group.equals("customer_address") ? Math.max(1, size / 2) : 0;
            return Math.max(deleted[batch], protectedRanks);
        }
        boolean retired(long key, int batch) { at(batch); return rank(key) < deleted[batch]; }
        int retiredAt(long key, int batch)
        {
            at(batch);
            long r = rank(key);
            if (r >= deleted[batch]) { return MAX_HORIZON + 1; }
            int low = 1, high = batch;
            while (low < high) {
                int mid = (low + high) >>> 1;
                if (r < deleted[mid]) { high = mid; } else { low = mid + 1; }
            }
            return low;
        }
        private boolean updatedRank(long rank, int batch)
        {
            long count = updateCount[batch], floor = updateFloor(batch);
            return count > 0 && rank >= floor && Math.floorMod(rank - updateStart[batch], size - floor) < count;
        }
        boolean updated(long key, int batch) { at(batch); return updatedRank(rank(key), batch); }
        long updateCount(int batch) { at(batch); return updateCount[batch]; }
        long updateKey(int batch, long i)
        {
            at(batch);
            require(i >= 0 && i < updateCount[batch], "update index outside batch interval");
            long floor = updateFloor(batch);
            return key(floor + Math.floorMod(updateStart[batch] - floor + i, size - floor));
        }
        long revision(long key, int batch)
        {
            at(batch);
            long rank = rank(key), revision = 0;
            for (int b = birth + 1; b <= batch; b++) { if (updatedRank(rank, b)) { revision++; } }
            return revision;
        }
        int changed(long key, int batch)
        {
            at(batch);
            long rank = rank(key);
            for (int b = batch; b > birth; b--) { if (updatedRank(rank, b)) { return b; } }
            return birth;
        }
        long event(long key, int batch) { at(batch); rank(key); return key; }
        long lineOrdinal(long key) { return offset + rank(key) + 1; }
    }

    static int lineCount(Channel c, long ordinal)
    {
        int minimum = c.name.equals("catalog") ? 4 : 8, period = c.name.equals("catalog") ? 11 : 9;
        return minimum + (int) ((ordinal - 1) % period);
    }
    static long linePrefix(Channel c, long orders)
    {
        int minimum = c.name.equals("catalog") ? 4 : 8, period = c.name.equals("catalog") ? 11 : 9;
        long cycles = orders / period, tail = orders % period;
        return Math.addExact(Math.multiplyExact(cycles, (long) period * minimum + (long) period * (period - 1) / 2),
                tail * minimum + tail * (tail - 1) / 2);
    }

    final class ReturnRange
    {
        final Channel channel;
        final Cohort cohort;
        final ReturnSelection selection;
        final long size;
        final long[] starts = new long[horizon + 1];
        final long[] ends = new long[horizon + 1];
        final long[] prefix = new long[horizon + 1];

        ReturnRange(Channel channel, Cohort cohort)
        {
            this.channel = channel;
            this.cohort = cohort;
            long lines = linePrefix(channel, cohort.offset + cohort.size) - linePrefix(channel, cohort.offset);
            String identity = channel.name + "/" + cohort.birth + "/" + cohort.offset + "/" + cohort.size;
            selection = cohort.birth == 0 ? new ReturnSelection(lines, seed, identity, 64)
                    : ReturnSelection.empty(lines, seed, identity);
            size = lines - selection.totalReturns();
            numericCells += 3L * (horizon + 1) + 1;
        }
        long linePrefixInCohort(long ordinal)
        {
            require(ordinal >= cohort.offset && ordinal <= cohort.offset + cohort.size, "return ordinal outside cohort");
            return linePrefix(channel, ordinal) - linePrefix(channel, cohort.offset);
        }
        long prefix(long ordinal) { return selection.rankAvailable(linePrefixInCohort(ordinal)); }
        long deletedLines(int batch) { at(batch); return linePrefixInCohort(cohort.offset + cohort.deleted[batch]); }
        long deletedSlots(int batch) { return selection.rankAvailable(deletedLines(batch)); }
        long[] target(long slot)
        {
            require(slot >= 0 && slot < size, "return slot outside cohort");
            return targetLine(selection.selectAvailable(slot));
        }
        long[] targetLine(long position)
        {
            require(position >= 0 && position < selection.size(), "return line outside cohort");
            long low = cohort.offset + 1, high = cohort.offset + cohort.size;
            while (low < high) {
                long mid = low + (high - low) / 2;
                if (linePrefixInCohort(mid) > position) { high = mid; } else { low = mid + 1; }
            }
            return new long[] {cohort.key(low - cohort.offset - 1), position - linePrefixInCohort(low - 1) + 1};
        }
        long event(long key, int line)
        {
            long ordinal = cohort.lineOrdinal(key);
            require(line >= 1 && line <= lineCount(channel, ordinal), "return line outside sale");
            long position = linePrefixInCohort(ordinal - 1) + line - 1;
            return selection.selected(position) ? -1 : selection.rankAvailable(position);
        }
        int born(long key, int line, int batch)
        {
            at(batch);
            long slot = event(key, line);
            if (slot < 0) { return 0; }
            for (int b = cohort.birth + 1; b <= batch; b++) {
                if (starts[b] <= slot && slot < ends[b]) { return b; }
            }
            return -1;
        }
        long liveCount(int batch)
        {
            at(batch);
            if (cohort.birth > batch) { return 0; }
            long deleted = deletedSlots(batch);
            long total = selection.totalReturns() - selection.rankReturned(deletedLines(batch));
            for (int b = cohort.birth + 1; b <= batch; b++) {
                total = Math.addExact(total, Math.max(0, ends[b] - Math.max(starts[b], deleted)));
            }
            return total;
        }
    }

    final class StockDay
    {
        final LocalDate date;
        final int firstBatch;
        final long itemCount, warehouseCount, size;
        final DirectRandom.Permutation permutation;
        final long[] counts = new long[horizon + 1];

        StockDay(LocalDate date, int firstBatch)
        {
            this.date = date;
            this.firstBatch = firstBatch;
            LocalDateTime time = windows[firstBatch].start;
            itemCount = groups.get("item").referenceCount(time);
            warehouseCount = groups.get("warehouse").referenceCount(time);
            size = product(itemCount, warehouseCount, "stock day " + date + " pairs");
            domainSize(size, "stock day " + date + " pairs");
            permutation = size == 0 ? null : new DirectRandom.Permutation(size, DirectRandom.domain(seed, "stock/" + date));
            numericCells += horizon + 6L;
        }
        long pair(long rank)
        {
            require(permutation != null, "stock day has no eligible pairs");
            return permutation.forward(rank);
        }
        long key(long rank) { return pair(rank); }
        long rank(long pair)
        {
            require(permutation != null, "stock day has no eligible pairs");
            return permutation.inverse(pair);
        }
        int firstTouch(long rank, int batch)
        {
            at(batch);
            require(rank >= 0 && rank < size, "stock rank outside day domain");
            for (int b = firstBatch; b <= batch; b++) { if (rank < counts[b]) { return b; } }
            return -1;
        }
        int lastTouch(long rank, int batch)
        {
            at(batch);
            require(rank >= 0 && rank < size, "stock rank outside day domain");
            for (int b = batch; b >= firstBatch; b--) { if (rank < counts[b]) { return b; } }
            return -1;
        }
        int firstBatch(long rank, int batch) { return firstTouch(rank, batch); }
        int latestBatch(long rank, int batch) { return lastTouch(rank, batch); }
        long touchedCount(int batch)
        {
            at(batch);
            long n = 0;
            for (int b = firstBatch; b <= batch; b++) { n = Math.max(n, counts[b]); }
            return n;
        }
    }

    long stockBaseCount() { return ((Number) counts.get("inventory")).longValue(); }
    LocalDate firstDate()
    {
        LocalDate inventory = BASE_DATE.minusDays((stockBaseCount() - 1) / baseStockPairs);
        return inventory.isBefore(BASELINE_START.toLocalDate()) ? inventory : BASELINE_START.toLocalDate();
    }
    long staticStart(String table)
    {
        return table.equals("date_dim") ? ChronoUnit.DAYS.between(LocalDate.of(1900, 1, 1), firstDate()) : 1;
    }
    int eventBatch(LocalDateTime time)
    {
        if (time.isBefore(BASE_END)) { return 0; }
        int low = 1, high = horizon;
        while (low < high) { int mid = (low + high + 1) >>> 1; if (!windows[mid].start.isAfter(time)) { low = mid; } else { high = mid - 1; } }
        return low;
    }
}
