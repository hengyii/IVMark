package com.aliyun.odps.ivmark.row.generator;

import com.aliyun.odps.ivmark.metadata.Schema;
import com.aliyun.odps.ivmark.row.SourceRow;
import com.aliyun.odps.ivmark.util.JsonCodec;

import com.aliyun.odps.ivmark.engine.Results;
import com.aliyun.odps.ivmark.engine.Session;
import com.aliyun.odps.ivmark.generator.GeneratorColumn;
import com.aliyun.odps.ivmark.metadata.Scaling;
import com.aliyun.odps.ivmark.metadata.Table;
import com.aliyun.odps.ivmark.random.RandomNumberStream;
import com.aliyun.odps.ivmark.row.TableRow;
import com.aliyun.odps.ivmark.row.generator.AbstractRowGenerator;
import com.aliyun.odps.ivmark.row.generator.RowGenerator;
import com.aliyun.odps.ivmark.row.generator.RowGeneratorResult;
import com.aliyun.odps.ivmark.type.Address;
import com.aliyun.odps.ivmark.type.Date;
import com.aliyun.odps.ivmark.util.SlowlyChangingDimensionUtils;
import java.nio.charset.StandardCharsets;
import java.util.*;
import static com.aliyun.odps.ivmark.random.RandomValueGenerator.*;
import static com.aliyun.odps.ivmark.util.BusinessKeyGenerator.makeBusinessKey;
import static com.aliyun.odps.ivmark.util.Nulls.createNullBitMap;

/** 原生业务生成器公共设施：随机预算仍由共享核负责。 */
public abstract class AbstractTableRowGenerator extends AbstractRowGenerator
{
    protected final Table table;
    protected final Table algorithm;
    protected final Session session;
    protected final long seed;
    protected long rowNumber;
    protected long nullBits;
    protected Table nullTable;
    protected long sourceSequence;
    protected final Map<String, Object> history = new HashMap<>();
    protected int changeFlags;
    protected boolean newKey;
    private long lastRow;
    private final GeneratorColumn[] budgetColumns;
    private final Map<String, Map<String, Object>> lookups = new LinkedHashMap<String, Map<String, Object>>(64, .75f, true) {
        @Override protected boolean removeEldestEntry(Map.Entry<String, Map<String, Object>> entry) { return size() > 4096; }
    };

    protected AbstractTableRowGenerator(Table table, Session session, long seed)
    {
        super(streamColumns(table));
        this.table = table;
        this.algorithm = table.getAlgorithmTable();
        this.session = session.withModel(Table.Model.ODS);
        this.nullTable = algorithm;
        this.seed = seed;
        this.budgetColumns = streamColumns(table);
        initializeSeed(seed);
    }

    private static GeneratorColumn[] streamColumns(Table table)
    {
        Table source = table.getAlgorithmTable();
        List<GeneratorColumn> columns = new ArrayList<>(Arrays.asList(source.getGeneratorColumns()));
        if (source.hasChild()) { columns.addAll(Arrays.asList(source.getChild().getGeneratorColumns())); }
        return columns.toArray(new GeneratorColumn[0]);
    }

    public static Class<? extends RowGenerator> generatorClass(Table table)
    {
        String kind = Schema.getInstance().table(table.getName()).kind;
        if (kind.equals("static")) { return StaticRowGenerator.class; }
        if (kind.equals("entity")) { return EntityRowGenerator.class; }
        throw new IllegalArgumentException("Only entity and reference attribute kernels are supported: " + table);
    }

    public static RowGenerator create(Table table, Session session, long seed)
    {
        Class<? extends RowGenerator> type = generatorClass(table);
        if (type == StaticRowGenerator.class) { return new StaticRowGenerator(table, session, seed); }
        return new EntityRowGenerator(table, session, seed);
    }

    @Override public void consumeRemainingSeedsForRow()
    {
        for (GeneratorColumn column : budgetColumns) {
            RandomNumberStream stream = rng(column);
            if (stream.getSeedsUsed() > stream.getSeedsPerRow()) {
                throw new IllegalStateException("ODS_RNG_BUDGET: " + table + "/" + rowNumber + "/" + column +
                        ": " + stream.getSeedsUsed() + ">" + stream.getSeedsPerRow());
            }
        }
        super.consumeRemainingSeedsForRow();
    }

    @Override public void skipRowsUntilStartingRowNumber(long start)
    {
        skipRowsLong(start);
        lastRow = 0;
        history.clear();
    }

    @Override public final RowGeneratorResult generateRowAndChildRows(long number, Session ignored, RowGenerator parent, RowGenerator child)
    {
        if (table.keepsHistory(Table.Model.ODS) && lastRow != number - 1 && version(number) != 1) {
            long first = number - version(number) + 1;
            skipRowsLong(first);
            history.clear();
            for (long n = first; n < number; n++) {
                rowNumber = n;
                sourceSequence = n;
                generate(n);
                consumeRemainingSeedsForRow();
            }
        }
        rowNumber = number;
        sourceSequence = number;
        List<TableRow> rows = generate(number);
        lastRow = number;
        return new RowGeneratorResult(rows, true);
    }

    protected abstract List<TableRow> generate(long number);
    protected RandomNumberStream rng(GeneratorColumn column) { return getRandomNumberStream(column); }
    protected int integer(int low, int high, GeneratorColumn column) { return generateUniformRandomInt(low, high, rng(column)); }
    protected long key(long low, long high, GeneratorColumn column) { return generateUniformRandomKey(low, high, rng(column)); }
    protected void nulls(GeneratorColumn column) { nullTable = column.getTable(); nullBits = createNullBitMap(nullTable, rng(column)); }
    protected <T> T nullable(GeneratorColumn column, T value)
    {
        int bit = column.getGlobalColumnNumber() - column.getTable().getGeneratorColumns()[0].getGlobalColumnNumber();
        return bit >= 0 && bit < 64 && (nullBits & (1L << bit)) != 0 ? null : value;
    }
    protected long join(GeneratorColumn column, Table target, long dateOrKey)
    {
        if (target.getAlgorithmTable().keepsHistory()) {
            // One business-ID draw, as before; future dates still refer to the latest baseline version.
            long ordinal = key(1, session.getScaling().getIdCount(target.getAlgorithmTable()), column);
            return baselineSurrogateKey(ordinal, dateOrKey, target, session.getScaling());
        }
        return com.aliyun.odps.ivmark.util.JoinKeyUtils.generateJoinKey(column, rng(column), target, dateOrKey, session.getScaling());
    }

    /** The emitted baseline interval, inclusive at both ends; the last SF-tail slot is open-ended. */
    public static SlowlyChangingDimensionUtils.SlowlyChangingDimensionKey baselineScdKey(Table target, long physicalKey, Scaling scaling)
    {
        Table algorithm = target.getAlgorithmTable();
        long count = scaling.getRowCount(algorithm);
        if (!algorithm.keepsHistory() || physicalKey < 1 || physicalKey > count) {
            throw new IllegalArgumentException("ODS_BASELINE_SCD_KEY: " + target + "/" + physicalKey);
        }
        // STORE historically emits the S_STORE offset, not the STORE offset.
        Table dateTable = algorithm == Table.STORE ? Table.S_STORE : algorithm;
        SlowlyChangingDimensionUtils.SlowlyChangingDimensionKey interval = SlowlyChangingDimensionUtils.computeScdKey(dateTable, physicalKey);
        if (physicalKey != count || interval.getEndDate() < 0) { return interval; }
        return new SlowlyChangingDimensionUtils.SlowlyChangingDimensionKey(interval.getBusinessKey(), interval.getStartDate(), -1, interval.isNewBusinessKey());
    }

    /** Map a business ordinal to an existing version of that same business key, never to a neighbour. */
    public static long baselineSurrogateKey(long ordinal, long julianDate, Table target, Scaling scaling)
    {
        Table algorithm = target.getAlgorithmTable();
        if (!algorithm.keepsHistory() || ordinal < 1 || ordinal > scaling.getIdCount(algorithm)) {
            throw new IllegalArgumentException("ODS_BASELINE_SCD_ORDINAL: " + target + "/" + ordinal);
        }
        int slot = (int) ((ordinal - 1) % 3);
        long first = Math.addExact(Math.multiplyExact((ordinal - 1) / 3, 6), new int[] {1, 2, 4}[slot]);
        long last = Math.min(first + slot, scaling.getRowCount(algorithm));
        for (long physical = first; physical <= last; physical++) {
            SlowlyChangingDimensionUtils.SlowlyChangingDimensionKey interval = baselineScdKey(target, physical, scaling);
            if (julianDate >= interval.getStartDate() && (interval.getEndDate() < 0 || julianDate <= interval.getEndDate())) {
                return physical;
            }
        }
        // Missing/pre-existence dates must not be disguised as null identities or first-version joins.
        throw new IllegalArgumentException("ODS_BASELINE_SCD_DATE: " + target + "/" + ordinal + "/" + julianDate);
    }

    protected static Map<String, Object> fields(Object... pairs)
    {
        if (pairs.length % 2 != 0) { throw new IllegalArgumentException("字段和值必须成对"); }
        Map<String, Object> row = new LinkedHashMap<>();
        for (int i = 0; i < pairs.length; i += 2) { row.put((String) pairs[i], pairs[i + 1]); }
        return row;
    }
    protected static String yes(boolean value) { return value ? "Y" : "N"; }
    public static long version(long row) { return row < 1 ? 0 : new int[] {1, 1, 2, 1, 2, 3}[(int) ((row - 1) % 6)]; }
    public static String businessKey(Table target, long key)
    {
        if (key <= 0) { return null; }
        return makeBusinessKey(target.getAlgorithmTable().keepsHistory() ? key - version(key) + 1 : key);
    }
    protected static String date(long julian) { return julian < 0 ? null : Date.fromJulianDays(Math.toIntExact(julian)).toString(); }
    protected static String clock(long seconds)
    {
        return seconds < 0 ? null : String.format(Locale.ROOT, "%02d:%02d:%02d", seconds / 3600, seconds / 60 % 60, seconds % 60);
    }
    protected String mask()
    {
        if (nullTable == Table.S_ZIPG) { return SourceRow.nullMask(nullTable.name(), nullBits); }
        List<String> columns = new ArrayList<>();
        int first = nullTable.getGeneratorColumns()[0].getGlobalColumnNumber();
        for (GeneratorColumn column : nullTable.getGeneratorColumns()) {
            int bit = column.getGlobalColumnNumber() - first;
            if (bit >= 0 && bit < 64 && (nullBits & (1L << bit)) != 0) { columns.add(column.toString().toLowerCase(Locale.ROOT)); }
        }
        return JsonCodec.write(fields("version", "named-native-v3", "table", nullTable.name(), "bits", Long.toUnsignedString(nullBits),
                "first_column_number", first, "null_columns", columns));
    }
    protected SourceRow row(Table target, Map<String, Object> values)
    {
        if (Schema.getInstance().table(target.getName()).columns.stream().anyMatch(c -> c.audit)) {
            values.putAll(fields("gmt_create", "2003-03-31T23:59:59", "gmt_modified", "2003-03-31T23:59:59",
                    "batch_id", 0L, "source_sequence", sourceSequence, "op_type", "I", "source_null_mask", mask()));
        }
        return new SourceRow(target, values);
    }
    protected String snapshot(Table target, Map<String, Object> values, List<TableRow> output)
    {
        values.put("source_domain", algorithm.getName());
        String payload = Schema.getInstance().table(target.getName()).snapshotPayload(values);
        String hash = Schema.sha256(payload.getBytes(StandardCharsets.UTF_8));
        values.put("snapshot_id", hash);
        output.add(row(target, values));
        return hash;
    }
    protected void scd(Map<String, Object> values, String idColumn, GeneratorColumn flags)
    {
        SlowlyChangingDimensionUtils.SlowlyChangingDimensionKey key = baselineScdKey(algorithm, rowNumber, session.getScaling());
        newKey = key.isNewBusinessKey();
        if (newKey) { history.clear(); }
        changeFlags = (int) rng(flags).nextRandom();
        values.putAll(fields(idColumn, key.getBusinessKey(), "source_version", version(rowNumber),
                "effective_from_raw", date(key.getStartDate()), "source_valid_to_raw", date(key.getEndDate())));
    }
    @SuppressWarnings("unchecked")
    protected <T> T change(String field, T candidate)
    {
        T value = newKey || changeFlags % 2 == 0 ? candidate : (T) history.get(field);
        history.put(field, value);
        changeFlags >>= 1;
        return value;
    }
    protected <T> T fresh(String field, T value) { history.put(field, value); changeFlags >>= 1; return value; }
    protected void address(Map<String, Object> row, Address address)
    {
        row.putAll(fields("street_number", address.getStreetNumber(), "street_name", address.getStreetName(),
                "street_type", address.getStreetType(), "suite_number", address.getSuiteNumber(), "city", address.getCity(),
                "county", address.getCounty(), "state", address.getState(), "zip", String.format(Locale.ROOT, "%05d", address.getZip()),
                "country", address.getCountry(), "gmt_offset", address.getGmtOffset()));
    }
    protected Map<String, Object> lookup(Table target, long number)
    {
        if (number < 1 || number > session.getScaling().getRowCount(target)) { throw new IllegalArgumentException("原生 lookup 越界: " + target + "/" + number); }
        String key = target.name() + ":" + number;
        Map<String, Object> value = lookups.get(key);
        if (value != null) { return value; }
        Iterator<Results.TypedStep> iterator = Results.constructResults(target, number, number, session.withoutTable()).typedIterator(seed);
        for (TableRow row : iterator.next().result.getRowAndChildRows()) {
            if (row.getTargetTable().get() == target) { value = ((SourceRow) row).rawValues(); break; }
        }
        if (value == null) { throw new IllegalStateException("原生 lookup 缺行: " + key); }
        lookups.put(key, value);
        return value;
    }
}
