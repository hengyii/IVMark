// Copyright (c) 2026, Alibaba Cloud and its affiliates.
// SPDX-License-Identifier: Apache-2.0

package com.aliyun.odps.ivmark;

import com.aliyun.odps.ivmark.engine.Results;
import com.aliyun.odps.ivmark.engine.Session;
import com.aliyun.odps.ivmark.metadata.Schema;
import com.aliyun.odps.ivmark.metadata.Scaling;
import com.aliyun.odps.ivmark.metadata.Table;
import com.aliyun.odps.ivmark.row.SourceRow;
import com.aliyun.odps.ivmark.row.TableRow;
import com.aliyun.odps.ivmark.row.generator.AbstractTableRowGenerator;
import com.aliyun.odps.ivmark.util.BusinessKeyGenerator;
import com.aliyun.odps.ivmark.util.JsonCodec;
import com.aliyun.odps.ivmark.util.SlowlyChangingDimensionUtils;
import com.aliyun.odps.ivmark.util.TemporalValidator;
import org.testng.annotations.Test;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.*;
import static com.aliyun.odps.ivmark.delta.DeltaConfig.map;
import static org.testng.Assert.*;

/** Shared attribute-history and wire contracts, not native-route or official TPC-DS parity. */
public class BaselineTemporalTest
{
    private static final Table[] DIMENSIONS = {Table.ITEM, Table.STORE, Table.CALL_CENTER, Table.WEB_PAGE, Table.WEB_SITE};
    private static final long FIRST = 2452641L;
    private static long base(long physical) { return physical - new int[] {0, 0, 1, 0, 1, 2}[(int) ((physical - 1) % 6)]; }
    private static long ordinal(long physical) { long first = base(physical); return first / 6 * 3 + (first % 6 == 1 ? 1 : first % 6 == 2 ? 2 : 3); }
    private static String iso(long day) { return day < 0 ? null : LocalDate.ofEpochDay(day - 2440588L).toString(); }
    private static int offset(Table table)
    {
        switch (table.getAlgorithmTable()) {
            case ITEM: return 66; case STORE: return 294; case CALL_CENTER: return 0; case WEB_PAGE: return 120; case WEB_SITE: return 138;
            default: throw new IllegalArgumentException(table.toString());
        }
    }
    private static long[] interval(Table table, long physical, long count)
    {
        int slot = (int) ((physical - 1) % 6); long end = new int[] {-1, 44, -1, 29, 58, -1}[slot];
        return new long[] {FIRST - offset(table) + new int[] {0, 0, 45, 0, 30, 59}[slot], physical == count || end < 0 ? -1 : FIRST - offset(table) + end};
    }
    private static long expectedKey(Table table, long ordinal, long day, Scaling scaling)
    {
        long first = (ordinal - 1) / 3 * 6 + new int[] {1, 2, 4}[(int) ((ordinal - 1) % 3)]; long count = scaling.getRowCount(table.getAlgorithmTable());
        long last = Math.min(first + (ordinal - 1) % 3, count);
        if (ordinal < 1 || first > count || day < interval(table, first, count)[0]) { throw new IllegalArgumentException("No attribute version"); }
        for (long key = first; key <= last; key++) { long[] range = interval(table, key, count); if (day >= range[0] && (range[1] < 0 || day <= range[1])) { return key; } }
        throw new AssertionError("Attribute history gap");
    }
    private static void scdRejects(Runnable action)
    {
        try { action.run(); fail("Expected SCD rejection"); } catch (IllegalArgumentException expected) { assertTrue(expected.getMessage().startsWith("ODS_BASELINE_SCD_")); }
    }
    private static SourceRow entity(Table table, long number, Session session)
    {
        for (TableRow row : Results.constructResults(table, number, number, session).typedIterator(42).next().result.getRowAndChildRows()) {
            if (row.getTargetTable().get() == table) { return (SourceRow) row; }
        }
        throw new AssertionError("Missing attribute row");
    }
    @Test public void allFiveAttributeHistoriesAndBoundaryDaysMatchIntervals()
    {
        for (int scale : new int[] {1, 10, 100, 300, 1000}) {
            Session session = Session.getDefaultSession().withScale(scale).withModel(Table.Model.ODS); Scaling scaling = session.getScaling();
            for (Table dimension : DIMENSIONS) {
                Table source = Table.getTable("s_" + dimension.getName(), Table.Model.ODS); long count = scaling.getRowCount(dimension); Set<Long> physicals = new TreeSet<>();
                for (long n = 1; n <= 6; n++) { physicals.add(n); } for (long n = Math.max(1, count - 5); n <= count; n++) { physicals.add(n); }
                for (long physical : physicals) {
                    long[] expected = interval(dimension, physical, count);
                    SlowlyChangingDimensionUtils.SlowlyChangingDimensionKey actual = AbstractTableRowGenerator.baselineScdKey(dimension, physical, scaling);
                    assertEquals(actual.getStartDate(), expected[0]); assertEquals(actual.getEndDate(), expected[1]);
                    assertEquals(actual.getBusinessKey(), BusinessKeyGenerator.makeBusinessKey(base(physical))); assertEquals(actual.isNewBusinessKey(), physical == base(physical));
                    assertEquals(AbstractTableRowGenerator.baselineScdKey(source, physical, scaling).getStartDate(), expected[0]);
                    Map<String, Object> row = entity(source, physical, session).values(); String id = Schema.getInstance().table(source.getName()).businessKey.get(0);
                    assertEquals(row.get(id), actual.getBusinessKey()); assertEquals(row.get("source_version"), physical - base(physical) + 1);
                    assertEquals(row.get("effective_from_raw"), iso(expected[0])); assertEquals(row.get("source_valid_to_raw"), iso(expected[1]));
                    long first = interval(dimension, base(physical), count)[0], end = expected[1] < 0 ? FIRST + 200 : expected[1] + 1;
                    for (long day = expected[0] - 1; day <= end; day++) {
                        final long at = day;
                        if (day < first) { scdRejects(() -> AbstractTableRowGenerator.baselineSurrogateKey(ordinal(physical), at, dimension, scaling)); }
                        else { long key = AbstractTableRowGenerator.baselineSurrogateKey(ordinal(physical), day, source, scaling); assertEquals(key, expectedKey(dimension, ordinal(physical), day, scaling)); assertEquals(base(key), base(physical)); assertTrue(key <= count); }
                    }
                }
                scdRejects(() -> AbstractTableRowGenerator.baselineScdKey(dimension, count + 1, scaling));
                scdRejects(() -> AbstractTableRowGenerator.baselineSurrogateKey(0, FIRST, dimension, scaling));
                scdRejects(() -> AbstractTableRowGenerator.baselineSurrogateKey(scaling.getIdCount(dimension) + 1, FIRST, dimension, scaling));
                scdRejects(() -> AbstractTableRowGenerator.baselineSurrogateKey(1, -1, dimension, scaling));
            }
        }
    }
    @Test public void everyPartialTailIsOpenWithoutCrossBusinessClamping()
    {
        for (Table table : DIMENSIONS) {
            for (long count = 1; count <= 6; count++) {
                final long length = count; Scaling scaling = new Scaling(1, Table.Model.ODS) { @Override public long getRowCount(Table ignored) { return length; } };
                long last = ordinal(count);
                for (long day = FIRST - offset(table); day <= FIRST + 200; day++) {
                    long key = AbstractTableRowGenerator.baselineSurrogateKey(last, day, table, scaling); assertEquals(key, expectedKey(table, last, day, scaling)); assertEquals(base(key), base(count)); assertTrue(key <= count);
                }
                assertEquals(AbstractTableRowGenerator.baselineScdKey(table, count, scaling).getEndDate(), -1L);
                scdRejects(() -> AbstractTableRowGenerator.baselineSurrogateKey(last + 1, FIRST, table, scaling));
            }
        }
        Scaling sf10 = new Scaling(10, Table.Model.ODS); assertEquals(sf10.getRowCount(Table.WEB_PAGE), 200L);
        assertEquals(AbstractTableRowGenerator.baselineSurrogateKey(101, FIRST + 200, Table.WEB_PAGE, sf10), 200L);
        assertTrue(SlowlyChangingDimensionUtils.computeScdKey(Table.WEB_PAGE, 200).getEndDate() > 0);
        assertEquals(SlowlyChangingDimensionUtils.matchSurrogateKey(2, FIRST, Table.ITEM, sf10), 2L);
        assertEquals(AbstractTableRowGenerator.baselineSurrogateKey(2, FIRST, Table.ITEM, sf10), 3L);
    }
    private static Map<String, List<Map<String, Object>>> temporalSample()
    {
        Map<String, List<Map<String, Object>>> state = new LinkedHashMap<>(); for (String table : Schema.getInstance().tables().keySet()) { state.put(table, new ArrayList<>()); }
        state.get("s_item").add(map("item_item_id", "ITEM1", "source_version", 1L, "effective_from_raw", "2003-01-01", "source_valid_to_raw", "2003-03-31", "op_type", "I"));
        state.get("s_item").add(map("item_item_id", "ITEM1", "source_version", 2L, "effective_from_raw", "2003-03-20T00:00:00", "source_valid_to_raw", null, "op_type", "U"));
        state.get("s_purchase").add(map("purc_purchase_id", 1L, "purc_purchase_date", "2003-03-19", "purc_purchase_time", 3600L));
        state.get("s_purchase_lineitem").add(map("plin_purchase_id", 1L, "plin_line_number", 1L, "plin_item_id", "ITEM1", "source_item_version", 1L));
        state.get("s_store_returns").add(map("sret_purchase_id", "1", "sret_line_number", 1L, "sret_item_id", "ITEM1", "source_item_version", 1L, "sret_return_date", "2003-03-25")); return state;
    }
    private static Map<String, Object> report(Map<String, List<Map<String, Object>>> state) { return new TemporalValidator(Schema.getInstance()).temporalReport(state); }
    private static boolean evidence(Map<String, Object> report, String status) { return ((List<?>) report.get("evidence")).stream().anyMatch(e -> status.equals(Schema.object(e).get("status"))); }
    private static void safe(Map<String, List<Map<String, Object>>> state)
    {
        String before = JsonCodec.write(state); Map<String, Object> report = report(state); assertEquals(report.get("status"), "NO_OBSERVED_RISK_IN_SAMPLE", JsonCodec.write(report));
        assertEquals(report.get("source_rows_changed"), false); assertEquals(report.get("full_temporal_equivalence_verified"), false); assertEquals(JsonCodec.write(state), before);
    }
    private static void rejects(Runnable action)
    {
        try { action.run(); fail("Expected rejection"); } catch (IllegalArgumentException | IllegalStateException expected) { assertNotNull(expected.getMessage()); }
    }
    @Test public void temporalRefundKeepsSaleVersionAndRejectsCorruption()
    {
        Map<String, List<Map<String, Object>>> state = temporalSample(); safe(state); state.get("s_store_returns").get(0).put("sret_purchase_id", "0001"); safe(state);
        state.get("s_store_returns").get(0).put("source_item_version", 2L); Map<String, Object> report = report(state); assertEquals(report.get("interval_risks"), 1L);
        assertTrue(evidence(report, "ORIGINAL_SALE_BINDING_MISMATCH")); Map<String, Object> proof = Schema.object(((List<?>) report.get("evidence")).get(0));
        assertEquals(proof.get("role"), "SALE_LINE"); assertEquals(proof.get("original_source_version"), 1L); assertEquals(proof.get("validation_date"), "2003-03-19T01:00");
    }
    @Test public void temporalTombstoneClosesPriorWithoutInvalidatingHistoricalSale()
    {
        Map<String, List<Map<String, Object>>> state = temporalSample(); state.get("s_item").get(1).put("op_type", "D"); safe(state);
        state.get("s_store_returns").clear(); state.get("s_purchase").get(0).put("purc_purchase_date", "2003-03-25"); Map<String, Object> report = report(state);
        assertTrue(evidence(report, "OUTSIDE_SELECTED_INTERVAL")); Map<String, Object> proof = Schema.object(((List<?>) report.get("evidence")).get(0));
        assertEquals(proof.get("effective_end_exclusive"), "2003-03-20T00:00"); assertEquals(proof.get("as_of_candidates"), 0L);
        state.get("s_purchase_lineitem").get(0).put("source_item_version", 2L); assertTrue(evidence(report(state), "SELECTED_TOMBSTONE"));
    }
    @Test public void temporalExactTimestampAndDateOnlyEnds()
    {
        Map<String, List<Map<String, Object>>> state = temporalSample(); state.get("s_store_returns").clear(); state.get("s_item").remove(1);
        Map<String, Object> item = state.get("s_item").get(0), head = state.get("s_purchase").get(0); item.put("source_valid_to_raw", "2003-03-20T12:00:00");
        head.put("purc_purchase_date", "2003-03-20"); head.put("purc_purchase_time", 43199L); safe(state); head.put("purc_purchase_time", 43200L); assertEquals(report(state).get("interval_risks"), 1L);
        item.put("source_valid_to_raw", "2003-03-20"); head.put("purc_purchase_time", 86399L); safe(state); head.put("purc_purchase_date", "2003-03-21"); head.put("purc_purchase_time", 0L);
        assertEquals(report(state).get("interval_risks"), 1L); item.put("effective_from_raw", "2003-03-21T01:00:00"); item.put("source_valid_to_raw", null);
        assertEquals(report(state).get("interval_risks"), 1L); head.put("purc_purchase_time", 3600L); safe(state);
    }
    @Test public void temporalUnknownDatesAndMissingDependenciesAreDistinct()
    {
        Map<String, List<Map<String, Object>>> state = temporalSample(); state.get("s_store_returns").clear(); state.get("s_purchase").get(0).put("purc_purchase_date", null);
        Map<String, Object> report = report(state); assertEquals(report.get("unknown_dates"), 1L); assertEquals(report.get("missing_versions"), 0L); assertEquals(report.get("status"), "INCOMPLETE_DATES");
        state.get("s_item").clear(); report = report(state); assertEquals(report.get("unknown_dates"), 1L); assertEquals(report.get("missing_versions"), 1L);
        state.get("s_purchase").get(0).put("purc_purchase_date", "2003-03-19"); report = report(state); assertEquals(report.get("unknown_dates"), 0L); assertEquals(report.get("missing_versions"), 1L); assertEquals(report.get("status"), "INCOMPLETE_DEPENDENCIES");
        state = temporalSample(); state.get("s_purchase_lineitem").clear(); report = report(state); assertEquals(report.get("missing_versions"), 0L); assertEquals(report.get("missing_original_sales"), 1L); assertTrue(evidence(report, "MISSING_ORIGINAL_SALE"));
    }
    @Test public void temporalSameDayVersionsRejectedAndCandidatesUnique()
    {
        Map<String, List<Map<String, Object>>> state = temporalSample(); state.get("s_item").add(new LinkedHashMap<>(state.get("s_item").get(0))); safe(state);
        state.get("s_store_returns").get(0).put("source_item_version", 2L); Map<String, Object> proof = Schema.object(((List<?>) report(state).get("evidence")).get(0)); assertEquals(proof.get("as_of_candidates"), 1L);
        state.get("s_item").get(1).put("effective_from_raw", "2003-01-01T12:00:00"); rejects(() -> report(state));
    }
    @Test public void temporalEvidenceCapAndReturnChronology()
    {
        Map<String, List<Map<String, Object>>> state = temporalSample(); state.get("s_store_returns").get(0).put("sret_return_date", "2003-03-18"); assertTrue(evidence(report(state), "RETURN_BEFORE_SALE"));
        state.get("s_store_returns").clear(); state.get("s_purchase_lineitem").clear();
        for (long line = 1; line <= 110; line++) { state.get("s_purchase_lineitem").add(map("plin_purchase_id", 1L, "plin_line_number", line, "plin_item_id", "MISSING", "source_item_version", 1L)); }
        String before = JsonCodec.write(state); Map<String, Object> report = report(state); assertEquals(report.get("missing_versions"), 110L); assertEquals(((List<?>) report.get("evidence")).size(), 100);
        assertEquals(report.get("evidence_limit"), 100L); assertEquals(JsonCodec.write(state), before);
    }
    @Test public void temporalUnclassifiedVersionedRelationsFailClosed()
    {
        Schema schema = new Schema(); Schema.object(Schema.object(schema.registry().get("temporal_reference_roles")).get("s_inventory")).remove("invn_item_id");
        rejects(() -> new TemporalValidator(schema).temporalReport(Collections.emptyMap())); assertEquals(Schema.foreignKeys(Schema.getInstance()).size(), 127);
    }
    private static Schema.Column field(String table, String name) { return Schema.getInstance().table(table).columns.stream().filter(c -> c.name.equals(name)).findFirst().get(); }
    @Test public void stringWireIsUnambiguousEscapedUtf8AndRejectsInvalidUnicode()
    {
        Schema.Column text = Schema.getInstance().table("s_warehouse").columns.stream().filter(c -> c.type.equals("STRING") && c.nullable).findFirst().get();
        String[][] examples = {{"", ""}, {"-", "-"}, {"NULL", "NULL"}, {"x", "x"}, {"中文", "中文"}, {"\\N", "\\\\N"},
                {"\t\n\r\\'\"|中文\uD840\uDC00\uD83D\uDE00e\u0301", "\\t\\n\\r\\\\'\"\\p中文\uD840\uDC00\uD83D\uDE00e\u0301"}};
        for (String[] example : examples) {
            assertEquals(SourceRow.encodeField(text, example[0]), example[1]);
            assertEquals(com.aliyun.odps.ivmark.util.DatCodecTest.decodeCell(example[1]), example[0]);
        }
        for (String bad : Arrays.asList("\uD800", "\uDC00", "\uD800x", "\u0000", "\u007f", "\u0085")) { rejects(() -> SourceRow.encodeField(text, bad)); }
        rejects(() -> SourceRow.encodeField(text, 1L));
        for (Schema.Spec spec : Schema.getInstance().tables().values()) { for (Schema.Column column : spec.columns) { if (column.nullable) { assertEquals(SourceRow.encodeField(column, null), "\\N"); } } }
    }
    @Test public void exactNumericWireNeverUsesFloatingPoint()
    {
        Schema.Column integer = field("s_purchase", "purc_purchase_id"), decimal = field("s_purchase_lineitem", "wholesale_cost");
        for (long value : new long[] {Long.MIN_VALUE, -1, 0, 1, 9007199254740993L, Long.MAX_VALUE}) { assertEquals(SourceRow.encodeField(integer, value), Long.toString(value)); }
        for (String value : Arrays.asList("-9999999999999999.99", "0.00", "9999999999999999.99")) { assertEquals(SourceRow.encodeField(decimal, value), value); }
        assertEquals(SourceRow.encodeField(decimal, new BigDecimal("1E+2")), "100.00"); assertEquals(SourceRow.encodeField(decimal, "-0.00"), "0.00"); assertEquals(SourceRow.encodeField(decimal, "+001.2"), "1.20");
        rejects(() -> SourceRow.encodeField(integer, "1")); rejects(() -> SourceRow.encodeField(integer, 1.0)); rejects(() -> SourceRow.encodeField(decimal, 1.2)); rejects(() -> SourceRow.encodeField(decimal, "1.001"));
    }
    @Test public void namedMasksPreservePaddingAndIndependentZipDomain()
    {
        Map<String, Object> padding = Schema.object(JsonCodec.read(SourceRow.nullMask("WAREHOUSE", 1L << 30))); assertEquals(padding.get("bits"), "1073741824"); assertEquals(padding.get("null_columns"), Collections.emptyList());
        Map<String, Object> zip = Schema.object(JsonCodec.read(SourceRow.nullMask("S_ZIPG", 0)));
        assertEquals(zip, map("version", "named-native-v3", "table", "S_ZIPG", "bits", "0", "first_column_number", 0L, "null_columns", Collections.emptyList()));
        rejects(() -> SourceRow.nullMask("S_ZIPG", 1)); rejects(() -> SourceRow.nullMask("S_ZIPG", Long.MIN_VALUE)); rejects(() -> SourceRow.nullMask("S_ZIP_TO_GMT", 0));
        rejects(() -> SourceRow.nullMask("WAREHOUSE", 1)); rejects(() -> SourceRow.nullMask("WAREHOUSE", Long.MIN_VALUE));
        for (Table dimension : DIMENSIONS) { String wire = SourceRow.nullMask(dimension.name(), 0); Map<String, Object> mask = Schema.object(JsonCodec.read(wire)); assertEquals(mask.get("version"), "named-native-v3"); assertEquals(mask.get("bits"), "0"); }
    }
}
