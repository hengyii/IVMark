// Copyright (c) 2026, Alibaba Cloud and its affiliates.
// SPDX-License-Identifier: Apache-2.0

package com.aliyun.odps.ivmark.metadata;

import com.aliyun.odps.ivmark.column.ColumnType;
import com.aliyun.odps.ivmark.column.ColumnType.Base;
import com.aliyun.odps.ivmark.column.ColumnTypes;
import org.testng.annotations.Test;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import static org.testng.Assert.*;

public class DdlGeneratorTest
{
    @Test public void columnTypePreservesConstructorContract()
    {
        Base[] bases = Arrays.copyOf(Base.values(), Base.values().length + 1);
        for (Base base : bases) {
            if (base == Base.VARCHAR || base == Base.DECIMAL) {
                assertThrows(IllegalStateException.class, () -> new ColumnType(base));
            }
            else {
                assertType(new ColumnType(base), base, null, null);
            }
            if (base == Base.DECIMAL) {
                assertThrows(IllegalStateException.class, () -> new ColumnType(base, 0));
            }
            else {
                assertType(new ColumnType(base, 0), base, 0, null);
            }
            assertType(new ColumnType(base, Integer.MIN_VALUE, Integer.MAX_VALUE), base, Integer.MIN_VALUE, Integer.MAX_VALUE);
        }
    }

    @Test public void columnTypeEqualityAndFactoriesPreserveValueSemantics()
    {
        assertType(ColumnTypes.INTEGER, Base.INTEGER, null, null);
        assertType(ColumnTypes.IDENTIFIER, Base.IDENTIFIER, null, null);
        assertType(ColumnTypes.DATE, Base.DATE, null, null);
        assertType(ColumnTypes.TIME, Base.TIME, null, null);
        assertType(ColumnTypes.varchar(22), Base.VARCHAR, 22, null);
        assertType(ColumnTypes.character(0), Base.CHAR, 0, null);
        ColumnType decimal = ColumnTypes.decimal(18, 2);
        assertType(decimal, Base.DECIMAL, 18, 2);
        assertEquals(decimal, new ColumnType(Base.DECIMAL, 18, 2));
        assertNotEquals(decimal, new ColumnType(Base.DECIMAL, 18, 0));
        assertNotEquals(decimal, new ColumnType(Base.DECIMAL, 17, 2));
        assertNotEquals(decimal, new ColumnType(Base.VARCHAR, 18, 2));
        assertNotEquals(new ColumnType(Base.CHAR, 0, 0), new ColumnType(Base.CHAR, 0));
        assertNotEquals(decimal, new ColumnType(Base.DECIMAL, 18, 2) {});
        assertFalse(decimal.equals(null));
    }

    private static void assertType(ColumnType type, Base base, Integer precision, Integer scale)
    {
        assertSame(type.getBase(), base);
        assertEquals(type.getPrecision(), Optional.ofNullable(precision));
        assertEquals(type.getScale(), Optional.ofNullable(scale));
        assertEquals(type.hashCode(), Objects.hash(base, Optional.ofNullable(precision), Optional.ofNullable(scale)));
    }

    @Test public void allSourceTablesPreserveColumnsTypesNullabilityAndKeys()
    {
        Schema schema = new Schema();
        assertEquals(schema.tables().size(), 36);
        for (Schema.Spec spec : schema.tables().values()) {
            Table table = Table.getTable(spec.name, Table.Model.ODS);
            assertEquals(DdlGenerator.generateDropSQL(table), "DROP TABLE IF EXISTS " + spec.name);
            String sql = DdlGenerator.generateCreateSQL(table);
            assertTrue(sql.startsWith("CREATE TABLE " + spec.name + "\n"));
            assertTrue(sql.contains("PRIMARY KEY (" + String.join(", ", spec.primaryKey) + ")"));
            assertEquals(DdlGenerator.getPrimaryKeys(table), spec.primaryKey);
            for (Schema.Column column : spec.columns) {
                String line = Arrays.stream(sql.split("\n")).map(String::trim)
                        .filter(value -> value.startsWith(column.name + " ")).findFirst().orElseThrow(() -> new AssertionError(column.name));
                assertTrue(line.contains(column.type), spec.name + "/" + column.name);
                assertEquals(line.contains("NOT NULL"), !column.nullable, spec.name + "/" + column.name);
            }
            assertEquals(Arrays.stream(sql.split("\n")).filter(line -> line.startsWith("  ")).count(), (long) spec.columns.size());
            assertFalse(sql.contains("TBLPROPERTIES"));
            assertTrue(DdlGenerator.generateCreateSQL("test_", table).startsWith("CREATE TABLE test_" + spec.name));
        }
    }

    @Test public void compositeSourceKeysAreNotStandardWarehouseKeys()
    {
        assertEquals(DdlGenerator.getPrimaryKeys(Table.S_PURCHASE_LINEITEM), Arrays.asList("plin_purchase_id", "plin_line_number"));
        assertTrue(DdlGenerator.generateCreateSQL(Table.S_PURCHASE_LINEITEM).contains("DECIMAL(18,2)"));
        assertEquals(DdlGenerator.getPrimaryKeys(Table.S_INVENTORY), new Schema().table("s_inventory").primaryKey);
        try { DdlGenerator.generateCreateSQL(Table.ITEM); fail("Standard algorithm descriptor must not be an output table"); }
        catch (IllegalArgumentException expected) { assertNotNull(expected.getMessage()); }
    }

    @Test public void minimalSchemaKeepsExecutableContractOnly()
    {
        Schema schema = new Schema(); Map<String, Object> registry = schema.registry();
        assertEquals(registry.get("schema_version"), "ods_v2.0");
        assertEquals(registry.get("generation_version"), "native-row-v4");
        for (String key : Arrays.asList("projection_version", "provenance", "diagnostics", "contract")) { assertFalse(registry.containsKey(key), key); }
        assertFalse(((List<?>) registry.get("foreign_keys")).isEmpty());
        assertFalse(Schema.object(registry.get("temporal_reference_roles")).isEmpty());
        for (Object table : Schema.object(registry.get("tables")).values()) {
            for (Object column : (List<?>) Schema.object(table).get("columns")) { minimalColumn(Schema.object(column)); }
        }
        for (Object columns : Schema.object(registry.get("column_sets")).values()) {
            for (Object column : (List<?>) columns) { minimalColumn(Schema.object(column)); }
        }
        long dateRoles = schema.tables().values().stream().flatMap(spec -> spec.columns.stream()).filter(c -> "date".equals(c.generationRole)).count();
        assertTrue(dateRoles > 0, "Date generation roles must survive provenance removal");
        assertEquals(schema.table("s_purchase").columns.stream().filter(c -> c.name.equals("purc_purchase_date")).findFirst().get().generationRole, "date");
    }
    @Test public void sharedKeysUnicodeAndSnapshotPayloadRemainStrict()
    {
        Schema schema = new Schema(); Schema.Spec purchase = schema.table("s_purchase");
        assertEquals(purchase.rowKey(java.util.Collections.singletonMap("purc_purchase_id", 7)), "[7]");
        for (Object value : Arrays.asList(true, "7", 7.0, new java.math.BigDecimal("7.0"))) {
            rejects(() -> purchase.rowKey(java.util.Collections.singletonMap("purc_purchase_id", value)));
        }
        Schema.Spec item = schema.table("s_item"); Map<String, Object> key = new java.util.LinkedHashMap<>();
        key.put("item_item_id", "中|文\"\\\n"); key.put("source_version", 2L);
        assertEquals(item.rowKey(key), "[\"中|文\\\"\\\\\\n\",2]"); key.put("item_item_id", "\uD800"); rejects(() -> item.rowKey(key));
        Schema.Column decimal = schema.table("s_purchase_lineitem").columns.stream().filter(c -> c.name.equals("wholesale_cost")).findFirst().get();
        assertEquals(decimal.normalize(new com.aliyun.odps.ivmark.type.Decimal(9007199254740993L, 2)), "90071992547409.93");
        rejects(() -> decimal.normalize(1.2)); rejects(() -> decimal.normalize("1.001"));
        Schema.Spec category = schema.table("s_category"); Map<String, Object> payload = new java.util.LinkedHashMap<>();
        payload.put("category_id", 1L); payload.put("category_name", null); payload.put("source_domain", "item");
        String nullValue = category.snapshotPayload(payload); payload.put("category_name", ""); assertNotEquals(category.snapshotPayload(payload), nullValue);
        payload.remove("category_name"); rejects(() -> category.snapshotPayload(payload));
    }
    @Test public void sharedJsonControlParsingRejectsAmbiguousOrMalformedInputs()
    {
        for (String bad : Arrays.asList("{\"a\":1,\"a\":2}", "[1,]", "01", "1.", "1e", "true false", "\"\\u+001\"", "\"\\u１２３４\"", "\"\\uD800\"", "\"\\uDC00\"", "١")) {
            rejects(() -> com.aliyun.odps.ivmark.util.JsonCodec.read(bad));
        }
        String supplementary = new String(Character.toChars(0x20000));
        assertEquals(com.aliyun.odps.ivmark.util.JsonCodec.read("\"\\uD840\\uDC00\""), supplementary);
        assertEquals(com.aliyun.odps.ivmark.util.JsonCodec.read(com.aliyun.odps.ivmark.util.JsonCodec.write(supplementary)), supplementary);
        rejects(() -> com.aliyun.odps.ivmark.util.JsonCodec.write("\uD800"));
    }
    private static void rejects(Runnable action)
    {
        try { action.run(); fail("Expected shared-contract rejection"); }
        catch (IllegalArgumentException expected) { assertNotNull(expected.getMessage()); }
    }
    private static void minimalColumn(Map<String, Object> column)
    {
        for (String retired : Arrays.asList("source", "note", "official_type")) { assertFalse(column.containsKey(retired), retired); }
        if (column.containsKey("generation_role")) { assertEquals(column.get("generation_role"), "date"); }
    }
}
