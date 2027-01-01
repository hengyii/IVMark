// Copyright (c) 2026, Alibaba Cloud and its affiliates.
// SPDX-License-Identifier: Apache-2.0

package com.aliyun.odps.ivmark;

import com.aliyun.odps.ivmark.engine.DataGenerator;
import com.aliyun.odps.ivmark.engine.Session;
import com.aliyun.odps.ivmark.engine.direct.DirectDataGenerator;
import com.aliyun.odps.ivmark.engine.direct.DirectDataGeneratorTest;
import com.aliyun.odps.ivmark.metadata.Schema;
import com.aliyun.odps.ivmark.metadata.Table;
import org.testng.annotations.Test;
import java.io.*;
import java.util.*;
import static org.testng.Assert.*;

public class RetiredFeatureGateTest
{
    private static final String ROOT = "com.aliyun.odps.ivmark.";
    @Test public void retiredClassesAndLineageResourceAreAbsent() throws Exception
    {
        ClassLoader loader = DataGenerator.class.getClassLoader();
        List<String> names = new ArrayList<>(Arrays.asList("Driver", "GeneratorCli", "cli.Options", "ods.OdsProjection", "ods.OdsLineage", "metadata.Lineage",
                "engine.ClosedSampleGenerator", "engine.FullDataStream", "engine.TableDataStream", "engine.StdoutGenerator", "engine.TableGenerator", "row.generator.OrderRowGenerator", "delta.DeltaGenerator", "delta.DeltaState",
                "delta.EntityDeltaGenerator", "delta.OrderDeltaGenerator", "delta.DeltaRowGenerator", "delta.ReplayGenerator", "delta.WindowDeltaStream",
                "delta.OrderSelectionStream", "delta.PermutationTargetSelector", "delta.BaseDataScanner", "delta.DeltaStdoutGenerator", "delta.SalesDeltaGenerator", "delta.InventoryDeltaGenerator"));
        for (String table : Arrays.asList("CallCenter", "CatalogPage", "CatalogReturns", "CatalogSales", "CustomerAddress", "CustomerDemographics", "Customer", "DateDim",
                "DbgenVersion", "HouseholdDemographics", "IncomeBand", "Inventory", "Item", "Promotion", "Reason", "ShipMode", "Store", "StoreReturns", "StoreSales", "TimeDim", "Warehouse", "WebPage", "WebReturns", "WebSales", "WebSite")) {
            names.add("row.generator." + table + "RowGenerator"); names.add("row." + table + "Row");
        }
        for (String prefix : Arrays.asList(ROOT, "com.aliyun.odps.tpcds.")) {
            for (String name : names) {
                try { Class.forName(prefix + name, false, loader); fail("Retired implementation remains loadable: " + prefix + name); }
                catch (ClassNotFoundException expected) { }
            }
        }
        assertNull(loader.getResource("ods/lineage.json")); assertNotNull(loader.getResource("ods/schema.json")); assertNotNull(DataGenerator.class.getMethod("main", String[].class));
        assertEquals(DataGenerator.class.getConstructors().length, 0, "Native instance API must not remain public");
    }
    @Test public void onlyDirectSourceTablesAreExecutableAndAlgorithmDescriptorsRemainInternal()
    {
        Schema schema = Schema.getInstance();
        assertEquals(new HashSet<>(Table.getTables(Table.Model.ODS)), new HashSet<>(schema.tables().keySet().stream()
                .map(name -> Table.getTable(name, Table.Model.ODS)).collect(java.util.stream.Collectors.toList())));
        for (String table : schema.tables().keySet()) {
            StringWriter out = new StringWriter(), err = new StringWriter();
            new DirectDataGenerator(DirectDataGeneratorTest.request(DirectDataGeneratorTest.config(12, 42), "history", table, 0, 1, 0)).write(new PrintWriter(out), new PrintWriter(err));
            Map<String, Object> receipt = Schema.object(com.aliyun.odps.ivmark.util.JsonCodec.read(err.toString()));
            assertEquals(receipt.get("complete"), true); assertEquals(receipt.get("framing"), "none");
            String[] lines = out.toString().split("\n");
            for (String line : lines) {
                if (line.isEmpty()) { continue; }
                assertEquals(com.aliyun.odps.ivmark.util.DatCodecTest.cells(line).length, schema.table(table).columns.size(), table);
            }
            assertFalse(out.toString().contains("\nC|"), table);
        }
        assertTrue(Session.getDefaultSession().getScaling().getRowCount(Table.ITEM) > 0); assertEquals(Table.S_STORE.getScdDateOffset(), 49);
        for (long scale : DataGenerator.DEFINED_SCALES) { assertTrue(DataGenerator.definedScale(scale)); }
        assertFalse(DataGenerator.definedScale(2)); assertFalse(DataGenerator.definedScale(Double.NaN));
    }
    @Test public void retiredCliRequestsFailWithoutOutput() throws Exception
    {
        PrintStream oldOut = System.out, oldErr = System.err;
        try {
            for (String[] args : new String[][] {{"ddl", "--table", "item"}, {"--stdout", "--table", "store_sales"}, {"--delta", "--stdout", "--table", "store_sales"},
                    {"--ods-lineage"}, {"ddl", "--table", "dbgen_version"}, {"history", "--group", "item"}, {"history", "--limit", "1"}, {"history", "--model", "native"}}) {
                ByteArrayOutputStream out = new ByteArrayOutputStream(), err = new ByteArrayOutputStream(); System.setOut(new PrintStream(out, true, "UTF-8")); System.setErr(new PrintStream(err, true, "UTF-8"));
                assertNotEquals(CliTestSupport.commandLine().execute(args), 0, Arrays.toString(args)); assertEquals(out.size(), 0); assertFalse(err.toString("UTF-8").contains("\"complete\":true"));
            }
        }
        finally { System.setOut(oldOut); System.setErr(oldErr); }
    }
    @Test public void directHistoryStillSupportsNonzeroInsertAndUpdate()
    {
        for (long seed : new long[] {42, 43}) {
            Map<String, Object> cfg = DirectDataGeneratorTest.config(24, seed);
            for (String table : Arrays.asList("s_warehouse", "s_item")) {
                StringWriter out = new StringWriter(), err = new StringWriter();
                new DirectDataGenerator(DirectDataGeneratorTest.request(cfg, "delta", table, 1, 1, 0)).write(new PrintWriter(out), new PrintWriter(err));
                assertTrue(out.toString().startsWith("I|") || out.toString().startsWith("U|")); assertTrue(err.toString().contains("\"complete\":true"));
                if (table.equals("s_warehouse")) { assertTrue(out.toString().contains("\nU|")); } else { assertFalse(out.toString().contains("\nU|"), "SCD updates append versions"); }
            }
        }
    }
}
