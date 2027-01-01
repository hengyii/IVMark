// Copyright (c) 2026, Alibaba Cloud and its affiliates.
// SPDX-License-Identifier: Apache-2.0

package com.aliyun.odps.ivmark;

import com.aliyun.odps.ivmark.metadata.Schema;
import org.testng.annotations.Test;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.util.ArrayList;
import java.util.List;
import static org.testng.Assert.*;

/** Source DDL stdout is a caller-facing protocol, not standard TPC-DS DDL. */
public class DdlCliTest
{
    private static String run(String... args) throws Exception
    {
        PrintStream original = System.out;
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try {
            System.setOut(new PrintStream(buffer, true, "UTF-8"));
            assertEquals(CliTestSupport.commandLine().execute(args), 0, String.join(" ", args));
            return buffer.toString("UTF-8");
        }
        finally { System.setOut(original); }
    }
    private static List<String> statements(String text)
    {
        List<String> result = new ArrayList<>();
        for (String part : text.split(";")) { if (!part.trim().isEmpty()) { result.add(part.trim()); } }
        return result;
    }
    @Test public void singleTableEmitsDropThenCreate() throws Exception
    {
        List<String> sql = statements(run("ddl", "-t", "s_purchase_lineitem"));
        assertEquals(sql.size(), 2);
        assertEquals(sql.get(0), "DROP TABLE IF EXISTS s_purchase_lineitem");
        assertTrue(sql.get(1).startsWith("CREATE TABLE s_purchase_lineitem"));
        assertTrue(sql.get(1).contains("PRIMARY KEY (plin_purchase_id, plin_line_number)"));
    }
    @Test public void ddlNeedsNoScaleSeedOrPlatformProperties() throws Exception
    {
        String sql = run("ddl", "-t", "s_inventory");
        assertTrue(sql.contains("CREATE TABLE s_inventory"));
        assertFalse(sql.contains("TBLPROPERTIES")); assertFalse(sql.contains("transactional"));
        assertFalse(sql.contains("|"));
        assertTrue(sql.contains("PRIMARY KEY (" + String.join(", ", new Schema().table("s_inventory").primaryKey) + ")"));
    }
    @Test public void allAndOnly36SourceTablesAreEmitted() throws Exception
    {
        String sql = run("ddl"); Schema schema = new Schema();
        assertEquals(statements(sql).size(), 72);
        for (String name : schema.tables().keySet()) { assertTrue(sql.contains("CREATE TABLE " + name + "\n"), name); }
        for (String retired : new String[] {"dbgen_version", "store_sales", "inventory_txn"}) { assertFalse(sql.contains("CREATE TABLE " + retired + "\n")); }
    }
}
