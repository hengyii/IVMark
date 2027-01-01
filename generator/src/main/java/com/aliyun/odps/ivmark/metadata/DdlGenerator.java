// Copyright (c) 2026, Alibaba Cloud and its affiliates.
// SPDX-License-Identifier: Apache-2.0

package com.aliyun.odps.ivmark.metadata;

import com.aliyun.odps.ivmark.column.Column;
import com.aliyun.odps.ivmark.column.ColumnType;
import com.aliyun.odps.ivmark.exception.DataGenerationException;

import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/** DDL for the source schema only; algorithm descriptors are not output tables. */
public final class DdlGenerator
{
    private DdlGenerator() {}

    public static String generateDropSQL(Table table)
    {
        Schema.getInstance().table(table.getName());
        return "DROP TABLE IF EXISTS " + table.getName();
    }

    public static String generateCreateSQL(Table table)
    {
        return generateCreateSQL("", table);
    }

    public static String generateCreateSQL(String prefix, Table table)
    {
        return generateCreateSQL(prefix, table, Table.Model.ODS);
    }

    public static String generateCreateSQL(Table table, Table.Model model)
    {
        return generateCreateSQL("", table, model);
    }

    public static String generateCreateSQL(String prefix, Table table, Table.Model model)
    {
        Column[] columns = table.getColumns(model);
        if (columns.length == 0) {
            throw new DataGenerationException("Table " + table.getName() + " has no column metadata");
        }
        Set<String> notNulls = new LinkedHashSet<>();
        List<String> pkCols = getPrimaryKeys(table, model);
        for (Schema.Column column : Schema.getInstance().table(table.getName()).columns) {
            if (!column.nullable) { notNulls.add(column.name); }
        }
        StringBuilder sb = new StringBuilder();
        sb.append("CREATE TABLE ").append(prefix).append(table.getName()).append("\n(\n");
        for (int i = 0; i < columns.length; i++) {
            Column col = columns[i];
            sb.append("  ").append(col.getName()).append(padTo(col.getName(), 26)).append(mapType(col.getType()));
            if (notNulls.contains(col.getName())) { sb.append(" NOT NULL"); }
            if (i < columns.length - 1 || !pkCols.isEmpty()) { sb.append(','); }
            sb.append('\n');
        }
        if (!pkCols.isEmpty()) {
            sb.append("PRIMARY KEY (").append(String.join(", ", pkCols)).append(")\n");
        }
        return sb.append(')').toString();
    }

    public static String mapType(ColumnType type)
    {
        switch (type.getBase()) {
            case IDENTIFIER:
            case INTEGER: return "BIGINT";
            case DATE: return "DATE";
            case TIME: return "DATETIME";
            case STRING: return "STRING";
            case VARCHAR: return "VARCHAR(" + type.getPrecision().get() + ")";
            case CHAR: return "CHAR(" + type.getPrecision().get() + ")";
            case DECIMAL: return "DECIMAL(" + type.getPrecision().get() + "," + type.getScale().get() + ")";
            default: throw new DataGenerationException("Unsupported column type: " + type.getBase());
        }
    }

    public static List<String> getPrimaryKeys(Table table)
    {
        return Schema.getInstance().table(table.getName()).primaryKey;
    }

    public static List<String> getPrimaryKeys(Table table, Table.Model model)
    {
        java.util.Objects.requireNonNull(model, "model");
        return getPrimaryKeys(table);
    }

    private static String padTo(String name, int targetLen)
    {
        int pad = targetLen - name.length();
        if (pad <= 0) { return " "; }
        char[] spaces = new char[pad];
        Arrays.fill(spaces, ' ');
        return new String(spaces);
    }
}
