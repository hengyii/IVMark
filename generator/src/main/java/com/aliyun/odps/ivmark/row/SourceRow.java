// Copyright (c) 2026, Alibaba Cloud and its affiliates.
// SPDX-License-Identifier: Apache-2.0

package com.aliyun.odps.ivmark.row;

import com.aliyun.odps.ivmark.metadata.Schema;
import com.aliyun.odps.ivmark.generator.GeneratorColumn;
import com.aliyun.odps.ivmark.util.JsonCodec;

import com.aliyun.odps.ivmark.metadata.Table;
import com.aliyun.odps.ivmark.row.TableRow;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

/** 只持有源表字段；构造时按唯一 registry 校验，不接收 DWD 行。 */
public final class SourceRow implements TableRow
{
    private final Table table;
    private final Map<String, Object> values;
    private final Map<String, Object> rawValues;

    public SourceRow(Table table, Map<String, Object> values)
    {
        this(table, values, values);
    }

    public SourceRow(Table table, Map<String, Object> values, Map<String, Object> rawValues)
    {
        this.table = table;
        Schema.Spec spec = Schema.getInstance().table(table.getName());
        this.values = Collections.unmodifiableMap(spec.validate(values));
        this.rawValues = rawValues == values ? this.values : Collections.unmodifiableMap(spec.validate(rawValues));
    }

    public static String encodeField(Schema.Column field, Object value)
    {
        Object normalized = field.normalize(value);
        if (normalized == null) { return "\\N"; }
        if (!field.type.equals("STRING")) { return normalized.toString(); }
        // normalize validates surrogate pairs before UTF-8 can silently replace them.
        String text = (String) normalized;
        StringBuilder result = new StringBuilder(text.length());
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            switch (c) {
                case '\\': result.append("\\\\"); break;
                case '|': result.append("\\p"); break;
                case '\n': result.append("\\n"); break;
                case '\r': result.append("\\r"); break;
                case '\t': result.append("\\t"); break;
                default:
                    if (Character.isISOControl(c)) {
                        throw new IllegalArgumentException(field.name + ": unsupported DAT control character U+" + Integer.toHexString(c));
                    }
                    result.append(c);
            }
        }
        return result.toString();
    }

    public static String nullMask(String domain, long bits)
    {
        Table table = Table.valueOf(domain.toUpperCase(java.util.Locale.ROOT));
        GeneratorColumn[] columns = table.getGeneratorColumns();
        long first = 0;
        List<String> names = new java.util.ArrayList<>();
        if (table == Table.S_ZIPG) {
            if (columns.length != 0 || bits != 0) { throw new IllegalArgumentException("ZIP mask must be empty"); }
        }
        else {
            if (columns.length == 0) { throw new IllegalArgumentException("Mask has no generator columns: " + domain); }
            first = columns[0].getGlobalColumnNumber();
            for (GeneratorColumn column : columns) {
                long bit = column.getGlobalColumnNumber() - first;
                if (bit >= 0 && bit < 64 && (bits & (1L << bit)) != 0) {
                    names.add(column.toString().toLowerCase(java.util.Locale.ROOT));
                }
            }
            // Unnamed padding positions in the original 31-bit mask remain part of the wire value.
            if ((bits & ~0x7fffffffL) != 0 || (bits & table.getNotNullBitMap()) != 0) {
                throw new IllegalArgumentException("Invalid source mask bits: " + domain);
            }
        }
        Map<String, Object> mask = new LinkedHashMap<>();
        mask.put("version", "named-native-v3");
        mask.put("table", table.name());
        mask.put("bits", Long.toUnsignedString(bits));
        mask.put("first_column_number", first);
        mask.put("null_columns", names);
        return JsonCodec.write(mask);
    }

    public Map<String, Object> values() { return values; }
    public Map<String, Object> rawValues() { return rawValues; }
    @Override public Optional<Table> getTargetTable() { return Optional.of(table); }
    @Override public List<String> getValues()
    {
        return values.values().stream().map(v -> v == null ? null : v.toString()).collect(Collectors.toList());
    }

    public Map<String, Object> envelope()
    {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("table", table.getName());
        result.put("row", values);
        return result;
    }
}
