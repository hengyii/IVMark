// Copyright (c) 2026, Alibaba Cloud and its affiliates.
// SPDX-License-Identifier: Apache-2.0

package com.aliyun.odps.ivmark.metadata;

import com.aliyun.odps.ivmark.row.CompactRow;
import com.aliyun.odps.ivmark.util.JsonCodec;

import com.aliyun.odps.ivmark.type.Decimal;
import com.aliyun.odps.ivmark.column.ColumnType;
import com.aliyun.odps.ivmark.metadata.Table;
import com.google.common.io.ByteStreams;

import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.HashSet;
import java.util.HashMap;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** 结构、映射和验证均以打包的 schema.json 为准。 */
public final class Schema
{
    private static final Pattern DECIMAL = Pattern.compile("DECIMAL\\((\\d+),(\\d+)\\)");
    private final Map<String, Object> registry;
    private final Map<String, Spec> tables = new LinkedHashMap<>();
    private final String checksum;

    private static final class Holder { private static final Schema INSTANCE = new Schema(); }
    public static Schema getInstance() { return Holder.INSTANCE; }

    public Schema()
    {
        try (InputStream input = Schema.class.getResourceAsStream("/ods/schema.json")) {
            if (input == null) { throw new IllegalStateException("JAR 缺少 /ods/schema.json"); }
            byte[] bytes = ByteStreams.toByteArray(input);
            checksum = sha256(bytes);
            registry = object(JsonCodec.read(new String(bytes, StandardCharsets.UTF_8)));
        }
        catch (IOException e) { throw new IllegalStateException("无法读取 ODS schema", e); }
        if (!"ods_v2.0".equals(registry.get("schema_version")) ||
                !"native-row-v4".equals(registry.get("generation_version"))) {
            throw new IllegalStateException("不支持的 ODS 生成 schema 契约");
        }
        Map<String, Object> sets = object(registry.get("column_sets"));
        for (Map.Entry<String, Object> entry : object(registry.get("tables")).entrySet()) {
            Map<String, Object> data = object(entry.getValue());
            List<Column> columns = new ArrayList<>();
            addColumns(entry.getKey(), columns, data.get("columns"));
            for (Object include : (List<?>) data.getOrDefault("include", Collections.emptyList())) {
                addColumns(entry.getKey(), columns, sets.get(include));
            }
            tables.put(entry.getKey(), new Spec(entry.getKey(), data, columns));
        }
        if (tables.size() != 36) { throw new IllegalStateException("ODS registry 必须包含36表"); }
    }

    private static void addColumns(String table, List<Column> columns, Object definitions)
    {
        for (Object definition : (List<?>) definitions) {
            columns.add(new Column(table, columns.size(), object(definition)));
        }
    }

    @SuppressWarnings("unchecked")
    public static Map<String, Object> object(Object value)
    {
        if (!(value instanceof Map)) { throw new IllegalArgumentException("预期 JSON 对象"); }
        return (Map<String, Object>) value;
    }

    public Map<String, Spec> tables() { return Collections.unmodifiableMap(tables); }
    public Map<String, Object> registry() { return Collections.unmodifiableMap(registry); }
    public String checksum() { return checksum; }
    public Spec table(String name) {
        Spec result = tables.get(name);
        if (result == null) { throw new IllegalArgumentException("未知 ODS 表: " + name); }
        return result;
    }

    public static final class ForeignKey
    {
        public final String source;
        public final List<String> columns;
        public final String target;
        public final List<String> targetColumns;
        public final String encoding;
        private ForeignKey(String source, List<String> columns, String target, List<String> targetColumns, String encoding)
        {
            this.source = source; this.columns = columns; this.target = target; this.targetColumns = targetColumns; this.encoding = encoding;
        }
        public Map<String, Object> description()
        {
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("source_table", source); result.put("columns", columns);
            result.put("target_table", target); result.put("target_columns", targetColumns);
            result.put("encoding", encoding); result.put("null_policy", targetColumns.contains("source_version") ? "业务键与版本必须同时空或同时非空；非空必须存在" : "任意分量空则无关联；非空必须存在");
            return result;
        }
    }

    /** 只读取显式 FK 契约，不从字段名或说明推断关联。 */
    @SuppressWarnings("unchecked")
    public static List<ForeignKey> foreignKeys(Schema schema)
    {
        List<ForeignKey> result = new ArrayList<>();
        Set<String> unique = new LinkedHashSet<>();
        Object definitions = schema.registry().get("foreign_keys");
        if (!(definitions instanceof List)) { throw new IllegalArgumentException("ODS schema缺少显式foreign_keys"); }
        for (Object value : (List<?>) definitions) {
            Map<String, Object> group = Schema.object(value);
            String target = (String) group.get("target_table"), encoding = (String) group.get("encoding");
            List<String> targetColumns = (List<String>) group.get("target_columns");
            if (!Arrays.asList("identity", "date", "clock", "integer").contains(encoding) || targetColumns.isEmpty()) {
                throw new IllegalArgumentException("ODS_FK_BAD_ENCODING: " + group);
            }
            for (String column : targetColumns) {
                if (schema.table(target).columns.stream().noneMatch(c -> c.name.equals(column))) { throw new IllegalStateException("ODS_FK_BAD_TARGET: " + target + "." + column); }
            }
            for (Map.Entry<String, Object> reference : Schema.object(group.get("references")).entrySet()) {
                Schema.Spec source = schema.table(reference.getKey());
                for (Object columnsValue : (List<?>) reference.getValue()) {
                    List<String> columns = (List<String>) columnsValue;
                    if (columns.size() != targetColumns.size()) { throw new IllegalArgumentException("ODS_FK_BAD_ARITY: " + reference); }
                    for (String column : columns) {
                        if (source.columns.stream().noneMatch(c -> c.name.equals(column))) { throw new IllegalStateException("ODS_FK_BAD_SOURCE: " + source.name + "." + column); }
                    }
                    ForeignKey fk = new ForeignKey(source.name, Collections.unmodifiableList(new ArrayList<>(columns)), target,
                            Collections.unmodifiableList(new ArrayList<>(targetColumns)), encoding);
                    if (!unique.add(JsonCodec.write(fk.description()))) { throw new IllegalArgumentException("ODS_FK_DUPLICATE"); }
                    result.add(fk);
                }
            }
        }
        return Collections.unmodifiableList(result);
    }

    public static String sha256(byte[] bytes)
    {
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(bytes);
            char[] digits = "0123456789abcdef".toCharArray();
            char[] result = new char[hash.length * 2];
            for (int i = 0; i < hash.length; i++) {
                int value = hash[i] & 255;
                result[2 * i] = digits[value >>> 4];
                result[2 * i + 1] = digits[value & 15];
            }
            return new String(result);
        }
        catch (NoSuchAlgorithmException e) { throw new IllegalStateException(e); }
    }

    public static final class Column implements com.aliyun.odps.ivmark.column.Column
    {
        private final String tableName;
        private final int position;
        private final ColumnType columnType;
        public final String name;
        public final String type;
        public final String generationRole;
        public final boolean nullable;
        public final boolean audit;

        private Column(String tableName, int position, Map<String, Object> definition)
        {
            this.tableName = tableName;
            this.position = position;
            name = (String) definition.get("name");
            type = (String) definition.get("type");
            generationRole = (String) definition.get("generation_role");
            if (generationRole != null && !generationRole.equals("date")) {
                throw new IllegalArgumentException("未知生成角色: " + generationRole);
            }
            nullable = (Boolean) definition.get("nullable");
            audit = java.util.Arrays.asList("gmt_create", "gmt_modified", "batch_id", "source_sequence", "op_type", "source_null_mask").contains(name);
            if (name == null || type == null || !(type.equals("BIGINT") || type.equals("STRING") || DECIMAL.matcher(type).matches())) {
                throw new IllegalArgumentException("无效 ODS 列: " + definition);
            }
            Matcher decimal = DECIMAL.matcher(type);
            if (decimal.matches()) {
                int precision = Integer.parseInt(decimal.group(1));
                int scale = Integer.parseInt(decimal.group(2));
                if (precision < 1 || precision > 38 || scale > precision) { throw new IllegalArgumentException("无效decimal精度: " + type); }
                columnType = new ColumnType(ColumnType.Base.DECIMAL, precision, scale);
            }
            else {
                columnType = new ColumnType(type.equals("BIGINT") ? ColumnType.Base.IDENTIFIER : ColumnType.Base.STRING);
            }
        }

        @Override public Table getTable() { return Table.valueOf(tableName.toUpperCase(java.util.Locale.ROOT)); }
        @Override public String getName() { return name; }
        @Override public ColumnType getType() { return columnType; }
        @Override public int getPosition() { return position; }

        public Object normalize(Object value)
        {
            if (value == null) {
                if (!nullable) { throw new IllegalArgumentException(name + ": 不允许 null"); }
                return null;
            }
            if (type.equals("STRING")) {
                if (!(value instanceof String)) { throw new IllegalArgumentException(name + ": 需要 STRING，得到 " + value.getClass()); }
                return JsonCodec.validString((String) value);
            }
            if (type.equals("BIGINT")) {
                if (!(value instanceof Integer || value instanceof Long || value instanceof Short)) {
                    throw new IllegalArgumentException(name + ": 需要整数，得到 " + value.getClass());
                }
                return ((Number) value).longValue();
            }
            Matcher match = DECIMAL.matcher(type);
            if (!match.matches()) { throw new IllegalArgumentException("未知类型: " + type); }
            int precision = Integer.parseInt(match.group(1));
            int scale = Integer.parseInt(match.group(2));
            BigDecimal number;
            if (value instanceof Decimal) {
                Decimal decimal = (Decimal) value;
                number = BigDecimal.valueOf(decimal.getNumber(), decimal.getPrecision());
            }
            else if (value instanceof BigDecimal) { number = (BigDecimal) value; }
            else if (value instanceof Integer || value instanceof Long) { number = BigDecimal.valueOf(((Number) value).longValue()); }
            else if (value instanceof String && ((String) value).matches("[+-]?(?:\\d+(?:\\.\\d*)?|\\.\\d+)")) { number = new BigDecimal((String) value); }
            else { throw new IllegalArgumentException(name + ": 需要精确 decimal"); }
            try { number = number.setScale(scale, RoundingMode.UNNECESSARY); }
            catch (ArithmeticException e) { throw new IllegalArgumentException(name + ": 禁止 decimal 舍入", e); }
            if (number.precision() > precision) { throw new IllegalArgumentException(name + ": decimal 溢出 " + number); }
            return number.toPlainString();
        }
    }

    public static final class Spec
    {
        public final String name;
        public final String group;
        public final String generator;
        public final String kind;
        public final boolean scd;
        public final boolean immutable;
        public final List<String> primaryKey;
        public final List<String> businessKey;
        public final List<Column> columns;
        private final Map<String, Column> columnsByName = new HashMap<>();
        private final Set<String> columnNames;

        @SuppressWarnings("unchecked")
        private Spec(String name, Map<String, Object> data, List<Column> columns)
        {
            this.name = name;
            group = (String) data.get("group");
            generator = (String) data.get("generator");
            kind = (String) data.get("kind");
            scd = (Boolean) data.get("scd");
            immutable = (Boolean) data.get("immutable");
            primaryKey = Collections.unmodifiableList((List<String>) data.get("primary_key"));
            businessKey = Collections.unmodifiableList((List<String>) data.get("business_key"));
            this.columns = Collections.unmodifiableList(columns);
            Set<String> names = new java.util.LinkedHashSet<>();
            columnNames = Collections.unmodifiableSet(names);
            for (Column column : columns) {
                if (!names.add(column.name)) { throw new IllegalArgumentException(name + ": 重复列 " + column.name); }
                columnsByName.put(column.name, column);
                if ((primaryKey.contains(column.name) || businessKey.contains(column.name)) && column.nullable) {
                    throw new IllegalArgumentException(name + ": 键列不能nullable");
                }
            }
            if (primaryKey.isEmpty() || businessKey.isEmpty() || !names.containsAll(primaryKey) || !names.containsAll(businessKey) ||
                    new HashSet<>(primaryKey).size() != primaryKey.size() || new HashSet<>(businessKey).size() != businessKey.size()) {
                throw new IllegalArgumentException(name + ": 无效键");
            }
        }

        public Map<String, Object> validate(Map<String, Object> row)
        {
            Map<String, Object> result = new LinkedHashMap<>();
            for (Column column : columns) {
                if (!row.containsKey(column.name)) { throw new IllegalArgumentException(name + ": 缺少 " + column.name); }
                result.put(column.name, column.normalize(row.get(column.name)));
            }
            if (!result.keySet().equals(row.keySet())) { throw new IllegalArgumentException(name + ": 未知列"); }
            return result;
        }

        public int columnPosition(Object key) {
            Column column = columnsByName.get(key);
            return column == null ? -1 : column.getPosition();
        }
        public Set<String> columnNames() { return columnNames; }

        /** Transport copy only: do not normalize away evidence of a noncanonical beforeimage. */
        public CompactRow compactInput(Map<String, Object> row) { return new CompactRow(this, row); }

        /** Full validation is mandatory even for compact input; the temporary map is row-local. */
        public CompactRow validateCompact(Map<String, Object> row) {
            Map<String, Object> normalized = validate(row);
            if (row instanceof CompactRow && row.equals(normalized)) { return (CompactRow) row; }
            return new CompactRow(this, normalized);
        }

        public String rowKey(Map<String, Object> row)
        {
            List<Object> values = new ArrayList<>();
            for (String key : primaryKey) {
                if (!row.containsKey(key) || row.get(key) == null) { throw new IllegalArgumentException(name + ": 缺少键 " + key); }
                values.add(columnsByName.get(key).normalize(row.get(key)));
            }
            return JsonCodec.write(values);
        }

        public String snapshotPayload(Map<String, Object> row)
        {
            Map<String, Column> sorted = new TreeMap<>();
            for (Column column : columns) {
                if (!column.audit && !column.name.equals("snapshot_id")) { sorted.put(column.name, column); }
            }
            List<Object> values = new ArrayList<>();
            for (Column column : sorted.values()) {
                if (!row.containsKey(column.name)) { throw new IllegalArgumentException(name + ": 快照缺少 " + column.name); }
                values.add(java.util.Arrays.asList(column.name, column.type, column.normalize(row.get(column.name))));
            }
            return JsonCodec.write(java.util.Arrays.asList(name, values));
        }
    }
}
