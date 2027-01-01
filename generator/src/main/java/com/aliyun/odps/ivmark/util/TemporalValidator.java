// Copyright (c) 2026, Alibaba Cloud and its affiliates.
// SPDX-License-Identifier: Apache-2.0

package com.aliyun.odps.ivmark.util;

import com.aliyun.odps.ivmark.delta.DeltaConfig;
import com.aliyun.odps.ivmark.metadata.Schema;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Source-key decoding and role-aware temporal validation, independent of downstream SQL. */
public final class TemporalValidator
{
    private final Schema schema;

    public TemporalValidator(Schema schema) { this.schema = schema; }

    private static Map<String, Object> map(Map<String, Object> source, String key)
    {
        return Schema.object(source.getOrDefault(key, Collections.emptyMap()));
    }

    public Map<String, Object> temporalReport(Map<String, List<Map<String, Object>>> data)
    {
        Map<String, Object> report = new LinkedHashMap<>();
        List<Object> evidence = new ArrayList<>();
        Map<String, Map<Object, List<TemporalInterval>>> dimensions = temporalDimensions(data);
        Map<String, Map<List<String>, Map<String, Object>>> orders = new HashMap<>();
        for (DeltaConfig.Channel c : DeltaConfig.CHANNELS) {
            for (String table : Arrays.asList(c.head, c.line)) {
                Map<List<String>, Map<String, Object>> index = new HashMap<>();
                for (Map<String, Object> row : data.getOrDefault(table, Collections.emptyList())) {
                    List<String> key = new ArrayList<>();
                    for (String column : schema.table(table).primaryKey) { key.add(orderIdentity(row.get(column))); }
                    if (index.putIfAbsent(key, row) != null) { throw new IllegalArgumentException("原销售键不唯一: " + table + key); }
                }
                orders.put(table, index);
            }
        }
        long checked = 0, risks = 0, missing = 0, noDate = 0, missingOriginal = 0;
        // 退货时间顺序与关联版本是两个独立约束；没有关联值也不能跳过顺序检查。
        for (DeltaConfig.Channel c : DeltaConfig.CHANNELS) {
            for (Map<String, Object> row : data.getOrDefault(c.returns, Collections.emptyList())) {
                Map<String, Object> head = orderRow(orders, c.head, row.get(c.rid));
                LocalDateTime sold = saleTime(c, head), returned = returnTime(c, row);
                String status = null;
                if (head == null) { status = "MISSING_ORIGINAL_SALE"; missingOriginal++; }
                else if (sold == null || returned == null) { status = "UNKNOWN_DATE"; noDate++; }
                else if (returned.isBefore(sold)) { status = "RETURN_BEFORE_SALE"; risks++; }
                if (status != null) {
                    Map<String, Object> item = temporalEvidence(c.returns, row, status);
                    item.put("role", "RETURN_CHRONOLOGY"); item.put("sale_date", timeText(sold));
                    item.put("validation_date", timeText(returned)); addEvidence(evidence, item);
                }
            }
        }
        List<Schema.ForeignKey> relations = Schema.foreignKeys(schema);
        for (Schema.ForeignKey fk : relations) {
            if (!schema.table(fk.target).scd) { continue; }
            String identity = fk.columns.get(0), role = temporalRole(fk.source, identity);
            if (role.equals("IDENTITY_ONLY")) { continue; }
            int versionIndex = fk.targetColumns.indexOf("source_version");
            String versionField = versionIndex < 0 ? null : fk.columns.get(versionIndex);
            boolean inherited = role.equals("SALE_LINE") || role.equals("SALE_HEAD");
            for (Map<String, Object> row : data.getOrDefault(fk.source, Collections.emptyList())) {
                Object id = row.get(identity), version = versionField == null ? null : row.get(versionField);
                if (versionField != null && (id == null) != (version == null)) { throw new IllegalArgumentException("SCD业务身份与版本必须成对存在: " + fk.source + "." + identity); }
                Map<String, Object> original = null;
                Object originalId = null, originalVersion = null;
                LocalDateTime at;
                String bindingStatus = null;
                if (inherited) {
                    DeltaConfig.Channel c = returnChannel(fk.source);
                    Map<String, Object> head = orderRow(orders, c.head, row.get(c.rid));
                    Map<String, Object> line = orderRow(orders, c.line, row.get(c.rid), row.get(c.rp + "_line_number"));
                    original = role.equals("SALE_HEAD") ? head : line;
                    at = saleTime(c, head);
                    if (head == null || line == null) { bindingStatus = "MISSING_ORIGINAL_SALE"; missingOriginal++; }
                    else {
                        String originalTable = role.equals("SALE_HEAD") ? c.head : c.line;
                        Schema.ForeignKey originalFk = relations.stream().filter(f -> f.source.equals(originalTable) && f.target.equals(fk.target)).findFirst()
                                .orElseThrow(() -> new IllegalArgumentException("原销售缺少继承关联: " + fk.source + "." + identity));
                        originalId = original.get(originalFk.columns.get(0));
                        int vi = originalFk.targetColumns.indexOf("source_version");
                        originalVersion = vi < 0 ? null : original.get(originalFk.columns.get(vi));
                        if (!Objects.equals(id, originalId) || versionField != null && !Objects.equals(version, originalVersion)) { bindingStatus = "ORIGINAL_SALE_BINDING_MISMATCH"; }
                        if (versionField == null) { version = originalVersion; }
                    }
                }
                else { at = eventTime(fk.source, row, orders); }
                if (id == null && version == null && bindingStatus == null) { continue; }
                if (at == null) { noDate++; } else { checked++; }
                List<TemporalInterval> history = dimensions.get(fk.target).getOrDefault(id, Collections.emptyList());
                TemporalInterval selected = null;
                long matches = 0;
                for (TemporalInterval candidate : history) {
                    if (Objects.equals(candidate.row.get("source_version"), version)) { selected = candidate; }
                    if (at != null && candidate.contains(at)) { matches++; }
                }
                if (selected == null && id != null && !"MISSING_ORIGINAL_SALE".equals(bindingStatus)) { missing++; }
                String status = bindingStatus != null ? bindingStatus : selected == null ? "MISSING_VERSION" :
                        "D".equals(selected.row.get("op_type")) ? "SELECTED_TOMBSTONE" : at == null ? "UNKNOWN_DATE" :
                        !selected.contains(at) ? "OUTSIDE_SELECTED_INTERVAL" : matches != 1 ? "AMBIGUOUS_AS_OF" : null;
                if (status == null) { continue; }
                if ("ORIGINAL_SALE_BINDING_MISMATCH".equals(status) || "SELECTED_TOMBSTONE".equals(status) || selected != null && at != null && bindingStatus == null) { risks++; }
                Map<String, Object> item = temporalEvidence(fk.source, row, status);
                item.put("identity_field", identity); item.put("business_id", id); item.put("source_version", version);
                item.put("target_table", fk.target); item.put("role", role); item.put("date", timeText(at)); item.put("validation_date", timeText(at));
                item.put("as_of_candidates", matches);
                item.put("effective_from_raw", selected == null ? null : selected.row.get("effective_from_raw"));
                item.put("source_valid_to_raw", selected == null ? null : selected.row.get("source_valid_to_raw"));
                item.put("effective_end_exclusive", selected == null ? null : timeText(selected.end));
                if (inherited) {
                    item.put("original_business_id", originalId); item.put("original_source_version", originalVersion);
                    item.put("original_sale_found", original != null && !"MISSING_ORIGINAL_SALE".equals(bindingStatus));
                }
                addEvidence(evidence, item);
            }
        }
        report.put("status", missing > 0 || missingOriginal > 0 ? "INCOMPLETE_DEPENDENCIES" : risks > 0 ? "SOURCE_INTERVAL_RISK" : noDate > 0 ? "INCOMPLETE_DATES" : "NO_OBSERVED_RISK_IN_SAMPLE");
        report.put("checked", checked); report.put("interval_risks", risks); report.put("missing_versions", missing); report.put("unknown_dates", noDate);
        report.put("missing_original_sales", missingOriginal);
        report.put("evidence", evidence); report.put("evidence_limit", 100L); report.put("source_rows_changed", false);
        report.put("scope", "角色独立校验：销售EVENT按订单时点，退货SALE_LINE/SALE_HEAD严格继承原销售BK/显式版本并按销售时点；处理门店按退货时点；库存按观测日、促销按开始日；E2 IDENTITY_ONLY跳过。有效区间[start,min(date-only raw end+1 day或raw timestamp,next start))，LEAD含tombstone，选中D无效，同生效日多版本拒绝；不按null mask过滤关联");
        report.put("full_temporal_equivalence_verified", false);
        return report;
    }

    private String temporalRole(String table, String column)
    {
        Object role = map(map(schema.registry(), "temporal_reference_roles"), table).get(column);
        if (!Arrays.asList("EVENT", "SALE_LINE", "SALE_HEAD", "IDENTITY_ONLY").contains(role)) {
            throw new IllegalArgumentException("未分类的版本关联: " + table + "." + column);
        }
        return (String) role;
    }

    private Map<String, Object> temporalEvidence(String table, Map<String, Object> row, String status)
    {
        Map<String, Object> item = new LinkedHashMap<>();
        item.put("source_table", table); item.put("source_pk", schema.table(table).rowKey(row)); item.put("status", status);
        return item;
    }

    private static void addEvidence(List<Object> evidence, Map<String, Object> item) { if (evidence.size() < 100) { evidence.add(item); } }
    private static String timeText(LocalDateTime time) { return time == null ? null : time.toString(); }
    private static LocalDateTime temporalTime(Object value)
    {
        if (value == null) { return null; }
        String text = value.toString();
        return text.length() == 10 ? LocalDate.parse(text).atStartOfDay() : LocalDateTime.parse(text);
    }

    private static final class TemporalInterval
    {
        final Map<String, Object> row;
        final LocalDateTime start;
        LocalDateTime end;
        TemporalInterval(Map<String, Object> row) {
            this.row = row; start = temporalTime(row.get("effective_from_raw"));
            Object raw = row.get("source_valid_to_raw"); end = temporalTime(raw);
            if (raw != null && raw.toString().length() == 10) { end = end.plusDays(1); }
        }
        boolean contains(LocalDateTime at) {
            return !"D".equals(row.get("op_type")) && start != null && !at.isBefore(start) && (end == null || at.isBefore(end));
        }
    }

    private Map<String, Map<Object, List<TemporalInterval>>> temporalDimensions(Map<String, List<Map<String, Object>>> data)
    {
        Map<String, Map<Object, List<TemporalInterval>>> result = new HashMap<>();
        for (Schema.Spec spec : schema.tables().values()) {
            if (!spec.scd) { continue; }
            Map<Object, List<TemporalInterval>> index = new HashMap<>();
            for (Map<String, Object> row : data.getOrDefault(spec.name, Collections.emptyList())) {
                List<TemporalInterval> history = index.computeIfAbsent(row.get(spec.businessKey.get(0)), ignored -> new ArrayList<>());
                TemporalInterval same = history.stream().filter(v -> Objects.equals(v.row.get("source_version"), row.get("source_version"))).findFirst().orElse(null);
                if (same != null) {
                    if (!same.row.equals(row)) { throw new IllegalArgumentException("SCD 同版本内容冲突: " + spec.name); }
                    continue; // as-of 候选按唯一版本计数，而不是重复物理行数。
                }
                history.add(new TemporalInterval(row));
            }
            for (List<TemporalInterval> history : index.values()) {
                history.sort(Comparator.comparing(v -> v.start, Comparator.nullsFirst(Comparator.naturalOrder())));
                for (int i = 0; i + 1 < history.size(); i++) {
                    TemporalInterval version = history.get(i), next = history.get(i + 1);
                    if (version.start != null && next.start != null && version.start.toLocalDate().equals(next.start.toLocalDate())) {
                        throw new IllegalArgumentException("SCD 每个生效日只能有一个版本（DWD 日期精度）: " + spec.name);
                    }
                    // next 包括删除版本；不得过滤 D 后再求 LEAD。
                    if (next.start != null && (version.end == null || next.start.isBefore(version.end))) { version.end = next.start; }
                }
            }
            result.put(spec.name, index);
        }
        return result;
    }

    private static String orderIdentity(Object value)
    {
        String text = String.valueOf(value);
        return text.matches("[0-9]+") ? Long.toString(Long.parseLong(text)) : text;
    }

    private static Map<String, Object> orderRow(Map<String, Map<List<String>, Map<String, Object>>> orders, String table, Object... values)
    {
        List<String> key = new ArrayList<>();
        for (Object value : values) { key.add(orderIdentity(value)); }
        return orders.get(table).get(key);
    }

    private static DeltaConfig.Channel returnChannel(String table)
    {
        for (DeltaConfig.Channel c : DeltaConfig.CHANNELS) { if (c.returns.equals(table)) { return c; } }
        throw new IllegalArgumentException("继承角色只能用于退货: " + table);
    }

    private static LocalDateTime saleTime(DeltaConfig.Channel c, Map<String, Object> head)
    {
        if (head == null || head.get(c.date) == null) { return null; }
        return temporalTime(head.get(c.date)).plusSeconds(head.get(c.time) == null ? 0 : ((Number) head.get(c.time)).longValue());
    }

    private static LocalDateTime returnTime(DeltaConfig.Channel c, Map<String, Object> row)
    {
        if (row.get(c.rp + "_return_date") == null) { return null; }
        return temporalTime(row.get(c.rp + "_return_date")).plusSeconds(row.get(c.rp + "_return_time") == null ? 0 : LocalTime.parse(row.get(c.rp + "_return_time").toString()).toSecondOfDay());
    }

    private static LocalDateTime eventTime(String table, Map<String, Object> row, Map<String, Map<List<String>, Map<String, Object>>> orders)
    {
        for (DeltaConfig.Channel c : DeltaConfig.CHANNELS) {
            if (table.equals(c.head)) { return saleTime(c, row); }
            if (table.equals(c.line)) { return saleTime(c, orderRow(orders, c.head, row.get(c.lid))); }
            if (table.equals(c.returns)) { return returnTime(c, row); }
        }
        if (table.equals("s_inventory")) { return temporalTime(row.get("invn_date")); }
        if (table.equals("s_promotion")) { return temporalTime(row.get("prom_start_date")); }
        throw new IllegalArgumentException("EVENT 角色缺少业务时点定义: " + table);
    }

    public static long decodeBusinessKey(String value)
    {
        if (value == null || !value.matches("[A-P]{16}")) { throw new IllegalArgumentException("无效业务键: " + value); }
        long high = 0, low = 0;
        for (int i = 0; i < 8; i++) {
            high |= (long) (value.charAt(i) - 'A') << (i * 4);
            low |= (long) (value.charAt(i + 8) - 'A') << (i * 4);
        }
        long result = (high << 32) | low;
        if (result < 1) { throw new IllegalArgumentException("业务键必须为正有符号long"); }
        return result;
    }

    public static int versionCount(long base)
    {
        switch ((int) ((base - 1) % 6)) {
            case 0: return 1;
            case 1: return 2;
            case 3: return 3;
            default: throw new IllegalArgumentException("不是SCD业务实体首行: " + base);
        }
    }
}
