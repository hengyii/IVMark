// Copyright (c) 2026, Alibaba Cloud and its affiliates.
// SPDX-License-Identifier: Apache-2.0

package com.aliyun.odps.ivmark.delta;

import com.aliyun.odps.ivmark.engine.DataGenerator;
import com.aliyun.odps.ivmark.metadata.Schema;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.DateTimeException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** ODS 批次配置：冻结业务基数，不使用旧分钟 delta 的峰值权重或浮点预算。 */
public final class DeltaConfig
{
    public static final List<String> ENTITIES = Collections.unmodifiableList(Arrays.asList(
            "call_center", "catalog_page", "customer", "customer_address", "item", "promotion",
            "store", "warehouse", "web_page", "web_site"));
    public static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss");
    public static final LocalDateTime BASE_END = LocalDateTime.of(2003, 4, 1, 0, 0);
    static final BigDecimal MAX_INTENSITY = new BigDecimal("1000");
    final long batch;
    final long seed;
    final long scale;
    final List<String> groups;
    public final LocalDateTime start;
    public final LocalDateTime end;
    public final LocalDateTime lookback;
    public final Map<String, Budget> budgets = new TreeMap<>();
    private final Map<String, BigInteger[]> profiles = new LinkedHashMap<>();
    private final Map<String, BigDecimal> sizes = new LinkedHashMap<>();
    private final Map<String, Object> cdc;

    public DeltaConfig(Map<String, Object> config, Map<String, Object> counts, Object batchId)
    {
        batch = integer(batchId, "batch_id", 1, Long.MAX_VALUE);
        keys(config, "config", "type", "generate", "cdc");
        require("generate".equals(config.get("type")), "需要 config.type=generate");
        Map<String, Object> generate = object(config.get("generate"));
        keys(generate, "generate", "data_model", "scale", "seed", "jar", "sample_limit");
        require("ods_v1".equals(generate.get("data_model")), "需要 generate.data_model=ods_v1");
        scale = integer(generate.get("scale"), "scale", 1, 100000);
        require(DataGenerator.definedScale(scale), "scale 必须是 TPC-DS 预定义规模之一: " + Arrays.toString(DataGenerator.DEFINED_SCALES));
        seed = integer(generate.getOrDefault("seed", 42L), "seed", Long.MIN_VALUE, Long.MAX_VALUE);
        integer(generate.getOrDefault("sample_limit", 0L), "sample_limit", 0, 100);
        Object jar = generate.getOrDefault("jar", "");
        require(jar instanceof String && !((String) jar).matches("(?s).*[\\n\\r\\x00?#].*"), "jar 不能含控制字符、查询或片段");
        require(!((String) jar).matches("^[A-Za-z][A-Za-z0-9+.-]*://[^/]*@.*"), "jar 不能含凭据");
        cdc = object(config.get("cdc"));
        keys(cdc, "cdc", "profile", "delta_size", "profiles", "delta_sizes", "groups", "group_options",
                "schedule", "round_granularity", "lookback_days", "intensity", "inventory_policy");
        boolean shipmentInventory = cdc.containsKey("inventory_policy");
        require(!shipmentInventory || "shipment-v1".equals(cdc.get("inventory_policy")), "未知 inventory_policy");
        profiles.put("C-append", weights(Arrays.asList(100, 0, 0)));
        profiles.put("C-oltp", weights(Arrays.asList(80, 10, 10)));
        profiles.put("C-etl", weights(Arrays.asList(70, 20, 10)));
        profiles.put("C-scd", weights(Arrays.asList(20, 70, 10)));
        for (Map.Entry<String, Object> e : optional(cdc, "profiles").entrySet()) {
            name(e.getKey());
            require(!Arrays.asList("append", "upsert").contains(e.getKey()), "append/upsert 是保留模式");
            profiles.put(e.getKey(), weights(e.getValue()));
        }
        String[] defaults = {"0.001", "0.005", "0.01", "0.05", "0.10"};
        for (int i = 0; i < defaults.length; i++) { sizes.put("S" + (i + 1), new BigDecimal(defaults[i])); }
        for (Map.Entry<String, Object> e : optional(cdc, "delta_sizes").entrySet()) {
            name(e.getKey());
            Object value = e.getValue();
            BigDecimal size = ratio(e.getValue(), "delta_size", BigDecimal.ONE, false);
            sizes.put(e.getKey(), size);
        }
        // 全局强度 κ：预算 = floor(B_g × ρ_g × κ_r)，与 Python OdsConfig.budget 同一公式。
        // κ=0 是显式空数据批；delta_size 仍须为正，其他配置校验不变。
        BigDecimal globalIntensity = ratio(cdc.getOrDefault("intensity", "1"), "intensity", MAX_INTENSITY, true);
        require(cdc.get("groups") instanceof List, "groups 必须是非空数组");
        groups = new ArrayList<>();
        for (Object g : (List<?>) cdc.get("groups")) {
            String group = name(g);
            require(ENTITIES.contains(group) || channel(group) != null || group.equals("inventory"),
                    "不支持 CDC 组（静态/ZIP/E2 禁止独立增量）: " + group);
            require(!groups.contains(group), "重复 group: " + group);
            groups.add(group);
        }
        require(!groups.isEmpty(), "groups 不能为空");
        Collections.sort(groups);
        option(globalDefaults(), null);
        overrides(optional(cdc, "group_options"));
        Object granularityValue = cdc.getOrDefault("round_granularity", "day");
        require(Arrays.asList("day", "hour").contains(granularityValue), "round_granularity 仅支持 day/hour");
        String granularity = (String) granularityValue;
        require(!shipmentInventory || (granularity.equals("day") && groups.containsAll(Arrays.asList("inventory", "catalog_orders", "web_orders"))
                && !optional(cdc, "group_options").containsKey("inventory")), "shipment-v1 requires daily inventory, catalog_orders and web_orders without inventory overrides");
        long days = integer(cdc.getOrDefault("lookback_days", 7L), "lookback_days", 0, 365000);
        LocalDateTime[] window = window(batch, granularity, days);
        start = window[0]; end = window[1]; lookback = window[2];
        Map<String, Object> schedule = optional(cdc, "schedule");
        for (Map.Entry<String, Object> e : schedule.entrySet()) {
            require(e.getKey().matches("[1-9][0-9]*"), "schedule batch_id 必须为规范正整数字符串");
            long n;
            try { n = Long.parseLong(e.getKey()); }
            catch (NumberFormatException ex) { throw new IllegalArgumentException("schedule batch_id 溢出", ex); }
            window(n, granularity, days);
            Map<String, Object> entry = object(e.getValue());
            keys(entry, "schedule entry", "profile", "delta_size", "groups", "intensity");
            Map<String, Object> opts = new LinkedHashMap<>(entry);
            opts.remove("groups"); opts.remove("intensity");
            option(opts, null);
            if (entry.containsKey("intensity")) { ratio(entry.get("intensity"), "schedule intensity", MAX_INTENSITY, true); }
            overrides(optional(entry, "groups"));
            require(!shipmentInventory || !optional(entry, "groups").containsKey("inventory"), "shipment-v1 does not accept inventory overrides");
        }
        for (Map.Entry<String, Object> e : counts.entrySet()) { integer(e.getValue(), "baseline_counts." + e.getKey(), 0, Long.MAX_VALUE); }
        Map<String, Object> entry = optional(schedule, Long.toString(batch));
        BigDecimal intensity = entry.containsKey("intensity") ? ratio(entry.get("intensity"), "schedule intensity", MAX_INTENSITY, true) : globalIntensity;
        for (String group : groups) {
            require(counts.containsKey(group), "baseline_counts 缺少 " + group);
            String special = group.equals("inventory") ? "upsert" : group.endsWith("_returns") ? "append" : null;
            Map<String, Object> resolved = globalDefaults();
            if (special != null) { resolved.put("profile", special); }
            resolved.putAll(optional(optional(cdc, "group_options"), group));
            if (entry.containsKey("delta_size")) { resolved.put("delta_size", entry.get("delta_size")); }
            if (special == null && entry.containsKey("profile")) { resolved.put("profile", entry.get("profile")); }
            resolved.putAll(optional(optional(entry, "groups"), group));
            String profile = (String) resolved.get("profile");
            BigDecimal ratio = sizes.get(resolved.get("delta_size")).multiply(intensity);
            require(ratio.compareTo(BigDecimal.ONE) <= 0, "组 " + group + " 有效比例 ρ×κ 超过 1: " + ratio.toPlainString());
            long base = integer(counts.get(group), "baseline_count", 0, Long.MAX_VALUE);
            long total = BigDecimal.valueOf(base).multiply(ratio).toBigInteger().longValueExact();
            BigInteger[] w = special == null ? profiles.get(profile) : weights(Arrays.asList(1, 0, 0));
            if (resolved.containsKey("cadence")) {
                long[] cadence = tuple(resolved.get("cadence"), "cadence", 2, 1, 128);
                if (batch < cadence[0] || (batch - cadence[0]) % cadence[1] != 0) {
                    budgets.put(group, new Budget(0, w, "upsert".equals(special)));
                    continue;
                }
            }
            if (resolved.containsKey("fixed_counts")) {
                budgets.put(group, new Budget(tuple(resolved.get("fixed_counts"), "fixed_counts", 3, 0, Long.MAX_VALUE)));
            }
            else {
                budgets.put(group, new Budget(shipmentInventory && group.equals("inventory") ? 0 : total, w, "upsert".equals(special)));
            }
        }
    }

    private Map<String, Object> globalDefaults()
    {
        return map("profile", cdc.getOrDefault("profile", "C-etl"), "delta_size", cdc.getOrDefault("delta_size", "S3"));
    }

    private void overrides(Map<String, Object> values)
    {
        for (Map.Entry<String, Object> e : values.entrySet()) {
            require(groups.contains(e.getKey()), "组覆盖超出冻结 scope: " + e.getKey());
            option(object(e.getValue()), e.getKey());
        }
    }

    private void option(Map<String, Object> opts, String group)
    {
        keys(opts, "组配置", "profile", "delta_size", "cadence", "fixed_counts");
        if (opts.containsKey("cadence")) {
            require(group != null, "cadence requires a group");
            tuple(opts.get("cadence"), "cadence", 2, 1, 128);
        }
        if (opts.containsKey("fixed_counts")) {
            require(group != null && ENTITIES.contains(group), "fixed_counts requires an entity group");
            long[] fixed = tuple(opts.get("fixed_counts"), "fixed_counts", 3, 0, Long.MAX_VALUE);
            Math.addExact(Math.addExact(fixed[0], fixed[1]), fixed[2]);
        }
        if (opts.containsKey("delta_size")) { require(sizes.containsKey(name(opts.get("delta_size"))), "未知 delta_size"); }
        if (opts.containsKey("profile")) {
            String p = name(opts.get("profile"));
            String expected = "inventory".equals(group) ? "upsert" : group != null && group.endsWith("_returns") ? "append" : null;
            require(expected == null ? profiles.containsKey(p) : expected.equals(p), "组不支持 profile: " + p);
        }
    }

    private static LocalDateTime[] window(long batch, String granularity, long days)
    {
        try {
            long seconds = granularity.equals("day") ? 86400 : 3600;
            LocalDateTime start = BASE_END.plusSeconds(Math.multiplyExact(batch - 1, seconds));
            LocalDateTime end = start.plusSeconds(seconds), back = start.minusDays(days);
            require(back.getYear() >= 1 && end.getYear() <= 9999, "batch/lookback 超出 Python 日期范围");
            return new LocalDateTime[] {start, end, back};
        }
        catch (ArithmeticException | DateTimeException ex) { throw new IllegalArgumentException("batch/lookback 日期溢出", ex); }
    }

    public List<String> groups() { return Collections.unmodifiableList(groups); }

    public Map<String, Object> window() { return map("start", TIME.format(start), "end", TIME.format(end), "lookback_start", TIME.format(lookback)); }

    public static final class Budget
    {
        public final long total, insert, update, delete;
        final boolean upsert;
        Budget(long[] counts)
        {
            insert = counts[0]; update = counts[1]; delete = counts[2];
            total = Math.addExact(Math.addExact(insert, update), delete);
            upsert = false;
        }
        Budget(long total, BigInteger[] weights, boolean upsert)
        {
            this.total = total; this.upsert = upsert;
            BigInteger sum = weights[0].add(weights[1]).add(weights[2]);
            BigInteger[] remainder = new BigInteger[3];
            long[] counts = new long[3];
            long used = 0;
            for (int i = 0; i < 3; i++) {
                BigInteger[] qr = BigInteger.valueOf(total).multiply(weights[i]).divideAndRemainder(sum);
                counts[i] = qr[0].longValueExact(); remainder[i] = qr[1]; used += counts[i];
            }
            List<Integer> order = new ArrayList<>(Arrays.asList(0, 1, 2));
            order.sort((a, b) -> { int c = remainder[b].compareTo(remainder[a]); return c == 0 ? Integer.compare(a, b) : c; });
            for (int i = 0; i < total - used; i++) { counts[order.get(i)]++; }
            insert = counts[0]; update = counts[1]; delete = counts[2];
        }
        public Map<String, Object> logical() { return upsert ? map("UPSERT", total) : map("I", insert, "U", update, "D", delete); }
    }

    public static final class Channel
    {
        public final String name, head, line, returns, hp, lp, rp, hid, lid, rid, date, time, price;
        Channel(String name, String head, String line, String hp, String lp, String rp)
        {
            this.name = name; this.head = head; this.line = line; this.hp = hp; this.lp = lp; this.rp = rp;
            returns = "s_" + name + "_returns";
            String id = name.equals("store") ? "purchase_id" : "order_id";
            hid = hp + "_" + id; lid = lp + "_" + id; rid = rp + "_" + id;
            date = hp + (name.equals("store") ? "_purchase_date" : "_order_date");
            time = hp + (name.equals("store") ? "_purchase_time" : "_order_time");
            price = lp + (name.equals("store") ? "_sale_price" : "_sales_price");
        }
    }
    public static final List<Channel> CHANNELS = Collections.unmodifiableList(Arrays.asList(
            new Channel("store", "s_purchase", "s_purchase_lineitem", "purc", "plin", "sret"),
            new Channel("catalog", "s_catalog_order", "s_catalog_order_lineitem", "cord", "clin", "cret"),
            new Channel("web", "s_web_order", "s_web_order_lineitem", "word", "wlin", "wret")));
    public static Channel channel(String group) {
        for (Channel c : CHANNELS) { if (group.equals(c.name + "_orders") || group.equals(c.name + "_returns")) { return c; } }
        return null;
    }
    private static long[] tuple(Object value, String label, int size, long min, long max)
    {
        require(value instanceof List && ((List<?>) value).size() == size, label + " requires " + size + " integers");
        long[] result = new long[size];
        for (int i = 0; i < size; i++) { result[i] = integer(((List<?>) value).get(i), label, min, max); }
        return result;
    }

    static BigInteger[] weights(Object value) {
        require(value instanceof List && ((List<?>) value).size() == 3, "profile 需要三个严格整数权重");
        BigInteger[] result = new BigInteger[3];
        for (int i = 0; i < 3; i++) { result[i] = BigInteger.valueOf(integer(((List<?>) value).get(i), "profile 权重", 0, Long.MAX_VALUE)); }
        require(result[0].add(result[1]).add(result[2]).signum() > 0, "profile 权重总和必须为正");
        return result;
    }
    static BigDecimal ratio(Object value, String label, BigDecimal max, boolean allowZero) {
        require(value instanceof String || value instanceof BigDecimal || value instanceof Integer || value instanceof Long,
                label + " 需要精确 decimal 字符串，禁止 float/double");
        BigDecimal number;
        try { number = new BigDecimal(value.toString()); }
        catch (NumberFormatException ex) { throw new IllegalArgumentException(label + " 非法", ex); }
        require((allowZero ? number.signum() >= 0 : number.signum() > 0) && number.compareTo(max) <= 0,
                label + " 必须在 " + (allowZero ? "[0," : "(0,") + max.toPlainString() + "]");
        return number.signum() == 0 ? BigDecimal.ZERO : number;
    }
    public static long integer(Object value, String label, long min, long max) {
        require(value instanceof Long || value instanceof Integer || value instanceof Short || value instanceof Byte, label + " 必须是严格整数");
        long n = ((Number) value).longValue(); require(n >= min && n <= max, label + " 超出范围"); return n;
    }
    static String name(Object value) { require(value instanceof String && ((String) value).matches("[A-Za-z0-9_-]+"), "无效配置名称"); return (String) value; }
    public static Map<String, Object> object(Object value) {
        Map<String, Object> result = Schema.object(value);
        for (Object key : result.keySet()) { require(key instanceof String, "对象键必须是字符串"); }
        return result;
    }
    public static Map<String, Object> optional(Map<String, Object> value, String key) { return value.containsKey(key) ? object(value.get(key)) : Collections.emptyMap(); }
    public static Map<String, Object> map(Object... pairs) {
        Map<String, Object> result = new LinkedHashMap<>();
        for (int i = 0; i < pairs.length; i += 2) { result.put((String) pairs[i], pairs[i + 1]); }
        return result;
    }
    public static void keys(Map<String, Object> map, String label, String... allowed) {
        for (String k : map.keySet()) { require(Arrays.asList(allowed).contains(k), label + " 未知字段: " + k); }
    }
    public static void require(boolean condition, String message) { if (!condition) { throw new IllegalArgumentException(message); } }
}
