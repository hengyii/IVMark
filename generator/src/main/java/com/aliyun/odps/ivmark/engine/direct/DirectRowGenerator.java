// Copyright (c) 2026, Alibaba Cloud and its affiliates.
// SPDX-License-Identifier: Apache-2.0

package com.aliyun.odps.ivmark.engine.direct;

import com.aliyun.odps.ivmark.row.generator.EntityRowGenerator;
import com.aliyun.odps.ivmark.metadata.Schema;
import com.aliyun.odps.ivmark.row.SourceRow;

import com.aliyun.odps.ivmark.engine.Results;
import com.aliyun.odps.ivmark.engine.direct.DirectGenerationPlan.Cohort;
import com.aliyun.odps.ivmark.engine.Session;
import com.aliyun.odps.ivmark.metadata.Table;
import com.aliyun.odps.ivmark.row.TableRow;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import static com.aliyun.odps.ivmark.delta.DeltaConfig.*;
import static com.aliyun.odps.ivmark.engine.direct.DirectGenerationPlan.*;
import static com.aliyun.odps.ivmark.util.BusinessKeyGenerator.makeBusinessKey;

// Native intrinsic NULLs are retained, but the direct model disables the random NULL overlay.
final class DirectRowGenerator
{
    final DirectGenerationPlan p;
    private final Session staticSession;
    long entitySeeks, staticSeeks, rowSeeks, derivedCacheHits;
    // Eviction only discards seed-derived values; no current business state is cached.
    private final Map<String, Map<String, Object>> derived = new LinkedHashMap<String, Map<String, Object>>(64, 0.75f, true) {
        protected boolean removeEldestEntry(Map.Entry<String, Map<String, Object>> entry) { return size() > 64; }
    };
    DirectRowGenerator(DirectGenerationPlan plan)
    {
        p = plan;
        staticSession = Session.getDefaultSession().withScale(plan.scale).withModel(Table.Model.ODS);
    }

    int cachedRows() { return derived.size(); }
    private Map<String, Object> cached(String key)
    {
        Map<String, Object> value = derived.get(key);
        if (value == null) { return null; }
        derivedCacheHits++;
        return new LinkedHashMap<>(value);
    }
    private Map<String, Object> remember(String key, Map<String, Object> row)
    {
        derived.put(key, Collections.unmodifiableMap(new LinkedHashMap<>(row)));
        return row;
    }

    private long draw(String domain, long key, long counter, long bound) { return DirectRandom.value(p.seed, domain, key, counter, bound); }
    private String identity(long key) { return makeBusinessKey(key); }
    private String identity(String group, long virtualKey)
    {
        return identity(p.schema.table("s_" + group).scd ? scdBusinessNumber(virtualKey) : virtualKey);
    }
    private Map<String, Object> blank(String table)
    {
        Map<String, Object> row = new LinkedHashMap<>();
        for (Schema.Column c : p.schema.table(table).columns) {
            row.put(c.name, c.nullable ? null : c.type.equals("STRING") ? "" : c.type.equals("BIGINT") ? 0L : "0.00");
        }
        return row;
    }

    private Map<String, Object> audit(String table, Map<String, Object> row, String domain, int born, int changed,
            String op, String group, long event, int line, boolean physicalNew)
    {
        if (p.schema.table(table).columns.stream().noneMatch(column -> column.audit)) {
            rowSeeks++;
            return p.schema.table(table).validate(row);
        }
        String created = born == 0 ? "2003-03-31T23:59:59" : TIME.format(p.windows[born].start);
        String modified = changed == 0 ? "2003-03-31T23:59:59" : TIME.format(p.windows[changed].start);
        row.put("gmt_create", physicalNew ? modified : created);
        row.put("gmt_modified", modified);
        row.put("batch_id", (long) changed);
        row.put("source_sequence", p.sequence(table, group, event, line, changed));
        row.put("op_type", op);
        row.put("source_null_mask", SourceRow.nullMask(domain, 0));
        rowSeeks++;
        return p.schema.table(table).validate(row);
    }

    private long ref(String group, long key, String role, LocalDateTime time)
    {
        return p.groups.get(group).reference(draw("ref/" + role, key, 0, Long.MAX_VALUE), time);
    }
    private long version(String group, long key, LocalDateTime time)
    {
        return 1 + p.groups.get(group).cohort(key).revision(key, p.eventBatch(time));
    }
    private void binding(Map<String, Object> row, String field, String versionField, String group, long key, LocalDateTime time)
    {
        long parent = ref(group, key, field, time);
        row.put(field, identity(group, parent));
        if (versionField != null) { row.put(versionField, version(group, parent, time)); }
    }

    private Map<String, Object> nativeAttributes(String group, long key)
    {
        String cacheKey = "native/" + group + "/" + key;
        Map<String, Object> value = cached(cacheKey);
        if (value != null) { return value; }
        entitySeeks++;
        List<SourceRow> generated = EntityRowGenerator.generateAttributes("s_" + group, p.scale,
                new Random(DirectRandom.mix(DirectRandom.domain(p.seed, group) ^ key)));
        for (SourceRow r : generated) { if (r.getTargetTable().get().getName().equals("s_" + group)) { return remember(cacheKey, new LinkedHashMap<>(r.values())); } }
        throw new IllegalStateException("Missing native entity attribute kernel: " + group);
    }

    private static long latest(long revision, int scenario, int period)
    {
        long first = scenario + 1;
        return revision < first ? 0 : first + period * ((revision - first) / period);
    }
    private String cents(long n) { return BigDecimal.valueOf(n, 2).toPlainString(); }
    private static BigDecimal cents(BigDecimal value) { return value.setScale(2, java.math.RoundingMode.DOWN); }
    private static String money(BigDecimal value) { return cents(value).toPlainString(); }

    Map<String, Object> entity(String group, long key, int batch)
    {
        Cohort c = p.groups.get(group).cohort(key);
        require(c.birth <= batch, "Object not yet born");
        long revision = c.revision(key, batch);
        int changed = c.changed(key, batch);
        boolean tombstone = c.retired(key, batch);
        if (tombstone) {
            require(p.schema.table("s_" + group).scd, "Deleted non-SCD object");
            changed = c.retiredAt(key, batch); revision = c.revision(key, changed - 1);
        }
        return entityVersion(group, key, revision, changed, tombstone);
    }

    Map<String, Object> entityVersion(String group, long key, long revision, int changed, boolean tombstone)
    {
        String table = "s_" + group;
        Schema.Spec spec = p.schema.table(table);
        Cohort c = p.groups.get(group).cohort(key);
        Map<String, Object> row = nativeAttributes(group, key);
        for (String field : spec.businessKey) { row.put(field, identity(group, key)); }
        LocalDateTime time = p.birthTime(c.birth);
        LocalDateTime dateTime = c.birth == 0 ? BASELINE_START : time;
        for (Schema.Column field : spec.columns) {
            if (!"date".equals(field.generationRole)) { continue; }
            row.put(field.name, field.name.contains("closed_date") ? null :
                    field.name.endsWith("end_date") ? BASE_END.plusDays(MAX_HORIZON).toLocalDate().toString() : dateTime.toLocalDate().toString());
        }
        switch (group) {
            case "item":
                row.put("item_list_price", cents(1000 + draw("item-price", key, 0, 5000) + latest(revision, 0, 2)));
                row.put("item_wholesale_cost", cents(500 + draw("item-cost", key, 0, 400) + latest(revision, 0, 2) / 2));
                row.put("item_color", "color-" + draw("item-color", key, 0, 7) + "-" + latest(revision, 1, 2));
                row.put("product_ref", product(key, 1 + revision + (tombstone ? 1 : 0), changed).get("snapshot_id"));
                break;
            case "store":
                row.put("stor_employees", 100 + draw("employees", key, 0, 100) + latest(revision, 0, 2));
                row.put("stor_floor_space", 50000 + draw("floor", key, 0, 50000) + latest(revision, 0, 2) * 100);
                row.put("stor_store_manager", "manager-" + key + "-" + latest(revision, 1, 2));
                organisation(row, group, key); break;
            case "call_center":
                row.put("call_center_employees", 10 + draw("employees", key, 0, 100) + latest(revision, 0, 2));
                row.put("call_center_sq_ft", ((Long) row.get("call_center_employees")) * 200);
                row.put("call_center_manager", "manager-" + key + "-" + latest(revision, 1, 2));
                organisation(row, group, key); break;
            case "web_site":
                row.put("wsit_tax_percentage", cents(draw("site-tax", key, 0, 10) + latest(revision, 0, 2) % 10));
                row.put("wsit_site_manager", "manager-" + key + "-" + latest(revision, 1, 2));
                organisation(row, group, key); break;
            case "web_page":
                row.put("wpag_link_cnt", 5 + draw("page-links", key, 0, 10) + latest(revision, 0, 2));
                row.put("wpag_char_cnt", ((Long) row.get("wpag_link_cnt")) * 200);
                row.put("wpag_image_cnt", 1 + draw("page-images", key, 0, 5) + latest(revision, 1, 2));
                binding(row, "customer_id", null, "customer", key, time); break;
            case "warehouse": row.put("wrhs_warehouse_sq_ft", 50000 + draw("warehouse-area", key, 0, 50000) + revision * 100); break;
            case "customer_address":
                row.put("cadr_street_number", 1 + draw("street", key, 0, 1000) + latest(revision, 0, 2));
                row.put("cadr_suitnumber", "suite-" + key + "-" + latest(revision, 1, 2)); break;
            case "catalog_page":
                row.put("cpag_catalog_number", key); row.put("cpag_catalog_page_number", 1L); row.put("cpag_id", identity(key));
                row.put("cpag_description", "catalog-" + key + "-revision-" + revision); break;
            case "promotion":
                row.put("prom_cost", cents(10000 + draw("promotion-cost", key, 0, 50000) + latest(revision, 0, 2)));
                row.put("prom_channel_email", latest(revision, 1, 2) % 4 == 0 ? "Y" : "N");
                binding(row, "item_id", "source_item_version", "item", key, dateTime.toLocalDate().atStartOfDay()); break;
            case "customer":
                row.put("cust_email_address", "customer" + key + "r" + latest(revision, 0, 2) + "@example.invalid");
                row.put("cust_preffered_flag", latest(revision, 1, 2) % 4 == 0 ? "Y" : "N");
                customerContext(row, key, time); break;
            default: throw new IllegalArgumentException("Unimplemented direct entity: " + group);
        }
        if (spec.scd) {
            row.put("source_version", 1 + revision + (tombstone ? 1 : 0));
            row.put("effective_from_raw", changed == 0 ? "1900-01-01T00:00:00" : TIME.format(p.windows[changed].start));
            row.put("source_valid_to_raw", null);
        }
        long event = key;
        return audit(table, row, spec.generator, c.birth, changed, tombstone ? "D" : revision == 0 ? "I" : "U", group, event, 0, spec.scd);
    }

    private void organisation(Map<String, Object> row, String group, long key)
    {
        Map<String, Object> market = sharedGraph("s_market", 1 + draw("organisation/" + group + "/market", key, 0, p.dictionaryCounts.get("s_market")));
        row.put("market_ref", market.get("snapshot_id"));
        if (!group.equals("web_site")) { row.put("division_ref", sharedGraph("s_division", 1 + draw("organisation/" + group + "/division", key, 0, p.dictionaryCounts.get("s_division"))).get("snapshot_id")); }
        row.put("company_ref", sharedGraph("s_company", 1 + draw("organisation/" + group + "/company", key, 0, p.dictionaryCounts.get("s_company"))).get("snapshot_id"));
        if (group.equals("store")) {
            row.put("stor_market_id", market.get("market_id")); row.put("stor_geography_class", market.get("market_class")); row.put("stor_market_manager", market.get("market_manager"));
        }
    }

    private void customerContext(Map<String, Object> row, long key, LocalDateTime time)
    {
        long address = ref("customer_address", key, "current_address_id", time);
        Map<String, Object> a = entity("customer_address", address, p.eventBatch(time));
        row.put("current_address_id", identity(address));
        String[] target = {"street_number", "suite_number", "street_name1", "street_name2", "street_type", "city", "zip", "county", "state", "country", "loc_type"};
        String[] source = {"street_number", "suitnumber", "street_name1", "street_name2", "street_type", "city", "zip", "county", "state", "country", "location_type"};
        for (int i = 0; i < source.length; i++) { row.put("cust_" + target[i], a.get(i == source.length - 1 ? source[i] : "cadr_" + source[i])); }
        long demographics = 1 + draw("customer-demographics", key, 0, p.staticCounts.get("customer_demographics"));
        long household = 1 + draw("customer-household", key, 0, p.staticCounts.get("household_demographics"));
        Map<String, Object> d = staticRow("customer_demographics", demographics), h = staticRow("household_demographics", household);
        row.put("current_demographics_id", demographics); row.put("current_household_id", household);
        String[] dst = {"gender", "marital_status", "educ_status", "credit_rating", "purch_est", "depend_cnt", "depend_emp_cnt", "depend_college_cnt"};
        String[] src = {"gender", "marital_status", "education_status", "credit_rating", "purchase_estimate", "dep_count", "dep_employed_count", "dep_college_count"};
        for (int i = 0; i < src.length; i++) { row.put("cust_" + dst[i], d.get("cd_" + src[i])); }
        row.put("cust_buy_potential", h.get("hd_buy_potential")); row.put("cust_vehicle_cnt", h.get("hd_vehicle_count"));
    }

    private Map<String, Object> snapshotId(String table, Map<String, Object> row)
    {
        row.put("snapshot_id", Schema.sha256(p.schema.table(table).snapshotPayload(row).getBytes(StandardCharsets.UTF_8)));
        return row;
    }

    Map<String, Object> sharedGraph(String table, long ordinal)
    {
        require(p.dictionaryCounts.containsKey(table) && ordinal > 0 && ordinal <= p.dictionaryCounts.get(table), "Dictionary ordinal outside frozen domain");
        String cacheKey = "dictionary/" + table + "/" + ordinal;
        Map<String, Object> value = cached(cacheKey);
        if (value != null) { rowSeeks++; return value; }
        Map<String, Object> row = blank(table);
        String owner = p.schema.table(table).group, name = table.substring(2);
        row.put("source_domain", p.schema.table("s_" + owner).generator.toLowerCase(java.util.Locale.ROOT));
        row.put(name + "_id", ordinal);
        if (table.equals("s_market")) {
            row.put("market_class", "direct"); row.put("market_description", "market-" + ordinal); row.put("market_manager", "market-manager-" + ordinal);
        }
        else { row.put(name + "_name", name + "-" + ordinal); }
        if (table.equals("s_class")) { row.put("category_ref", sharedGraph("s_category", 1 + (ordinal - 1) % p.dictionaryCounts.get("s_category")).get("snapshot_id")); }
        if (table.equals("s_brand")) { row.put("class_ref", sharedGraph("s_class", 1 + (ordinal - 1) % p.dictionaryCounts.get("s_class")).get("snapshot_id")); }
        return remember(cacheKey, audit(table, snapshotId(table, row), p.schema.table("s_" + owner).generator, 0, 0, "I", "dictionary", ordinal, 0, true));
    }

    Map<String, Object> product(long key, long version, int changed)
    {
        Map<String, Object> row = blank("s_product");
        long brand = 1 + draw("brand", key, 0, p.dictionaryCounts.get("s_brand"));
        long cls = 1 + (brand - 1) % p.dictionaryCounts.get("s_class");
        long category = 1 + (cls - 1) % p.dictionaryCounts.get("s_category");
        row.put("source_domain", "item"); row.put("item_id", identity("item", key)); row.put("source_version", version); row.put("product_name", "product-item-" + key);
        row.put("category_ref", sharedGraph("s_category", category).get("snapshot_id"));
        row.put("class_ref", sharedGraph("s_class", cls).get("snapshot_id"));
        row.put("brand_ref", sharedGraph("s_brand", brand).get("snapshot_id"));
        row.put("manufacturer_ref", sharedGraph("s_manufacturer", 1 + draw("manufacturer", key, 0, p.dictionaryCounts.get("s_manufacturer"))).get("snapshot_id"));
        Cohort c = p.groups.get("item").cohort(key);
        return audit("s_product", snapshotId("s_product", row), "ITEM", c.birth, changed, "I", "item", key, 0, true);
    }

    Map<String, Object> staticRow(String table, long ordinal)
    {
        long n = p.staticStart(table) + ordinal - 1;
        require(ordinal > 0 && ordinal <= p.staticCounts.get(table), "Static key out of domain");
        String cacheKey = "static/" + table + "/" + ordinal;
        Map<String, Object> value = cached(cacheKey);
        if (value != null) { rowSeeks++; return value; }
        Table target = Table.getTable(table, Table.Model.ODS);
        staticSeeks++;
        List<TableRow> rows = Results.constructResults(target, n, n, staticSession).typedIterator(p.seed).next().result.getRowAndChildRows();
        Map<String, Object> row = new LinkedHashMap<>(((SourceRow) rows.get(0)).values());
        if (p.sample > 0 && table.equals("household_demographics")) { row.put("hd_income_band_sk", 1 + (ordinal - 1) % p.staticCounts.get("income_band")); }
        return remember(cacheKey, audit(table, row, p.schema.table(table).generator, 0, 0, "I", "static", ordinal, 0, false));
    }

    private void party(Map<String, Object> row, String prefix, long key, String customerField, LocalDateTime time)
    {
        long customer = ref("customer", key, customerField, time);
        row.put(customerField, identity(customer));
        row.put(prefix + "demographics_id", 1 + draw("customer-demographics", customer, 0, p.staticCounts.get("customer_demographics")));
        row.put(prefix + "household_id", 1 + draw("customer-household", customer, 0, p.staticCounts.get("household_demographics")));
        row.put(prefix + "address_id", identity(ref("customer_address", customer, "current_address_id", time)));
    }

    private long eventClock(String domain, long key, long counter, int birth)
    {
        long start = birth == 0 ? 0 : p.windows[birth].start.toLocalTime().toSecondOfDay();
        long span = birth == 0 ? p.staticCounts.get("time_dim") : java.time.Duration.between(p.windows[birth].start, p.windows[birth].end).getSeconds();
        span = Math.min(span, p.staticCounts.get("time_dim") - start);
        return start + draw(domain, key, counter, span);
    }

    private long orderClock(Cohort cohort, long key)
    {
        if (cohort.baselineBucket < 0) { return eventClock("order-time", key, 0, cohort.birth); }
        long start = cohort.time().toLocalTime().toSecondOfDay(), unit = 3600;
        long span = Math.min(unit, p.staticCounts.get("time_dim") - start);
        return start + draw("order-time", key, 0, span);
    }
    private LocalDateTime orderTime(Cohort cohort, long key)
    {
        return cohort.time().toLocalDate().atStartOfDay().plusSeconds(orderClock(cohort, key));
    }

    Map<String, Object> head(Channel c, long key, int batch)
    {
        Cohort cohort = p.groups.get(c.name + "_orders").cohort(key);
        Map<String, Object> row = blank(c.head);
        LocalDateTime time = orderTime(cohort, key);
        row.put(c.hid, key); row.put(c.date, time.toLocalDate().toString());
        row.put(c.time, (long) time.toLocalTime().toSecondOfDay());
        if (c.name.equals("store")) {
            binding(row, "purc_store_id", "source_store_version", "store", key, time);
            party(row, "", key, "purc_customer_id", time);
        }
        else {
            party(row, "bill_", key, c.hp + "_bill_customer_id", time);
            party(row, "ship_", key, c.hp + "_ship_customer_id", time);
            if (c.name.equals("catalog")) { binding(row, "cord_call_center_id", "source_call_center_version", "call_center", key, time); }
        }
        int changed = cohort.changed(key, batch);
        return audit(c.head, row, p.schema.table(c.head).generator, cohort.birth, changed, changed == cohort.birth ? "I" : "U", c.name + "_orders", cohort.event(key, batch), 0, false);
    }

    private static long saleCounter(long key, int line) { return DirectRandom.mix(key ^ line); }

    private long saleQuantity(long key, int line, long revision)
    {
        long quantityRevision = latest(revision, 1, 3);
        return 1 + (draw("sale-quantity", key, line, 20) + quantityRevision / 3 + (quantityRevision > 0 ? 1 : 0)) % 100;
    }

    void shipmentDemand(Channel channel, Cohort cohort, long key, ShipmentSink sink)
    {
        LocalDateTime time = orderTime(cohort, key);
        int count = lineCount(channel, cohort.lineOrdinal(key));
        for (int line = 1; line <= count; line++) {
            long counter = saleCounter(key, line);
            sink.accept(ref("item", counter, channel.lp + "_item_id", time),
                    ref("warehouse", counter, channel.lp + "_warehouse_id", time), saleQuantity(key, line, 0));
        }
    }

    interface ShipmentSink { void accept(long item, long warehouse, long quantity); }

    Map<String, Object> sale(Channel c, long key, int line, int batch)
    {
        Cohort cohort = p.groups.get(c.name + "_orders").cohort(key);
        require(line >= 1 && line <= lineCount(c, cohort.lineOrdinal(key)), "Invalid sale line number");
        Map<String, Object> row = blank(c.line);
        LocalDateTime time = orderTime(cohort, key);
        row.put(c.lid, key); row.put(c.lp + "_line_number", (long) line);
        long itemCounter = saleCounter(key, line);
        binding(row, c.lp + "_item_id", "source_item_version", "item", itemCounter, time);
        binding(row, c.lp + "_promotion_id", null, "promotion", itemCounter, time);
        long revision = cohort.revision(key, batch);
        long priceRevision = latest(revision, 0, 3), couponRevision = latest(revision, 2, 3);
        long quantity = saleQuantity(key, line, revision);
        BigDecimal price = BigDecimal.valueOf(1000 + draw("sale-price", key, line, 4000) + priceRevision, 2);
        row.put(c.lp + "_quantity", quantity); row.put(c.price, price.toPlainString());
        row.put("wholesale_cost", cents(500 + draw("sale-cost", key, line, 300)));
        row.put("list_price", "100.00"); row.put("tax_percentage", cents(draw("sale-tax", key, line, 10)));
        BigDecimal gross = price.multiply(BigDecimal.valueOf(quantity));
        row.put(c.lp + "_coupon_amt", money(gross.multiply(BigDecimal.valueOf(couponRevision == 0 ? 0 : 1 + couponRevision / 3, 2))));
        if (!c.name.equals("store")) {
            binding(row, c.lp + "_warehouse_id", null, "warehouse", itemCounter, time);
            row.put(c.lp + "_ship_date", time.toLocalDate().toString()); row.put(c.lp + "_ship_cost", "1.00");
            row.put("ship_mode_id", identity(1 + draw("ship-mode", key, line, p.staticCounts.get("ship_mode"))));
            if (c.name.equals("web")) {
                binding(row, "wlin_web_page_id", "source_web_page_version", "web_page", itemCounter, time);
                binding(row, "web_site_id", "source_web_site_version", "web_site", itemCounter, time);
            }
            else {
                long page = ref("catalog_page", itemCounter, "page", time);
                row.put("clin_catalog_number", page); row.put("clin_catalog_page_number", 1L);
            }
        }
        int changed = cohort.changed(key, batch);
        return audit(c.line, row, p.schema.table(c.line).generator, cohort.birth, changed, changed == cohort.birth ? "I" : "U", c.name + "_orders", cohort.event(key, batch), line, false);
    }

    Map<String, Object> returned(Channel c, long key, int line, int batch)
    {
        Cohort cohort = p.groups.get(c.name + "_orders").cohort(key);
        int born = cohort.returns.born(key, line, batch);
        require(born >= 0 && !cohort.retired(key, batch), "Return absent or parent deleted");
        Map<String, Object> row = blank(c.returns), sale = sale(c, key, line, batch), head = head(c, key, batch);
        row.put(c.rid, c.name.equals("store") ? Long.toString(key) : key);
        row.put(c.rp + "_line_number", (long) line);
        row.put(c.rp + "_item_id", sale.get(c.lp + "_item_id")); row.put("source_item_version", sale.get("source_item_version"));
        LocalDateTime time = born == 0 ? cohort.time() : p.windows[born].start;
        row.put(c.rp + "_return_date", time.toLocalDate().toString());
        long clock;
        if (born == 0) {
            long soldClock = (Long) head.get(c.time);
            clock = soldClock + draw("return-time", key, line, p.staticCounts.get("time_dim") - soldClock);
        }
        else { clock = eventClock("return-time", key, line, born); }
        time = time.toLocalDate().atStartOfDay().plusSeconds(clock);
        row.put(c.rp + "_return_time", String.format(java.util.Locale.ROOT, "%02d:%02d:%02d", clock / 3600, clock / 60 % 60, clock % 60));
        row.put(c.rp + "_reason_id", identity(1 + draw("return-reason", key, line, p.staticCounts.get("reason"))));
        if (c.name.equals("store")) {
            binding(row, "sret_store_id", "source_store_version", "store", key ^ line, time);
            row.put("sret_customer_id", head.get("purc_customer_id")); row.put("sret_ticket_number", Long.toString(key));
            for (String field : new String[] {"demographics_id", "household_id", "address_id"}) { row.put(field, head.get(field)); }
        }
        else {
            row.put(c.rp + "_return_customer_id", head.get(c.hp + "_ship_customer_id"));
            row.put(c.rp + "_refund_customer_id", head.get(c.hp + "_bill_customer_id"));
            for (String field : new String[] {"demographics_id", "household_id", "address_id"}) {
                row.put("return_" + field, head.get("ship_" + field)); row.put("refund_" + field, head.get("bill_" + field));
            }
            if (c.name.equals("catalog")) {
                row.put("cret_call_center_id", head.get("cord_call_center_id")); row.put("source_call_center_version", head.get("source_call_center_version"));
                row.put("cret_shipmode_id", sale.get("ship_mode_id")); row.put("cret_catalog_page_id", identity((Long) sale.get("clin_catalog_number")));
                row.put("cret_warehouse_id", sale.get("clin_warehouse_id"));
            }
            else {
                row.put("web_page_id", sale.get("wlin_web_page_id")); row.put("source_web_page_version", sale.get("source_web_page_version"));
                row.put("wret_web_site_id", sale.get("web_site_id"));
            }
        }
        Map<String, Object> originalSale = sale(c, key, line, born);
        long quantity = Math.min(1 + draw("return-quantity", key, line, 20), (Long) originalSale.get(c.lp + "_quantity"));
        BigDecimal amount = new BigDecimal(sale.get(c.price).toString()).multiply(BigDecimal.valueOf(quantity));
        row.put(c.rp + "_return_qty", quantity); row.put(c.rp + "_return_amt", money(amount));
        row.put(c.rp + "_return_tax", money(amount.multiply(new BigDecimal(sale.get("tax_percentage").toString()))));
        row.put(c.rp + "_return_fee", "1.00"); row.put(c.rp + "_return_ship_cost", "1.00");
        BigDecimal cash = cents(amount.multiply(new BigDecimal("0.30"))), reversed = cents(amount.multiply(new BigDecimal("0.20")));
        row.put(c.rp + "_refunded_cash", cash.toPlainString()); row.put(c.rp + "_reversed_charge", reversed.toPlainString());
        String credit = c.name.equals("store") ? "store_credit" : c.name.equals("catalog") ? "merchant_credit" : "account_credit";
        row.put(c.rp + "_" + credit, money(amount.subtract(cash).subtract(reversed)));
        // Quantity cannot shrink within H; only unit-price changes republish existing refunds.
        long priceRevision = latest(cohort.revision(key, batch), 0, 3);
        int changed = born;
        if (priceRevision > 0) {
            for (int b = batch; b > born; b--) {
                if (cohort.updated(key, b) && cohort.revision(key, b) == priceRevision) { changed = b; break; }
            }
        }
        return audit(c.returns, row, p.schema.table(c.returns).generator, born, changed, changed == born ? "I" : "U", c.name + "_orders", key, line, false);
    }

    Map<String, Object> baselineStock(long ordinal)
    {
        long itemCount = p.groups.get("item").baseline, pair = ordinal % p.stockPairs;
        long item = id(0, 1 + pair % itemCount), warehouse = id(0, 1 + pair / itemCount);
        LocalDate day = BASE_DATE.minusDays(ordinal / p.stockPairs);
        return stockRow(item, warehouse, day, 0, ordinal + 1, 0, draw("stock/" + day, pair, 0, 90000));
    }

    Map<String, Object> stock(DirectGenerationPlan.StockDay day, long rank, int changed, int born)
    {
        long pair = day.pair(rank);
        LocalDateTime time = day.date.atStartOfDay();
        long item = p.groups.get("item").referenceByRank(pair % day.itemCount, time);
        long warehouse = p.groups.get("warehouse").referenceByRank(pair / day.itemCount, time);
        return stockRow(item, warehouse, day.date, changed, id(day.firstBatch, rank + 1), born,
                draw("stock/" + day.date, pair, 0, 90000) + changed);
    }

    long openingStock(long item, long warehouse)
    {
        if (item >= ID_STRIDE || warehouse >= ID_STRIDE) { return 0; }
        long pair = (warehouse - 1) * p.groups.get("item").baseline + item - 1;
        return pair < p.stockBaseCount() ? draw("stock/" + BASE_DATE, pair, 0, 90000) : 0;
    }

    Map<String, Object> shipmentStock(long item, long warehouse, int batch, long rank, long quantity)
    {
        return stockRow(item, warehouse, p.windows[batch].start.toLocalDate(), batch, id(batch, rank + 1), batch, quantity);
    }

    private Map<String, Object> stockRow(long item, long warehouse, LocalDate date, int changed, long event, int born, long quantity)
    {
        Map<String, Object> row = blank("s_inventory");
        row.put("invn_item_id", identity("item", item)); row.put("invn_warehouse_id", identity(warehouse)); row.put("invn_date", date.toString());
        row.put("source_item_version", version("item", item, date.atStartOfDay()));
        row.put("invn_qty_on_hand", quantity);
        return audit("s_inventory", row, "INVENTORY", born, changed, born == changed ? "I" : "U", "inventory", event, 0, false);
    }
}
