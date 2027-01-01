package com.aliyun.odps.ivmark.row.generator;

import com.aliyun.odps.ivmark.row.SourceRow;

import com.aliyun.odps.ivmark.engine.Session;
import com.aliyun.odps.ivmark.generator.GeneratorColumn;
import com.aliyun.odps.ivmark.metadata.Table;
import com.aliyun.odps.ivmark.random.RandomNumberStreamImpl;
import com.aliyun.odps.ivmark.row.TableRow;
import com.aliyun.odps.ivmark.type.Address;
import com.aliyun.odps.ivmark.type.Date;
import com.aliyun.odps.ivmark.type.Decimal;
import com.aliyun.odps.ivmark.distribution.CategoriesDistribution;
import com.aliyun.odps.ivmark.distribution.CategoryClassDistributions.CategoryClass;
import com.aliyun.odps.ivmark.distribution.ItemsDistributions;
import java.util.*;
import static com.aliyun.odps.ivmark.metadata.Table.*;
import static com.aliyun.odps.ivmark.generator.ItemGeneratorColumn.*;
import static com.aliyun.odps.ivmark.generator.StoreGeneratorColumn.*;
import static com.aliyun.odps.ivmark.generator.CallCenterGeneratorColumn.*;
import static com.aliyun.odps.ivmark.generator.WebSiteGeneratorColumn.*;
import static com.aliyun.odps.ivmark.generator.WebPageGeneratorColumn.*;
import static com.aliyun.odps.ivmark.generator.CustomerGeneratorColumn.*;
import static com.aliyun.odps.ivmark.generator.CustomerAddressGeneratorColumn.*;
import static com.aliyun.odps.ivmark.generator.CatalogPageGeneratorColumn.*;
import static com.aliyun.odps.ivmark.generator.PromotionGeneratorColumn.*;
import static com.aliyun.odps.ivmark.generator.WarehouseGeneratorColumn.*;
import static com.aliyun.odps.ivmark.generator.InventoryGeneratorColumn.*;
import static com.aliyun.odps.ivmark.distribution.NamesDistributions.*;
import static com.aliyun.odps.ivmark.distribution.NamesDistributions.FirstNamesWeights.*;
import static com.aliyun.odps.ivmark.distribution.CallCenterDistributions.*;
import static com.aliyun.odps.ivmark.distribution.EnglishDistributions.SYLLABLES_DISTRIBUTION;
import static com.aliyun.odps.ivmark.random.RandomValueGenerator.*;
import static com.aliyun.odps.ivmark.type.Date.*;
import static com.aliyun.odps.ivmark.util.BusinessKeyGenerator.makeBusinessKey;

/** 按原随机流生成源实体；历史状态只含源属性，不构造仓库业务行。 */
public final class EntityRowGenerator extends AbstractTableRowGenerator
{
    public EntityRowGenerator(Table table, Session session, long seed) { super(table, session, seed); }

    public static List<SourceRow> generateAttributes(String table, long scale, Random random)
    {
        Session session = Session.getDefaultSession().withScale(scale).withModel(Table.Model.ODS);
        Table target = Table.getTable(table, Table.Model.ODS);
        long ordinal = 1 + Math.floorMod(random.nextLong(), session.getScaling().getRowCount(target));
        if (com.aliyun.odps.ivmark.metadata.Schema.getInstance().table(table).scd) {
            ordinal -= AbstractTableRowGenerator.version(ordinal) - 1;
        }
        long seed = 1 + random.nextInt(Integer.MAX_VALUE - 1);
        List<SourceRow> result = new ArrayList<>();
        for (TableRow value : com.aliyun.odps.ivmark.engine.Results.constructResults(target, ordinal, ordinal, session)
                .typedIterator(seed).next().result.getRowAndChildRows()) {
            result.add((SourceRow) value);
        }
        return result;
    }

    @Override protected List<TableRow> generate(long number)
    {
        List<TableRow> output = new ArrayList<>();
        switch (algorithm) {
            case ITEM: item(output); break;
            case STORE: store(output); break;
            case CALL_CENTER: callCenter(output); break;
            case WEB_SITE: webSite(output); break;
            case WEB_PAGE: webPage(output); break;
            case CUSTOMER: customer(output); break;
            case CUSTOMER_ADDRESS: customerAddress(output); break;
            case CATALOG_PAGE: catalogPage(output); break;
            case PROMOTION: promotion(output); break;
            case WAREHOUSE: warehouse(output); break;
            case INVENTORY: inventory(output); break;
            default: throw new IllegalArgumentException("不是原生实体根: " + table);
        }
        return output;
    }

    private String person(GeneratorColumn column)
    {
        return pickRandomFirstName(session.isSexist() ? MALE_FREQUENCY : GENERAL_FREQUENCY, rng(column)) + " " + pickRandomLastName(rng(column));
    }
    private String text(int min, int max, GeneratorColumn column) { return generateRandomText(min, max, rng(column)); }
    private Decimal decimal(int min, int max, GeneratorColumn column)
    {
        return generateUniformRandomDecimal(new Decimal(min, 2), new Decimal(max, 2), rng(column));
    }
    private void put(Map<String, Object> values, String field, GeneratorColumn column, Object value)
    {
        values.put(field, nullable(column, value));
    }

    private void item(List<TableRow> out)
    {
        nulls(I_NULLS);
        List<Integer> managerRange = ItemsDistributions.pickRandomManagerIdRange(ItemsDistributions.IdWeights.UNIFIED, rng(I_MANAGER_ID));
        long manager = key(managerRange.get(0), managerRange.get(1), I_MANAGER_ID);
        Map<String, Object> r = fields();
        scd(r, "item_item_id", I_SCD);
        put(r, "item_item_description", I_ITEM_DESC, change("description", text(1, 200, I_ITEM_DESC)));
        List<Decimal> range = com.aliyun.odps.ivmark.distribution.ItemCurrentPriceDistribution.pickRandomCurrentPriceRange(rng(I_CURRENT_PRICE));
        Decimal price = fresh("price", generateUniformRandomDecimal(range.get(0), range.get(1), rng(I_CURRENT_PRICE)));
        put(r, "item_list_price", I_CURRENT_PRICE, price);
        put(r, "item_wholesale_cost", I_WHOLESALE_COST, change("wholesale", Decimal.multiply(price, decimal(30, 90, I_WHOLESALE_COST))));
        int categoryIndex = CategoriesDistribution.pickRandomIndex(rng(I_CATEGORY));
        int categoryId = categoryIndex + 1;
        CategoryClass cls = com.aliyun.odps.ivmark.distribution.CategoryClassDistributions.pickRandomCategoryClass(categoryIndex, rng(I_CLASS));
        long classId = change("class_id", cls.getId());
        long brandOrdinal = rowNumber % cls.getBrandCount() + 1;
        String brandName = generateWord(categoryId * 10 + cls.getId(), 45, ItemsDistributions.BRAND_SYLLABLES_DISTRIBUTION) + " #" + brandOrdinal;
        long brandId = change("brand_id", brandOrdinal + (categoryId * 1000 + cls.getId()) * 1000);
        put(r, "item_size", I_SIZE, fresh("size", ItemsDistributions.pickRandomSize(CategoriesDistribution.getHasSizeAtIndex(categoryIndex) == 0 ? ItemsDistributions.SizeWeights.NO_SIZE : ItemsDistributions.SizeWeights.SIZED, rng(I_SIZE))));
        List<Integer> manufacturers = ItemsDistributions.pickRandomManufactIdRange(ItemsDistributions.IdWeights.UNIFIED, rng(I_MANUFACT_ID));
        long manufacturerId = change("manufacturer_id", (long) integer(manufacturers.get(0), manufacturers.get(1), I_MANUFACT_ID));
        String manufacturerName = change("manufacturer_name", generateWord(manufacturerId, 50, SYLLABLES_DISTRIBUTION));
        String formulation = generateRandomCharset(DIGITS, 20, 20, rng(I_FORMULATION));
        String color = ItemsDistributions.pickRandomColor(ItemsDistributions.ColorsWeights.SKEWED, rng(I_FORMULATION));
        int at = integer(0, formulation.length() - color.length() - 1, I_FORMULATION);
        formulation = new StringBuilder(formulation).replace(at, at + color.length(), color).toString();
        put(r, "item_formulation", I_FORMULATION, change("formulation", formulation));
        put(r, "item_color", I_COLOR, ItemsDistributions.pickRandomColor(ItemsDistributions.ColorsWeights.SKEWED, rng(I_COLOR)));
        put(r, "item_units", I_UNITS, ItemsDistributions.pickRandomUnit(rng(I_UNITS)));
        put(r, "item_container", I_CONTAINER, "Unknown");
        put(r, "item_manager_id", I_MANAGER_ID, manager);
        String category = snapshot(S_CATEGORY, fields("category_id", nullable(I_CATEGORY_ID, categoryId), "category_name", nullable(I_CATEGORY, CategoriesDistribution.getCategoryAtIndex(categoryIndex))), out);
        String classRef = snapshot(S_CLASS, fields("category_ref", category, "class_id", nullable(I_CLASS_ID, classId), "class_name", nullable(I_CLASS, cls.getName())), out);
        String brand = snapshot(S_BRAND, fields("class_ref", classRef, "brand_id", nullable(I_BRAND_ID, brandId), "brand_name", nullable(I_BRAND, brandName)), out);
        String manufacturer = snapshot(S_MANUFACTURER, fields("manufacturer_id", nullable(I_MANUFACT_ID, manufacturerId), "manufacturer_name", nullable(I_MANUFACT, manufacturerName)), out);
        String product = snapshot(S_PRODUCT, fields("item_id", r.get("item_item_id"), "source_version", version(rowNumber),
                "product_name", nullable(I_PRODUCT_NAME, generateWord(rowNumber, 50, SYLLABLES_DISTRIBUTION)),
                "category_ref", category, "class_ref", classRef, "brand_ref", brand, "manufacturer_ref", manufacturer), out);
        r.put("product_ref", product);
        join(I_PROMO_SK, PROMOTION, 1);
        integer(1, 100, I_PROMO_SK);
        out.add(row(S_ITEM, r));
    }

    private void store(List<TableRow> out)
    {
        nulls(W_STORE_NULLS);
        Map<String, Object> r = fields(); scd(r, "stor_store_id", W_STORE_SCD);
        int probability = integer(1, 100, W_STORE_CLOSED_DATE_ID);
        int days = integer(5, 500, W_STORE_CLOSED_DATE_ID);
        put(r, "stor_closed_date", W_STORE_CLOSED_DATE_ID, date(change("closed", probability < 30 ? (long) JULIAN_DATE_MINIMUM + days : -1L)));
        put(r, "stor_name", W_STORE_NAME, change("name", generateWord(rowNumber, 5, SYLLABLES_DISTRIBUTION)));
        put(r, "stor_employees", W_STORE_EMPLOYEES, change("employees", integer(200, 300, W_STORE_EMPLOYEES)));
        put(r, "stor_floor_space", W_STORE_FLOOR_SPACE, change("floor", integer(5000000, 10000000, W_STORE_FLOOR_SPACE)));
        put(r, "stor_hours", W_STORE_HOURS, fresh("hours", pickRandomCallCenterHours(rng(W_STORE_HOURS))));
        put(r, "stor_store_manager", W_STORE_MANAGER, change("manager", person(W_STORE_MANAGER)));
        int marketId = change("market_id", integer(1, 10, W_STORE_MARKET_ID));
        put(r, "stor_market_id", W_STORE_MARKET_ID, marketId);
        put(r, "stor_tax_percentage", W_STORE_TAX_PERCENTAGE, change("tax", decimal(0, 11, W_STORE_TAX_PERCENTAGE)));
        String geography = fresh("geography", "Unknown");
        put(r, "stor_geography_class", W_STORE_GEOGRAPHY_CLASS, geography);
        String description = change("market_description", text(15, 100, W_STORE_MARKET_DESC));
        String manager = change("market_manager", person(W_STORE_MARKET_MANAGER));
        put(r, "stor_market_manager", W_STORE_MARKET_MANAGER, manager);
        changeFlags >>= 4;
        Address a = changingAddress(Address.makeAddressForColumn(STORE, rng(W_STORE_ADDRESS), session.getScaling()));
        maskedAddress(r, a, "W_STORE_ADDRESS_");
        r.put("market_ref", snapshot(S_MARKET, fields("market_id", nullable(W_STORE_MARKET_ID, marketId), "market_class", nullable(W_STORE_GEOGRAPHY_CLASS, geography),
                "market_description", nullable(W_STORE_MARKET_DESC, description), "market_manager", nullable(W_STORE_MARKET_MANAGER, manager)), out));
        r.put("division_ref", snapshot(S_DIVISION, fields("division_id", nullable(W_STORE_DIVISION_ID, 1), "division_name", nullable(W_STORE_DIVISION_NAME, "Unknown")), out));
        r.put("company_ref", snapshot(S_COMPANY, fields("company_id", nullable(W_STORE_COMPANY_ID, 1), "company_name", nullable(W_STORE_COMPANY_NAME, "Unknown")), out));
        out.add(row(S_STORE, r));
    }

    private Address changingAddress(Address a)
    {
        changeFlags >>= 2;
        int gmt = change("address_gmt", a.getGmtOffset());
        changeFlags >>= 4;
        int street = change("address_number", a.getStreetNumber());
        int zip = change("address_zip", a.getZip());
        return new Address(a.getSuiteNumber(), street, a.getStreetName1(), a.getStreetName2(), a.getStreetType(), a.getCity(), a.getCounty(), a.getState(), a.getCountry(), zip, gmt);
    }

    private void maskedAddress(Map<String, Object> r, Address a, String prefix)
    {
        address(r, a);
        String[] fields = {"street_number", "street_name", "street_type", "suite_number", "city", "county", "state", "zip", "country", "gmt_offset"};
        String[] suffixes = prefix.equals("CC_") ? new String[] {"STREET_NUMBER", "STREET_NAME", "STREET_TYPE", "SUITE_NUMBER", "CITY", "COUNTY", "STATE", "ZIP", "COUNTRY", "GMT_OFFSET"}
                : new String[] {"STREET_NUM", "STREET_NAME1", "STREET_TYPE", "SUITE_NUM", "CITY", "COUNTY", "STATE", "ZIP", "COUNTRY", "GMT_OFFSET"};
        for (int i = 0; i < fields.length; i++) {
            GeneratorColumn found = null;
            for (GeneratorColumn column : algorithm.getGeneratorColumns()) { if (column.toString().equals(prefix + suffixes[i])) { found = column; break; } }
            if (found == null) { throw new IllegalStateException("缺少地址随机列: " + prefix + suffixes[i]); }
            r.put(fields[i], nullable(found, r.get(fields[i])));
        }
    }

    private void callCenter(List<TableRow> out)
    {
        nulls(CC_NULLS);
        Map<String, Object> r = fields(); scd(r, "call_center_id", CC_SCD);
        if (newKey) {
            history.put("open", (long) JULIAN_DATA_START_DATE - 23 - integer(-365, 0, CC_OPEN_DATE_ID));
            long suffix = rowNumber / getNumberOfCallCenters();
            history.put("name", getCallCenterAtIndex((int) (rowNumber % getNumberOfCallCenters())) + (suffix == 0 ? "" : "_" + suffix));
            history.put("address", Address.makeAddressForColumn(CALL_CENTER, rng(CC_ADDRESS), session.getScaling()));
        }
        put(r, "call_open_date", CC_OPEN_DATE_ID, date((Long) history.get("open")));
        r.put("call_closed_date", null);
        put(r, "call_center_name", CC_NAME, history.get("name"));
        put(r, "call_center_class", CC_CLASS, fresh("class", pickRandomCallCenterClass(rng(CC_CLASS))));
        long scale = (long) Math.ceil(session.getScaling().getScale());
        long maximum = Math.multiplyExact(7L, Math.multiplyExact(scale, scale));
        // 旧 int 可表达的范围使用原采样；大规模只拓宽上界和乘法，不产生负雇员数。
        long employees = change("employees", maximum <= Integer.MAX_VALUE ? (long) integer(1, (int) maximum, CC_EMPLOYEES) : key(1, maximum, CC_EMPLOYEES));
        put(r, "call_center_employees", CC_EMPLOYEES, employees);
        put(r, "call_center_sq_ft", CC_SQ_FT, change("area", Math.multiplyExact((long) integer(100, 700, CC_SQ_FT), employees)));
        put(r, "call_center_hours", CC_HOURS, fresh("hours", pickRandomCallCenterHours(rng(CC_HOURS))));
        put(r, "call_center_manager", CC_MANAGER, change("manager", person(CC_MANAGER)));
        int marketId = change("market_id", integer(1, 6, CC_MARKET_ID));
        String marketClass = change("market_class", text(20, 50, CC_MARKET_CLASS));
        String description = change("market_description", text(20, 100, CC_MARKET_DESC));
        String manager = change("market_manager", person(CC_MARKET_MANAGER));
        int companyId = change("company_id", integer(1, 6, CC_COMPANY));
        int divisionId = change("division_id", integer(1, 6, CC_COMPANY));
        String divisionName = change("division_name", generateWord(divisionId, 50, SYLLABLES_DISTRIBUTION));
        String companyName = change("company_name", generateWord(companyId, 10, SYLLABLES_DISTRIBUTION));
        put(r, "call_center_tax_percentage", CC_TAX_PERCENTAGE, change("tax", decimal(0, 12, CC_TAX_PERCENTAGE)));
        maskedAddress(r, (Address) history.get("address"), "CC_");
        r.put("market_ref", snapshot(S_MARKET, fields("market_id", nullable(CC_MARKET_ID, marketId), "market_class", nullable(CC_MARKET_CLASS, marketClass),
                "market_description", nullable(CC_MARKET_DESC, description), "market_manager", nullable(CC_MARKET_MANAGER, manager)), out));
        r.put("division_ref", snapshot(S_DIVISION, fields("division_id", nullable(CC_DIVISION, divisionId), "division_name", nullable(CC_DIVISION_NAME, divisionName)), out));
        r.put("company_ref", snapshot(S_COMPANY, fields("company_id", nullable(CC_COMPANY, companyId), "company_name", nullable(CC_COMPANY_NAME, companyName)), out));
        out.add(row(S_CALL_CENTER, r));
    }

    private void webSite(List<TableRow> out)
    {
        nulls(WEB_NULLS);
        Map<String, Object> r = fields(); scd(r, "wsit_web_site_id", WEB_SCD);
        if (newKey) {
            history.put("open", join(WEB_OPEN_DATE, DATE_DIM, rowNumber));
            long close = join(WEB_CLOSE_DATE, DATE_DIM, rowNumber);
            long end = com.aliyun.odps.ivmark.util.SlowlyChangingDimensionUtils.computeScdKey(WEB_SITE, rowNumber).getEndDate();
            history.put("closed", close > end ? -1L : close);
            history.put("name", "site_" + rowNumber / 6);
        }
        put(r, "wsit_open_date", WEB_OPEN_DATE, date((Long) history.get("open")));
        put(r, "wsit_closed_date", WEB_CLOSE_DATE, date((Long) history.get("closed")));
        put(r, "wsit_site_name", WEB_NAME, history.get("name"));
        put(r, "wsit_site_class", WEB_CLASS, "Unknown");
        put(r, "wsit_site_manager", WEB_MANAGER, change("manager", person(WEB_MANAGER)));
        int marketId = change("market_id", integer(1, 6, WEB_MARKET_ID));
        String marketClass = change("market_class", generateRandomText(20, 50,
                ((RandomNumberStreamImpl) rng(WEB_MARKET_CLASS)).withIsolatedOverflow()));
        String description = change("market_description", text(20, 100, WEB_MARKET_DESC));
        String manager = change("market_manager", person(WEB_MARKET_MANAGER));
        int companyId = change("company_id", integer(1, 6, WEB_COMPANY_ID));
        String companyName = change("company_name", generateWord(companyId, 100, SYLLABLES_DISTRIBUTION));
        maskedAddress(r, changingAddress(Address.makeAddressForColumn(WEB_SITE, rng(WEB_ADDRESS), session.getScaling())), "WEB_ADDRESS_");
        put(r, "wsit_tax_percentage", WEB_TAX_PERCENTAGE, change("tax", decimal(0, 12, WEB_TAX_PERCENTAGE)));
        r.put("market_ref", snapshot(S_MARKET, fields("market_id", nullable(WEB_MARKET_ID, marketId), "market_class", nullable(WEB_MARKET_CLASS, marketClass),
                "market_description", nullable(WEB_MARKET_DESC, description), "market_manager", nullable(WEB_MARKET_MANAGER, manager)), out));
        r.put("company_ref", snapshot(S_COMPANY, fields("company_id", nullable(WEB_COMPANY_ID, companyId), "company_name", nullable(WEB_COMPANY_NAME, companyName)), out));
        out.add(row(S_WEB_SITE, r));
    }

    private void webPage(List<TableRow> out)
    {
        nulls(WP_NULLS);
        Map<String, Object> r = fields(); scd(r, "wpag_web_page_id", WP_SCD);
        put(r, "wpag_create_date", WP_CREATION_DATE_SK, date(change("created", join(WP_CREATION_DATE_SK, DATE_DIM, rowNumber))));
        put(r, "wpag_access_date", WP_ACCESS_DATE_SK, date(change("accessed", (long) JULIAN_TODAYS_DATE - integer(0, 100, WP_ACCESS_DATE_SK))));
        boolean auto = change("auto", integer(0, 99, WP_AUTOGEN_FLAG) < 30);
        put(r, "wpag_autogen_flag", WP_AUTOGEN_FLAG, yes(auto));
        long customer = change("customer", join(WP_CUSTOMER_SK, CUSTOMER, 1));
        put(r, "customer_id", WP_CUSTOMER_SK, businessKey(CUSTOMER, auto ? customer : -1));
        put(r, "wpag_url", WP_URL, fresh("url", generateRandomUrl(rng(WP_URL))));
        put(r, "wpag_type", WP_TYPE, fresh("type", com.aliyun.odps.ivmark.distribution.WebPageUseDistribution.pickRandomWebPageUseType(rng(WP_TYPE))));
        int links = change("links", integer(2, 25, WP_LINK_COUNT));
        int images = change("images", integer(1, 7, WP_IMAGE_COUNT));
        int ads = change("ads", integer(0, 4, WP_MAX_AD_COUNT));
        int chars = change("chars", integer(links * 125 + images * 50, links * 300 + images * 150, WP_CHAR_COUNT));
        put(r, "wpag_link_cnt", WP_LINK_COUNT, links); put(r, "wpag_image_cnt", WP_IMAGE_COUNT, images);
        put(r, "wpag_max_ad_cnt", WP_MAX_AD_COUNT, ads); put(r, "wpag_char_cnt", WP_CHAR_COUNT, chars);
        out.add(row(S_WEB_PAGE, r));
    }

    private void customerAddress(List<TableRow> out)
    {
        nulls(CA_NULLS);
        Address a = Address.makeAddressForColumn(CUSTOMER_ADDRESS, rng(CA_ADDRESS), session.getScaling());
        String location = com.aliyun.odps.ivmark.distribution.LocationTypesDistribution.pickRandomLocationType(rng(CA_LOCATION_TYPE), com.aliyun.odps.ivmark.distribution.LocationTypesDistribution.LocationTypeWeights.UNIFORM);
        Map<String, Object> raw = fields("cadr_address_id", makeBusinessKey(rowNumber), "cadr_street_number", a.getStreetNumber(),
                "cadr_street_name1", a.getStreetName1(), "cadr_street_name2", a.getStreetName2(), "cadr_street_type", a.getStreetType(),
                "cadr_suitnumber", a.getSuiteNumber(), "cadr_city", a.getCity(), "cadr_county", a.getCounty(), "cadr_state", a.getState(),
                "cadr_zip", String.format(Locale.ROOT, "%05d", a.getZip()), "cadr_country", a.getCountry(), "gmt_offset", a.getGmtOffset(), "location_type", location);
        row(S_CUSTOMER_ADDRESS, raw);
        Map<String, Object> r = new LinkedHashMap<>(raw);
        String[] names = {"cadr_street_number", "cadr_street_name1", "cadr_street_name2", "cadr_street_type", "cadr_suitnumber", "cadr_city", "cadr_county", "cadr_state", "cadr_zip", "cadr_country", "gmt_offset", "location_type"};
        GeneratorColumn[] columns = {CA_ADDRESS_STREET_NUM, CA_ADDRESS_STREET_NAME, CA_ADDRESS_STREET_NAME, CA_ADDRESS_STREET_TYPE, CA_ADDRESS_SUITE_NUM, CA_ADDRESS_CITY, CA_ADDRESS_COUNTY, CA_ADDRESS_STATE, CA_ADDRESS_ZIP, CA_ADDRESS_COUNTRY, CA_ADDRESS_GMT_OFFSET, CA_LOCATION_TYPE};
        for (int i = 0; i < names.length; i++) { put(r, names[i], columns[i], r.get(names[i])); }
        out.add(new SourceRow(S_CUSTOMER_ADDRESS, r, raw));
    }

    private void customer(List<TableRow> out)
    {
        boolean preferred = integer(1, 100, C_PREFERRED_CUST_FLAG) < 50;
        long household = join(C_CURRENT_HDEMO_SK, HOUSEHOLD_DEMOGRAPHICS, 1);
        long demo = join(C_CURRENT_CDEMO_SK, CUSTOMER_DEMOGRAPHICS, 1);
        long address = join(C_CURRENT_ADDR_SK, CUSTOMER_ADDRESS, rowNumber);
        int nameIndex = pickRandomIndex(GENERAL_FREQUENCY, rng(C_FIRST_NAME));
        String first = getFirstNameFromIndex(nameIndex), last = pickRandomLastName(rng(C_LAST_NAME));
        String salutation = pickRandomSalutation(getWeightForIndex(nameIndex, FEMALE_FREQUENCY) == 0 ? SalutationsWeights.MALE : SalutationsWeights.FEMALE, rng(C_SALUTATION));
        Date birth = generateUniformRandomDate(new Date(1924, 1, 1), new Date(1992, 12, 31), rng(C_BIRTH_DAY));
        String email = generateRandomEmail(first, last, rng(C_EMAIL_ADDRESS));
        Date today = Date.fromJulianDays(JULIAN_TODAYS_DATE);
        Date review = generateUniformRandomDate(Date.fromJulianDays(JULIAN_TODAYS_DATE - 365), today, rng(C_LAST_REVIEW_DATE));
        Date sale = generateUniformRandomDate(Date.fromJulianDays(JULIAN_TODAYS_DATE - 3650), today, rng(C_FIRST_SALES_DATE_ID));
        String country = com.aliyun.odps.ivmark.distribution.AddressDistributions.pickRandomCountry(rng(C_BIRTH_COUNTRY));
        nulls(C_NULLS);
        Map<String, Object> r = fields("cust_customer_id", makeBusinessKey(rowNumber), "cust_birth_date", birth.toString(),
                "cust_login_id", null, "cust_last_login_chg_date", null, "cust_primary_machine_id", null, "cust_secondary_machine_id", null,
                "cust_annual_income", null, "current_address_id", makeBusinessKey(address), "current_demographics_id", demo, "current_household_id", household);
        put(r, "cust_salutation", C_SALUTATION, salutation); put(r, "cust_first_name", C_FIRST_NAME, first); put(r, "cust_last_name", C_LAST_NAME, last);
        put(r, "cust_preffered_flag", C_PREFERRED_CUST_FLAG, yes(preferred)); put(r, "cust_email_address", C_EMAIL_ADDRESS, email);
        put(r, "cust_birth_country", C_BIRTH_COUNTRY, country); put(r, "cust_last_review_date", C_LAST_REVIEW_DATE, review.toString());
        put(r, "cust_first_purchase_date", C_FIRST_SALES_DATE_ID, sale.toString());
        put(r, "cust_first_shipto_date", C_FIRST_SHIPTO_DATE_ID, date(Date.toJulianDays(sale) + 30));
        Map<String, Object> a = lookup(S_CUSTOMER_ADDRESS, address), d = lookup(CUSTOMER_DEMOGRAPHICS, demo), h = lookup(HOUSEHOLD_DEMOGRAPHICS, household);
        r.putAll(fields("cust_street_number", a.get("cadr_street_number"), "cust_suite_number", a.get("cadr_suitnumber"),
                "cust_street_name1", a.get("cadr_street_name1"), "cust_street_name2", a.get("cadr_street_name2"), "cust_street_type", a.get("cadr_street_type"),
                "cust_city", a.get("cadr_city"), "cust_zip", a.get("cadr_zip"), "cust_county", a.get("cadr_county"), "cust_state", a.get("cadr_state"),
                "cust_country", a.get("cadr_country"), "cust_loc_type", a.get("location_type"), "cust_gender", d.get("cd_gender"),
                "cust_marital_status", d.get("cd_marital_status"), "cust_educ_status", d.get("cd_education_status"), "cust_credit_rating", d.get("cd_credit_rating"),
                "cust_purch_est", d.get("cd_purchase_estimate"), "cust_buy_potential", h.get("hd_buy_potential"), "cust_depend_cnt", d.get("cd_dep_count"),
                "cust_depend_emp_cnt", d.get("cd_dep_employed_count"), "cust_depend_college_cnt", d.get("cd_dep_college_count"), "cust_vehicle_cnt", h.get("hd_vehicle_count")));
        out.add(row(S_CUSTOMER, r));
    }

    private void catalogPage(List<TableRow> out)
    {
        nulls(CP_NULLS);
        long maximum = (session.getScaling().getRowCount(CATALOG_PAGE) / 18) / (DATE_MAXIMUM.getYear() - DATE_MINIMUM.getYear() + 2);
        long catalog = (rowNumber - 1) / maximum + 1, page = (rowNumber - 1) % maximum + 1;
        int interval = (int) ((catalog - 1) % 18);
        int duration = interval < 2 ? 182 : interval < 6 ? 91 : 30;
        int offset = (interval < 2 ? interval : interval < 6 ? interval - 2 : interval - 6) * duration;
        long start = JULIAN_DATA_START_DATE + offset + ((catalog - 1) / 18) * 365;
        Map<String, Object> r = fields("cpag_catalog_number", catalog, "cpag_catalog_page_number", page, "cpag_id", makeBusinessKey(rowNumber));
        put(r, "cpag_department", CP_DEPARTMENT, "DEPARTMENT"); put(r, "cpag_start_date", CP_START_DATE_ID, date(start));
        put(r, "cpag_end_date", CP_END_DATE_ID, date(start + duration - 1)); put(r, "cpag_description", CP_DESCRIPTION, text(50, 99, CP_DESCRIPTION));
        put(r, "cpag_type", CP_TYPE, interval < 2 ? "bi-annual" : interval < 6 ? "quarterly" : "monthly");
        out.add(row(S_CATALOG_PAGE, r));
    }

    private void promotion(List<TableRow> out)
    {
        nulls(P_NULLS);
        long earliestItem = baselineScdKey(ITEM, 1, session.getScaling()).getStartDate();
        int minimum = Math.toIntExact(Math.max((long) JULIAN_DATE_MINIMUM - 720, earliestItem));
        int maximum = JULIAN_DATE_MINIMUM + 100;
        if (minimum > maximum) { throw new IllegalStateException("ODS_PROMOTION_DATE_RANGE"); }
        // Sample the eligible intersection directly, using the original one-draw date budget.
        long start = integer(minimum, maximum, P_START_DATE_ID);
        long end = start + integer(1, 60, P_END_DATE_ID);
        long item = join(P_ITEM_SK, ITEM, start);
        Map<String, Object> r = fields("prom_promotion_id", makeBusinessKey(rowNumber), "prom_discount_pct", null,
                "prom_start_date", date(start), "prom_end_date", date(end));
        put(r, "prom_promotion_name", P_PROMO_NAME, generateWord(rowNumber, 5, SYLLABLES_DISTRIBUTION));
        put(r, "prom_cost", P_COST, new Decimal(100000, 2)); put(r, "prom_response_target", P_RESPONSE_TARGET, "1");
        int flags = integer(0, 511, P_CHANNEL_DMAIL);
        GeneratorColumn[] channels = {P_CHANNEL_DMAIL, P_CHANNEL_EMAIL, P_CHANNEL_CATALOG, P_CHANNEL_TV, P_CHANNEL_RADIO, P_CHANNEL_PRESS, P_CHANNEL_EVENT, P_CHANNEL_DEMO, P_DISCOUNT_ACTIVE};
        String[] names = {"dmail", "email", "catalog", "tv", "radio", "press", "event", "demo", "discount_active"};
        for (int i = 0; i < channels.length; i++) {
            put(r, i == 8 ? "prom_discount_active" : "prom_channel_" + names[i], channels[i], yes((flags & 1) != 0));
            flags <<= 1;
        }
        put(r, "prom_channel_details", P_CHANNEL_DETAILS, text(20, 60, P_CHANNEL_DETAILS)); put(r, "prom_purpose", P_PURPOSE, "Unknown");
        // Preserve raw temporal inputs; DWD null semantics remain in the separate source mask.
        r.putAll(fields("item_id", businessKey(ITEM, item), "source_item_version", version(item)));
        out.add(row(S_PROMOTION, r));
    }

    private void warehouse(List<TableRow> out)
    {
        nulls(W_NULLS);
        Map<String, Object> r = fields("wrhs_warehouse_id", makeBusinessKey(rowNumber));
        put(r, "wrhs_warehouse_desc", W_WAREHOUSE_NAME, text(10, 20, W_WAREHOUSE_NAME));
        put(r, "wrhs_warehouse_sq_ft", W_WAREHOUSE_SQ_FT, integer(50000, 1000000, W_WAREHOUSE_SQ_FT));
        maskedAddress(r, Address.makeAddressForColumn(WAREHOUSE, rng(W_WAREHOUSE_ADDRESS), session.getScaling()), "W_ADDRESS_");
        out.add(row(S_WAREHOUSE, r));
    }

    private void inventory(List<TableRow> out)
    {
        nulls(INV_NULLS);
        long count = session.getScaling().getIdCount(ITEM);
        long item = baselineSurrogateKey((rowNumber - 1) % count + 1, JULIAN_DATE_MAXIMUM, ITEM, session.getScaling());
        out.add(row(S_INVENTORY, fields("invn_warehouse_id", makeBusinessKey((rowNumber - 1) / count + 1), "invn_item_id", businessKey(ITEM, item),
                "source_item_version", version(item), "invn_date", date(JULIAN_DATE_MAXIMUM), "invn_qty_on_hand", nullable(INV_QUANTITY_ON_HAND, integer(0, 1000, INV_QUANTITY_ON_HAND)))));
    }
}
