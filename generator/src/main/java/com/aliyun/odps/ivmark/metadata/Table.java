/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.aliyun.odps.ivmark.metadata;

import com.aliyun.odps.ivmark.column.Column;
import com.aliyun.odps.ivmark.generator.*;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.stream.Collectors;

import static com.aliyun.odps.ivmark.metadata.ScalingInfo.ScalingModel.*;
import static java.util.Objects.requireNonNull;

/** Source-table identities and the inherited algorithm domains they require. */
public enum Table
{
    CALL_CENTER(true, true, 100, 0xB, CallCenterGeneratorColumn.values(), new ScalingInfo(0, LOGARITHMIC, new int[] {0, 3, 12, 15, 18, 21, 24, 27, 30, 30}, 0)),
    CATALOG_PAGE(false, false, 200, 0x3, CatalogPageGeneratorColumn.values(), new ScalingInfo(0, STATIC, new int[] {0, 11718, 12000, 20400, 26000, 30000, 36000, 40000, 46000, 50000}, 0)),
    CATALOG_RETURNS(false, false, 400, 0x10007, CatalogReturnsGeneratorColumn.values(), new ScalingInfo(4, LINEAR, new int[] {0, 16, 160, 1600, 4800, 16000, 48000, 160000, 480000, 1600000}, 0)),
    CATALOG_SALES(false, false, 100, 0x28000, CatalogSalesGeneratorColumn.values(), new ScalingInfo(4, LINEAR, new int[] {0, 16, 160, 1600, 4800, 16000, 48000, 160000, 480000, 1600000}, 0)),
    CUSTOMER(false, false, 700, 0x13, CustomerGeneratorColumn.values(), new ScalingInfo(3, LOGARITHMIC, new int[] {0, 100, 500, 2000, 5000, 12000, 30000, 65000, 80000, 100000}, 0)),
    CUSTOMER_ADDRESS(false, false, 600, 0x3, CustomerAddressGeneratorColumn.values(), new ScalingInfo(3, LOGARITHMIC, new int[] {0, 50, 250, 1000, 2500, 6000, 15000, 32500, 40000, 50000}, 0)),
    CUSTOMER_DEMOGRAPHICS(false, false, 0, 0x1, CustomerDemographicsGeneratorColumn.values(), new ScalingInfo(2, STATIC, new int[] {0, 19208, 19208, 19208, 19208, 19208, 19208, 19208, 19208, 19208}, 0)),
    DATE_DIM(false, false, 0, 0x3, DateDimGeneratorColumn.values(), new ScalingInfo(0, STATIC, new int[] {0, 73049, 73049, 73049, 73049, 73049, 73049, 73049, 73049, 73049}, 0)),
    HOUSEHOLD_DEMOGRAPHICS(false, false, 0, 0x1, HouseholdDemographicsGeneratorColumn.values(), new ScalingInfo(0, STATIC, new int[] {0, 7200, 7200, 7200, 7200, 7200, 7200, 7200, 7200, 7200}, 0)),
    INCOME_BAND(false, false, 0, 0x1, IncomeBandGeneratorColumn.values(), new ScalingInfo(0, STATIC, new int[] {0, 20, 20, 20, 20, 20, 20, 20, 20, 20}, 0)),
    INVENTORY(false, false, 0, 0x7, InventoryGeneratorColumn.values(), new ScalingInfo(0, LOGARITHMIC, new int[10], 0)),
    ITEM(false, true, 50, 0xB, ItemGeneratorColumn.values(), new ScalingInfo(3, LOGARITHMIC, new int[] {0, 9, 51, 102, 132, 150, 180, 201, 231, 251}, 0)),
    PROMOTION(false, false, 200, 0x3, PromotionGeneratorColumn.values(), new ScalingInfo(0, LOGARITHMIC, new int[] {0, 300, 500, 1000, 1300, 1500, 1800, 2000, 2300, 2500}, 0)),
    REASON(false, false, 0, 0x3, ReasonGeneratorColumn.values(), new ScalingInfo(0, LOGARITHMIC, new int[] {0, 35, 45, 55, 60, 65, 67, 70, 72, 75}, 0)),
    SHIP_MODE(false, false, 0, 0x3, ShipModeGeneratorColumn.values(), new ScalingInfo(0, STATIC, new int[] {0, 20, 20, 20, 20, 20, 20, 20, 20, 20}, 0)),
    STORE(true, true, 100, 0xB, StoreGeneratorColumn.values(), new ScalingInfo(0, LOGARITHMIC, new int[] {0, 6, 51, 201, 402, 501, 675, 750, 852, 951}, 0)),
    STORE_RETURNS(false, false, 700, 0x204, StoreReturnsGeneratorColumn.values(), new ScalingInfo(4, LINEAR, new int[] {0, 24, 240, 2400, 7200, 24000, 72000, 240000, 720000, 2400000}, 0)),
    STORE_SALES(false, false, 900, 0x204, StoreSalesGeneratorColumn.values(), new ScalingInfo(4, LINEAR, new int[] {0, 24, 240, 2400, 7200, 24000, 72000, 240000, 720000, 2400000}, 0)),
    TIME_DIM(false, false, 0, 0x3, TimeDimGeneratorColumn.values(), new ScalingInfo(0, STATIC, new int[] {0, 86400, 86400, 86400, 86400, 86400, 86400, 86400, 86400, 86400}, 0)),
    WAREHOUSE(true, false, 200, 0x3, WarehouseGeneratorColumn.values(), new ScalingInfo(0, LOGARITHMIC, new int[] {0, 5, 10, 15, 17, 20, 22, 25, 27, 30}, 0)),
    WEB_PAGE(false, true, 250, 0xB, WebPageGeneratorColumn.values(), new ScalingInfo(0, LOGARITHMIC, new int[] {0, 30, 100, 1020, 1302, 1500, 1800, 2001, 2301, 2502}, 0)),
    WEB_RETURNS(false, false, 900, 0x2004, WebReturnsGeneratorColumn.values(), new ScalingInfo(3, LINEAR, new int[] {0, 60, 600, 6000, 18000, 60000, 180000, 600000, 1800000, 6000000}, 0)),
    WEB_SALES(false, false, 5, 0x20008, WebSalesGeneratorColumn.values(), new ScalingInfo(3, LINEAR, new int[] {0, 60, 600, 6000, 18000, 60000, 180000, 600000, 1800000, 6000000}, 0)),
    WEB_SITE(true, true, 100, 0xB, WebSiteGeneratorColumn.values(), new ScalingInfo(0, LOGARITHMIC, new int[] {0, 15, 21, 12, 21, 27, 33, 39, 42, 48}, 0)),

    S_BRAND(ITEM), S_CUSTOMER_ADDRESS(CUSTOMER_ADDRESS), S_CALL_CENTER(CALL_CENTER),
    S_CATALOG_ORDER(CATALOG_SALES), S_CATALOG_ORDER_LINEITEM(CATALOG_SALES), S_CATALOG_PAGE(CATALOG_PAGE),
    S_CATALOG_RETURNS(CATALOG_SALES), S_CATEGORY(ITEM), S_CLASS(ITEM), S_COMPANY(STORE),
    S_CUSTOMER(CUSTOMER), S_DIVISION(STORE), S_INVENTORY(INVENTORY), S_ITEM(ITEM),
    S_MANUFACTURER(ITEM), S_MARKET(STORE), S_PRODUCT(ITEM), S_PROMOTION(PROMOTION),
    S_PURCHASE(STORE_SALES), S_PURCHASE_LINEITEM(STORE_SALES), S_STORE(STORE), S_STORE_RETURNS(STORE_SALES),
    S_WAREHOUSE(WAREHOUSE), S_WEB_ORDER(WEB_SALES), S_WEB_ORDER_LINEITEM(WEB_SALES), S_WEB_PAGE(WEB_PAGE),
    S_WEB_RETURNS(WEB_SALES), S_WEB_SITE(WEB_SITE),
    // Independent ZIP algorithm/mask identity, not an output-table placeholder.
    S_ZIPG(false, false, 0, 0, new GeneratorColumn[0], new ScalingInfo(0, STATIC, new int[10], 0)),
    S_ZIP_TO_GMT(S_ZIPG);

    public enum Model { ODS }

    private final Table algorithmTable;
    private final boolean small;
    private final boolean history;
    private final int nullBasisPoints;
    private final long notNullBitMap;
    private final GeneratorColumn[] generatorColumns;
    private final ScalingInfo scalingInfo;

    Table(boolean small, boolean history, int nullBasisPoints, long notNullBitMap, GeneratorColumn[] columns, ScalingInfo scalingInfo)
    {
        this.algorithmTable = null;
        this.small = small;
        this.history = history;
        this.nullBasisPoints = nullBasisPoints;
        this.notNullBitMap = notNullBitMap;
        this.generatorColumns = columns;
        this.scalingInfo = scalingInfo;
    }

    Table(Table algorithmTable)
    {
        this.algorithmTable = algorithmTable;
        this.small = false;
        this.history = false;
        this.nullBasisPoints = 0;
        this.notNullBitMap = 0;
        this.generatorColumns = new GeneratorColumn[0];
        this.scalingInfo = new ScalingInfo(0, LINEAR, new int[10], 0);
    }

    /** Stable SCD date identities; never replace these with ordinal(). */
    public int getScdDateOffset()
    {
        switch (this) {
            case CALL_CENTER: return 0;
            case ITEM: return 11;
            case STORE: return 15;
            case WEB_PAGE: return 20;
            case WEB_SITE: return 23;
            case S_CALL_CENTER: return 27;
            case S_ITEM: return 40;
            case S_STORE: return 49;
            case S_WEB_PAGE: return 57;
            case S_WEB_SITE: return 60;
            default: throw new IllegalArgumentException("Table has no SCD date identity: " + this);
        }
    }

    public String getName() { return name().toLowerCase(Locale.ROOT); }
    public boolean keepsHistory() { return history; }
    public boolean isSmall() { return small; }
    public int getNullBasisPoints() { return nullBasisPoints; }
    public long getNotNullBitMap() { return notNullBitMap; }
    public GeneratorColumn[] getGeneratorColumns() { return generatorColumns; }
    public ScalingInfo getScalingInfo() { return scalingInfo; }
    public Table getAlgorithmTable() { return algorithmTable == null ? this : algorithmTable; }

    /** Relationships between random-stream domains, not output routing. */
    public boolean hasChild() { return this == CATALOG_SALES || this == STORE_SALES || this == WEB_SALES; }
    public Table getChild()
    {
        switch (this) {
            case CATALOG_SALES: return CATALOG_RETURNS;
            case STORE_SALES: return STORE_RETURNS;
            case WEB_SALES: return WEB_RETURNS;
            default: throw new IllegalStateException("No child random stream: " + this);
        }
    }

    public static List<Table> getTables(Model model)
    {
        requireNonNull(model, "model");
        return Schema.getInstance().tables().keySet().stream()
                .map(name -> valueOf(name.toUpperCase(Locale.ROOT))).collect(Collectors.toList());
    }
    public static List<Table> getSourceTables()
    {
        return getTables(Model.ODS).stream().filter(t -> t.getName().startsWith("s_")).collect(Collectors.toList());
    }
    public static Table getTable(String name) { return getTable(name, Model.ODS); }
    public static Table getTable(String name, Model model)
    {
        return getTables(model).stream().filter(t -> t.getName().equalsIgnoreCase(name)).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("ODS 中不存在表 " + name));
    }
    public Column[] getColumns() { return getColumns(Model.ODS); }
    public Column[] getColumns(Model model)
    {
        requireNonNull(model, "model");
        return Schema.getInstance().table(getName()).columns.toArray(new Column[0]);
    }
    public GeneratorColumn[] getGeneratorColumns(Model model)
    {
        requireNonNull(model, "model");
        Schema.getInstance().table(getName());
        return getAlgorithmTable().getGeneratorColumns();
    }
    public Column getColumn(String name) { return getColumn(name, Model.ODS); }
    public Column getColumn(String name, Model model)
    {
        return Arrays.stream(getColumns(model)).filter(c -> c.getName().equalsIgnoreCase(name)).findFirst()
                .orElseThrow(() -> new IllegalArgumentException(getName() + ": 未知列 " + name));
    }
    public boolean keepsHistory(Model model)
    {
        requireNonNull(model, "model");
        return Schema.getInstance().table(getName()).scd;
    }
    public List<Table> getChildren(Model model)
    {
        requireNonNull(model, "model");
        switch (this) {
            case S_PURCHASE: return Arrays.asList(S_PURCHASE_LINEITEM, S_STORE_RETURNS);
            case S_CATALOG_ORDER: return Arrays.asList(S_CATALOG_ORDER_LINEITEM, S_CATALOG_RETURNS);
            case S_WEB_ORDER: return Arrays.asList(S_WEB_ORDER_LINEITEM, S_WEB_RETURNS);
            case S_ITEM: return Arrays.asList(S_CATEGORY, S_CLASS, S_BRAND, S_MANUFACTURER, S_PRODUCT);
            case S_STORE:
            case S_CALL_CENTER: return Arrays.asList(S_MARKET, S_DIVISION, S_COMPANY);
            case S_WEB_SITE: return Arrays.asList(S_MARKET, S_COMPANY);
            default: return Collections.emptyList();
        }
    }
    public static List<Table> getRootTables(Model model)
    {
        return getTables(model).stream().filter(t -> {
            String kind = Schema.getInstance().table(t.getName()).kind;
            return kind.equals("entity") || kind.equals("head") || kind.equals("static") || kind.equals("inventory");
        }).collect(Collectors.toList());
    }
    public List<Table> getGeneratorRoots(Model model)
    {
        return getRootTables(model).stream().filter(t -> t == this || t.getChildren(model).contains(this)).collect(Collectors.toList());
    }
}
