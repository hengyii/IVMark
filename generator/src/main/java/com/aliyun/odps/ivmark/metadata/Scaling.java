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

import com.aliyun.odps.ivmark.distribution.CalendarDistribution;
import com.aliyun.odps.ivmark.type.Date;

import java.util.EnumMap;
import java.util.Map;

import static com.aliyun.odps.ivmark.metadata.Table.CATALOG_SALES;
import static com.aliyun.odps.ivmark.metadata.Table.INVENTORY;
import static com.aliyun.odps.ivmark.metadata.Table.ITEM;
import static com.aliyun.odps.ivmark.metadata.Table.STORE_SALES;
import static com.aliyun.odps.ivmark.metadata.Table.S_INVENTORY;
import static com.aliyun.odps.ivmark.metadata.Table.WAREHOUSE;
import static com.aliyun.odps.ivmark.metadata.Table.WEB_SALES;
import static com.aliyun.odps.ivmark.distribution.CalendarDistribution.Weights.SALES;
import static com.aliyun.odps.ivmark.distribution.CalendarDistribution.Weights.SALES_LEAP_YEAR;
import static com.aliyun.odps.ivmark.distribution.CalendarDistribution.Weights.UNIFORM;
import static com.aliyun.odps.ivmark.distribution.CalendarDistribution.Weights.UNIFORM_LEAP_YEAR;
import static com.aliyun.odps.ivmark.distribution.CalendarDistribution.getIndexForDate;
import static com.aliyun.odps.ivmark.distribution.CalendarDistribution.getWeightForDayNumber;
import static com.aliyun.odps.ivmark.type.Date.JULIAN_DATE_MAXIMUM;
import static com.aliyun.odps.ivmark.type.Date.JULIAN_DATE_MINIMUM;
import static com.aliyun.odps.ivmark.type.Date.fromJulianDays;
import static com.aliyun.odps.ivmark.type.Date.isLeapYear;
import com.aliyun.odps.ivmark.exception.DataGenerationException;

public class Scaling
{
    private final double scale;
    private final Table.Model model;
    private final Map<Table, Long> tableToRowCountMap = new EnumMap<>(Table.class);

    public Scaling(double scale)
    {
        this(scale, Table.Model.ODS);
    }

    public Scaling(double scale, Table.Model model)
    {
        if (!Double.isFinite(scale) || scale < 1 || scale > 100000 || scale != Math.rint(scale)) {
            throw new IllegalArgumentException("ODS scale 必须是1至100000的整数");
        }
        this.scale = scale;
        this.model = java.util.Objects.requireNonNull(model, "model");

        for (Table table : Table.values()) {
            ScalingInfo scalingInfo = table.getScalingInfo();
            long baseRowCount = scalingInfo.getRowCountForScale(scale);

            // now adjust for the multiplier
            int multiplier = table.keepsHistory() ? 2 : 1;
            for (int i = 1; i <= scalingInfo.getMultiplier(); i++) {
                multiplier *= 10;
            }
            tableToRowCountMap.put(table, baseRowCount * multiplier);
        }
    }

    public long getRowCount(Table table)
    {
        if (table == INVENTORY) {
            return scaleInventory();
        }

        if (table == S_INVENTORY) {
            return getIdCount(ITEM) * getRowCount(WAREHOUSE);
        }
        if ((table == Table.S_ZIP_TO_GMT || table == Table.S_ZIPG)) {
            return com.aliyun.odps.ivmark.row.generator.StaticRowGenerator.ZIP_ROW_COUNT;
        }
        if (table.getName().startsWith("s_")) {
            // 与旧销售表一致：此处是生成游标长度，不能冒充多子表的实际输出基数。
            java.util.List<Table> roots = table.getGeneratorRoots(model);
            if (roots.isEmpty()) { throw new IllegalArgumentException("无ODS生产根: " + table); }
            if (roots.size() == 1 && roots.get(0) == table) { return getRowCount(table.getAlgorithmTable()); }
            long count = 0;
            for (Table root : roots) { count = Math.addExact(count, getRowCount(root)); }
            return count;
        }
        return tableToRowCountMap.get(table);
    }

    public long getIdCount(Table table)
    {
        long rowCount = getRowCount(table);
        if (table == Table.S_ZIPG) { return rowCount; }
        boolean history = table.getName().startsWith("s_") ? table.keepsHistory(model) : table.keepsHistory();
        if (history) {
            long uniqueCount = (rowCount / 6) * 3;
            switch ((int) (rowCount % 6)) {
                case 1:
                    uniqueCount += 1;
                    break;
                case 2:
                case 3:
                    uniqueCount += 2;
                    break;
                case 4:
                case 5:
                    uniqueCount += 3;
                    break;
                default:
                    break;
            }
            return uniqueCount;
        }
        return rowCount;
    }

    private long scaleInventory()
    {
        // one current-stock row (and one 'IN' txn row) per (item, warehouse) pair
        return getIdCount(ITEM) * getRowCount(WAREHOUSE);
    }

    public Table.Model getModel() { return model; }

    public double getScale()
    {
        return scale;
    }

    public long getRowCountForDate(Table table, long julianDate)
    {
        long rowCount;
        switch (table) {
            case STORE_SALES:
            case CATALOG_SALES:
            case WEB_SALES:
                rowCount = getRowCount(table);
                break;
            case S_CATALOG_ORDER:
                rowCount = getRowCount(CATALOG_SALES);
                break;
            case S_PURCHASE:
                rowCount = getRowCount(STORE_SALES);
                break;
            case S_WEB_ORDER:
                rowCount = getRowCount(WEB_SALES);
                break;
            case S_INVENTORY:
            case INVENTORY:
                rowCount = getRowCount(WAREHOUSE) * getIdCount(ITEM);
                break;
            default:
                throw new DataGenerationException("Invalid table for date scaling");
        }

        Date date = fromJulianDays((int) julianDate);
        CalendarDistribution.Weights weights;
        if (table != INVENTORY) {
            if (table == S_INVENTORY) {
                weights = UNIFORM;
                if (isLeapYear(date.getYear())) {
                    weights = UNIFORM_LEAP_YEAR;
                }
            }
            else {
                weights = SALES;
                if (isLeapYear(date.getYear())) {
                    weights = SALES_LEAP_YEAR;
                }
            }

            // the timeline lies within a single calendar year; normalize by the weight sum
            // over the timeline's days of that year
            int timelineDays = JULIAN_DATE_MAXIMUM - JULIAN_DATE_MINIMUM + 1;
            int calendarTotal = CalendarDistribution.getWeightSumForDayRange(weights, 1, timelineDays);

            int dayWeight = getWeightForDayNumber(getIndexForDate(date), weights);
            rowCount *= dayWeight;
            rowCount += calendarTotal / 2;
            rowCount /= calendarTotal;
        }

        return rowCount;
    }
}
