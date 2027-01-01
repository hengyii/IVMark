package com.aliyun.odps.ivmark.row.generator;

import com.aliyun.odps.ivmark.engine.Session;
import com.aliyun.odps.ivmark.metadata.Table;
import com.aliyun.odps.ivmark.row.TableRow;
import com.aliyun.odps.ivmark.type.Date;
import com.aliyun.odps.ivmark.distribution.HoursDistribution.HourInfo;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import static com.aliyun.odps.ivmark.distribution.CalendarDistribution.*;
import static com.aliyun.odps.ivmark.distribution.DemographicsDistributions.*;
import static com.aliyun.odps.ivmark.distribution.HoursDistribution.getHourInfoForHour;
import static com.aliyun.odps.ivmark.distribution.ReturnReasonsDistribution.getReturnReasonAtIndex;
import static com.aliyun.odps.ivmark.distribution.ShipModeDistributions.*;
import static com.aliyun.odps.ivmark.generator.DateDimGeneratorColumn.D_NULLS;
import static com.aliyun.odps.ivmark.generator.CustomerDemographicsGeneratorColumn.CD_NULLS;
import static com.aliyun.odps.ivmark.generator.HouseholdDemographicsGeneratorColumn.HD_NULLS;
import static com.aliyun.odps.ivmark.generator.IncomeBandGeneratorColumn.IB_NULLS;
import static com.aliyun.odps.ivmark.generator.ReasonGeneratorColumn.R_NULLS;
import static com.aliyun.odps.ivmark.generator.ShipModeGeneratorColumn.*;
import static com.aliyun.odps.ivmark.random.RandomValueGenerator.*;
import static com.aliyun.odps.ivmark.type.Date.*;
import static com.aliyun.odps.ivmark.util.BusinessKeyGenerator.makeBusinessKey;

/** 七张同名静态表的原生 ODS 实现，混合进制、索引和随机流保持原算法。 */
public final class StaticRowGenerator extends AbstractTableRowGenerator
{
    public static final int ZIP_FIRST = 600;
    public static final int ZIP_LAST = 99999;
    public static final long ZIP_ROW_COUNT = ZIP_LAST - ZIP_FIRST + 1L;
    public static final String ZIP_ALGORITHM_VERSION = "upstream-mk-s-zip-v1";

    // 来源：v4.10.1rc1/tools/s_zip_to_gmt.c，SHA-256:
    // f12ff818d45b6f5ab106dcc77ec9ca480e91d799826bc38c8d06dedced3f6262。
    // 按arGMTOffset原顺序保留全部63个(nMax,nOffset)，nMin未参与上游算法；禁止排序或修复倒置区间。
    private static final int[][] ZIP_UPPER_OFFSETS = {
            {599, -99}, {999, -5}, {2799, -5}, {2999, -5}, {3899, -5}, {4999, -5},
            {5999, -5}, {6999, -5}, {8999, -5}, {9999, -5}, {14999, -5}, {19699, -5},
            {19999, -5}, {20599, -5}, {21999, -5}, {24699, -5}, {26999, -5}, {28999, -5},
            {29999, -5}, {31999, -5}, {33999, -5}, {34999, -6}, {34095, -5}, {36999, -6},
            {38599, -5}, {39999, -6}, {41799, -5}, {42799, -6}, {45999, -5}, {47999, -5},
            {49999, -5}, {52999, -6}, {54999, -6}, {56999, -6}, {57499, -6}, {57999, -7},
            {58499, -6}, {58499, -7}, {59999, -7}, {62999, -6}, {65999, -6}, {67999, -6},
            {68999, -6}, {69999, -7}, {71599, -6}, {72999, -6}, {74999, -6}, {78999, -6},
            {79999, -7}, {81999, -7}, {83199, -7}, {83699, -7}, {83999, -8}, {84999, -7},
            {86999, -7}, {88999, -7}, {89999, -8}, {95999, -8}, {96699, -8}, {96899, -10},
            {97999, -8}, {99499, -8}, {99999, -9}
    };

    public static int zipOffset(int zip)
    {
        if (zip < ZIP_FIRST || zip > ZIP_LAST) { throw new IllegalArgumentException("ODS_ZIP_DOMAIN: " + zip); }
        int i = 0;
        while (zip > ZIP_UPPER_OFFSETS[i][0]) { i++; }
        return ZIP_UPPER_OFFSETS[i][1];
    }

    public StaticRowGenerator(Table table, Session session, long seed) { super(table, session, seed); }

    @Override protected List<TableRow> generate(long n)
    {
        Map<String, Object> values;
        switch (table) {
            case S_ZIP_TO_GMT:
                if (n < 1 || n > ZIP_ROW_COUNT) { throw new IllegalArgumentException("ODS_ZIP_INDEX: " + n); }
                int zip = Math.toIntExact(n + ZIP_FIRST - 1);
                sourceSequence = zip + 1L;
                nullBits = 0;
                values = fields("zipg_zip", String.format(java.util.Locale.ROOT, "%05d", zip), "zipg_gmt_offset", zipOffset(zip));
                break;
            case DATE_DIM:
                nulls(D_NULLS);
                values = calendar(n);
                break;
            case TIME_DIM:
                // 时间表空值概率为零；旧空值函数无条件消耗两次，但该流预算只有一次。
                // 不执行无效抽样，由共享核补齐既定预算，保持全部静态字段和跳行结果不变。
                if (table.getNullBasisPoints() != 0) { throw new IllegalStateException("TIME_DIM 空值契约已改变"); }
                nullBits = 0;
                long seconds = n - 1;
                int hour = (int) (seconds / 3600 % 24);
                HourInfo info = getHourInfoForHour(hour);
                values = fields("t_time_sk", seconds, "t_time_id", makeBusinessKey(n), "t_time", seconds,
                        "t_hour", hour, "t_minute", seconds / 60 % 60, "t_second", seconds % 60,
                        "t_am_pm", info.getAmPm(), "t_shift", info.getShift(), "t_sub_shift", info.getSubShift(), "t_meal_time", info.getMeal());
                break;
            case CUSTOMER_DEMOGRAPHICS:
                nulls(CD_NULLS);
                values = demographics(n);
                break;
            case HOUSEHOLD_DEMOGRAPHICS:
                nulls(HD_NULLS);
                long index = n;
                values = fields("hd_demo_sk", n, "hd_income_band_sk", index % INCOME_BAND_DISTRIBUTION.getSize() + 1);
                index /= INCOME_BAND_DISTRIBUTION.getSize();
                values.put("hd_buy_potential", getBuyPotentialForIndexModSize(index));
                index /= BUY_POTENTIAL_DISTRIBUTION.getSize();
                values.put("hd_dep_count", getDepCountForIndexModSize(index));
                index /= DEP_COUNT_DISTRIBUTION.getSize();
                values.put("hd_vehicle_count", getVehicleCountForIndexModSize(index));
                break;
            case INCOME_BAND:
                nulls(IB_NULLS);
                values = fields("ib_income_band_sk", n, "ib_lower_bound", getIncomeBandLowerBoundAtIndex(Math.toIntExact(n - 1)),
                        "ib_upper_bound", getIncomeBandUpperBoundAtIndex(Math.toIntExact(n - 1)));
                break;
            case REASON:
                nulls(R_NULLS);
                values = fields("r_reason_sk", n, "r_reason_id", makeBusinessKey(n), "r_reason_desc", getReturnReasonAtIndex(Math.toIntExact(n - 1)));
                break;
            case SHIP_MODE:
                nulls(SM_NULLS);
                values = fields("sm_ship_mode_sk", n, "sm_ship_mode_id", makeBusinessKey(n), "sm_type", getShipModeTypeForIndexModSize(n),
                        "sm_code", getShipModeCodeForIndexModSize(n / SHIP_MODE_TYPE_DISTRIBUTION.getSize()),
                        "sm_carrier", getShipModeCarrierAtIndex(Math.toIntExact(n - 1)),
                        "sm_contract", generateRandomCharset(ALPHA_NUMERIC, 1, 20, rng(SM_CONTRACT)));
                break;
            default: throw new IllegalArgumentException("不是 ODS 静态表: " + table);
        }
        return Collections.singletonList(row(table, values));
    }

    private static Map<String, Object> demographics(long n)
    {
        long index = n - 1;
        Map<String, Object> row = fields("cd_demo_sk", n, "cd_gender", getGenderForIndexModSize(index));
        index /= GENDER_DISTRIBUTION.getSize();
        row.put("cd_marital_status", getMaritalStatusForIndexModSize(index));
        index /= MARITAL_STATUS_DISTRIBUTION.getSize();
        row.put("cd_education_status", getEducationForIndexModSize(index));
        index /= EDUCATION_DISTRIBUTION.getSize();
        row.put("cd_purchase_estimate", getPurchaseBandForIndexModSize(index));
        index /= PURCHASE_BAND_DISTRIBUTION.getSize();
        row.put("cd_credit_rating", getCreditRatingForIndexModSize(index));
        index /= CREDIT_RATING_DISTRIBUTION.getSize();
        row.put("cd_dep_count", index % 7);
        index /= 7;
        row.put("cd_dep_employed_count", index % 7);
        index /= 7;
        row.put("cd_dep_college_count", index % 7);
        return row;
    }

    private static Map<String, Object> calendar(long n)
    {
        long julian = n + toJulianDays(new Date(1900, 1, 1));
        Date date = fromJulianDays(Math.toIntExact(julian));
        int year = date.getYear();
        int month = date.getMonth();
        int dow = computeDayOfWeek(date);
        int dayIndex = getDayIndex(date);
        long week = (n + 6) / 7;
        int quarterSequence = (year - 1900) * 4 + month / 3 + 1;
        int quarter = getQuarterAtIndex(dayIndex);
        int previousDay = dayIndex == 1 ? 365 + (isLeapYear(year - 1) ? 1 : 0) : dayIndex - 1;
        boolean currentYear = year == TODAYS_DATE.getYear();
        return fields("d_date_sk", julian, "d_date_id", makeBusinessKey(julian), "d_date", date.toString(),
                "d_month_seq", (year - 1900) * 12 + month - 1, "d_week_seq", week, "d_quarter_seq", quarterSequence,
                "d_year", year, "d_dow", dow, "d_moy", month, "d_dom", date.getDay(), "d_qoy", quarter,
                "d_fy_year", year, "d_fy_quarter_seq", quarterSequence, "d_fy_week_seq", week,
                "d_day_name", WEEKDAY_NAMES[dow], "d_quarter_name", String.format(java.util.Locale.ROOT, "%4dQ%d", year, quarter),
                "d_holiday", yes(getIsHolidayFlagAtIndex(dayIndex) != 0), "d_weekend", yes(dow == 5 || dow == 6),
                "d_following_holiday", yes(getIsHolidayFlagAtIndex(previousDay) != 0),
                "d_first_dom", toJulianDays(computeFirstDateOfMonth(date)), "d_last_dom", toJulianDays(computeLastDateOfMonth(date)),
                "d_same_day_ly", toJulianDays(computeSameDayLastYear(date)), "d_same_day_lq", toJulianDays(computeSameDayLastQuarter(date)),
                "d_current_day", yes(julian == TODAYS_DATE.getDay()), "d_current_week", yes(currentYear && week == CURRENT_WEEK),
                "d_current_month", yes(currentYear && month == TODAYS_DATE.getMonth()), "d_current_quarter", yes(currentYear && quarter == CURRENT_QUARTER),
                "d_current_year", yes(currentYear));
    }
}
