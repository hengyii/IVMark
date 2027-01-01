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

package com.aliyun.odps.ivmark.util;

import com.aliyun.odps.ivmark.distribution.CalendarDistribution;
import com.aliyun.odps.ivmark.generator.GeneratorColumn;
import com.aliyun.odps.ivmark.random.RandomNumberStream;
import com.aliyun.odps.ivmark.type.Date;

import static com.aliyun.odps.ivmark.metadata.PseudoTableScalingInfos.CONCURRENT_WEB_SITES;
import static com.aliyun.odps.ivmark.util.SlowlyChangingDimensionUtils.matchSurrogateKey;
import static com.aliyun.odps.ivmark.metadata.Table.CATALOG_PAGE;
import static com.aliyun.odps.ivmark.distribution.CalendarDistribution.Weights.SALES;
import static com.aliyun.odps.ivmark.distribution.CalendarDistribution.Weights.SALES_LEAP_YEAR;
import static com.aliyun.odps.ivmark.distribution.CalendarDistribution.Weights.UNIFORM_LEAP_YEAR;
import static com.aliyun.odps.ivmark.distribution.CalendarDistribution.pickRandomDayOfYear;
import static com.aliyun.odps.ivmark.distribution.HoursDistribution.Weights.CATALOG_AND_WEB;
import static com.aliyun.odps.ivmark.distribution.HoursDistribution.Weights.STORE;
import static com.aliyun.odps.ivmark.distribution.HoursDistribution.Weights.UNIFORM;
import static com.aliyun.odps.ivmark.distribution.HoursDistribution.pickRandomHour;
import static com.aliyun.odps.ivmark.generator.WebPageGeneratorColumn.WP_CREATION_DATE_SK;
import static com.aliyun.odps.ivmark.generator.WebSiteGeneratorColumn.WEB_CLOSE_DATE;
import static com.aliyun.odps.ivmark.generator.WebSiteGeneratorColumn.WEB_OPEN_DATE;
import static com.aliyun.odps.ivmark.random.RandomValueGenerator.generateUniformRandomInt;
import static com.aliyun.odps.ivmark.random.RandomValueGenerator.generateUniformRandomKey;
import static com.aliyun.odps.ivmark.type.Date.DATE_MAXIMUM;
import static com.aliyun.odps.ivmark.type.Date.DATE_MINIMUM;
import static com.aliyun.odps.ivmark.type.Date.JULIAN_DATA_START_DATE;
import static com.aliyun.odps.ivmark.type.Date.JULIAN_DATE_MAXIMUM;
import static com.aliyun.odps.ivmark.type.Date.JULIAN_DATE_MINIMUM;
import static com.aliyun.odps.ivmark.type.Date.JULIAN_TODAYS_DATE;
import static com.aliyun.odps.ivmark.type.Date.isLeapYear;
import static com.aliyun.odps.ivmark.type.Date.toJulianDays;
import static java.lang.String.format;
import com.aliyun.odps.ivmark.metadata.PseudoTableScalingInfos;
import com.aliyun.odps.ivmark.metadata.Scaling;
import com.aliyun.odps.ivmark.metadata.Table;
import com.aliyun.odps.ivmark.exception.DataGenerationException;

public final class JoinKeyUtils
{
    private static final int CATALOGS_PER_YEAR = 18;
    private static final int CS_MIN_SHIP_DELAY = 1;
    private static final int CS_MAX_SHIP_DELAY = 5;
    private static final int WEB_PAGES_PER_SITE = 123;
    private static final int WEB_DATE_STAGGER = 17;

    private JoinKeyUtils() {}

    public static long generateJoinKey(GeneratorColumn fromColumn, RandomNumberStream randomNumberStream, Table toTable, long joinCount, Scaling scaling)
    {
        Table fromTable = fromColumn.getTable();

        switch (toTable) {
            case CATALOG_PAGE:
                return generateCatalogPageJoinKey(randomNumberStream, joinCount, scaling);
            case DATE_DIM:
                int year = generateUniformRandomInt(DATE_MINIMUM.getYear(), DATE_MAXIMUM.getYear(), randomNumberStream);
                return generateDateJoinKey(fromTable, randomNumberStream, fromColumn, joinCount, year, scaling);
            case TIME_DIM:
                return generateTimeJoinKey(fromTable, randomNumberStream);
            default:
                if (toTable.keepsHistory()) {
                    return generateScdJoinKey(toTable, randomNumberStream, joinCount, scaling);
                }

                return generateUniformRandomKey(1, scaling.getRowCount(toTable), randomNumberStream);
        }
    }

    private static long generateCatalogPageJoinKey(RandomNumberStream randomNumberStream, long julianDate, Scaling scaling)
    {
        int pagesPerCatalog = ((int) scaling.getRowCount(CATALOG_PAGE) / CATALOGS_PER_YEAR) / (DATE_MAXIMUM.getYear() - DATE_MINIMUM.getYear() + 2);

        String type = pickRandomCatalogPageType(randomNumberStream);
        int page = generateUniformRandomInt(1, pagesPerCatalog, randomNumberStream);
        int offset = (int) julianDate - JULIAN_DATA_START_DATE - 1;
        int count = (offset / 365) * CATALOGS_PER_YEAR;
        offset %= 365;

        switch (type) {
            case "bi-annual":
                if (offset > 183) {
                    count += 1;
                }
                break;
            case "quarterly": // quarterly
                count += offset / 91;
                break;
            case "monthly": // monthly
                count += offset / 31;
                break;
            default:
                throw new DataGenerationException(format("Invalid catalog_page_type: %s", type));
        }

        return count * pagesPerCatalog + page;
    }

    private static long generateDateJoinKey(Table fromTable, RandomNumberStream randomNumberStream, GeneratorColumn fromColumn, long joinCount, int year, Scaling scaling)
    {
        // the timeline covers a single quarter, so day-of-year sampling must be truncated
        // to the days that map into [year-01-01, DATE_MAXIMUM]
        int maxDayOfYear = JULIAN_DATE_MAXIMUM - toJulianDays(new Date(year, 1, 1));
        int dayNumber;
        switch (fromTable) {
            case STORE_SALES:
            case CATALOG_SALES:
            case WEB_SALES:
                CalendarDistribution.Weights weights = SALES;
                if (isLeapYear(year)) {
                    weights = SALES_LEAP_YEAR;
                }
                dayNumber = pickRandomDayOfYear(weights, randomNumberStream, maxDayOfYear);
                int result = toJulianDays(new Date(year, 1, 1)) + dayNumber;
                return result > JULIAN_TODAYS_DATE ? -1 : result;

            // returns are keyed to the sale date, with the lag between sale and return selected within a known range, based on
            // sales channel
            case STORE_RETURNS:
            case CATALOG_RETURNS:
            case WEB_RETURNS:
                return generateDateReturnsJoinKey(fromTable, randomNumberStream, joinCount);
            case WEB_SITE:
            case WEB_PAGE:
                return generateWebJoinKey(fromColumn, randomNumberStream, joinCount, scaling);
            default:
                weights = CalendarDistribution.Weights.UNIFORM;
                if (isLeapYear(year)) {
                    weights = UNIFORM_LEAP_YEAR;
                }
                dayNumber = pickRandomDayOfYear(weights, randomNumberStream, maxDayOfYear);
                result = toJulianDays(new Date(year, 1, 1)) + dayNumber;
                return result > JULIAN_TODAYS_DATE ? -1 : result;
        }
    }

    private static long generateWebJoinKey(GeneratorColumn fromColumn, RandomNumberStream randomNumberStream, long joinKey, Scaling scaling)
    {
        if (fromColumn == WP_CREATION_DATE_SK) {
            // Page creation has to happen outside of the page window, to assure a constant number of pages,
            // so it occurs in the gap between site creation and the site's actual activity. For sites that are replaced
            // in the time span of the data set, this will depend on whether they are the first version or the second
            int site = (int) (joinKey / WEB_PAGES_PER_SITE + 1);
            long webSiteDuration = getWebSiteDuration(scaling);
            int minResult = (int) (JULIAN_DATE_MINIMUM - ((site * WEB_DATE_STAGGER) % webSiteDuration / 2));
            return generateUniformRandomInt(minResult, JULIAN_DATE_MINIMUM, randomNumberStream);
        }

        if (fromColumn == WEB_OPEN_DATE) {
            long webSiteDuration = getWebSiteDuration(scaling);
            return JULIAN_DATE_MINIMUM - ((joinKey * WEB_DATE_STAGGER) % webSiteDuration / 2);
        }

        if (fromColumn == WEB_CLOSE_DATE) {
            long webSiteDuration = getWebSiteDuration(scaling);
            long result = JULIAN_DATE_MINIMUM - ((joinKey * WEB_DATE_STAGGER) % webSiteDuration / 2);
            result += -1 * webSiteDuration; // the -1 here and below are due to undefined values in the C code

            // the site is completely replaced, and this is the first site
            if (isReplaced(joinKey) && !isReplacement(joinKey)) {
                // the close date of the first site needs to align on a revision boundary
                result -= -1 * webSiteDuration / 2;
            }
            return result;
        }

        throw new DataGenerationException("invalid column for web join");
    }

    private static long getWebSiteDuration(Scaling scaling)
    {
        return (JULIAN_DATE_MAXIMUM - JULIAN_DATE_MINIMUM) * CONCURRENT_WEB_SITES.getRowCountForScale(scaling.getScale());
    }

    private static boolean isReplaced(long joinKey)
    {
        return (joinKey % 2) == 0;
    }

    private static boolean isReplacement(long joinKey)
    {
        return (joinKey / 2 % 2) != 0;
    }

    private static long generateDateReturnsJoinKey(Table fromTable, RandomNumberStream randomNumberStream, long joinCount)
    {
        int min;
        int max;
        switch (fromTable) {
            case STORE_RETURNS:
            case CATALOG_RETURNS:
                min = CS_MIN_SHIP_DELAY;
                max = CS_MAX_SHIP_DELAY;
                break;
            case WEB_RETURNS:
                min = 1;
                max = 6; // scaled down from 120 days for the quarter-long timeline
                break;
            default:
                throw new DataGenerationException("Invalid table for dateJoinReturns");
        }
        int lag = generateUniformRandomInt(min * 2, max * 2, randomNumberStream);
        return joinCount + lag;
    }

    private static long generateTimeJoinKey(Table fromTable, RandomNumberStream randomNumberStream)
    {
        int hour;
        switch (fromTable) {
            case STORE_SALES:
            case STORE_RETURNS:
                hour = pickRandomHour(STORE, randomNumberStream);
                break;
            case CATALOG_SALES:
            case WEB_SALES:
            case CATALOG_RETURNS:
            case WEB_RETURNS:
                hour = pickRandomHour(CATALOG_AND_WEB, randomNumberStream);
                break;
            default:
                hour = pickRandomHour(UNIFORM, randomNumberStream);
                break;
        }

        int seconds = generateUniformRandomInt(0, 3599, randomNumberStream);

        return (long) (hour * 3600 + seconds);
    }

    private static long generateScdJoinKey(Table toTable, RandomNumberStream randomNumberStream, long julianDate, Scaling scaling)
    {
        // can't have a revision in the future
        if (julianDate > Date.JULIAN_DATA_END_DATE) {
            return -1;
        }

        long idCount = scaling.getIdCount(toTable);
        long key = generateUniformRandomKey(1, idCount, randomNumberStream);
        // map to the date sensitive surrogate key
        key = matchSurrogateKey(key, julianDate, toTable, scaling);

        return key > scaling.getRowCount(toTable) ? -1 : key;
    }

    private static String pickRandomCatalogPageType(RandomNumberStream randomNumberStream)
    {
        return com.aliyun.odps.ivmark.distribution.CatalogPageDistributions.pickRandomCatalogPageType(randomNumberStream);
    }
}
