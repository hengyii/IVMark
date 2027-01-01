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

package com.aliyun.odps.ivmark;

import org.testng.annotations.Test;

import static com.aliyun.odps.ivmark.util.SlowlyChangingDimensionUtils.getValueForSlowlyChangingDimension;
import static org.testng.Assert.assertEquals;
import com.aliyun.odps.ivmark.util.SlowlyChangingDimensionUtils;

public class TestSlowlyChangingDimensionUtils
{
    @Test
    public void testStableScdDateIdentities()
    {
        com.aliyun.odps.ivmark.metadata.Table[] tables = {
                com.aliyun.odps.ivmark.metadata.Table.CALL_CENTER,
                com.aliyun.odps.ivmark.metadata.Table.ITEM,
                com.aliyun.odps.ivmark.metadata.Table.STORE,
                com.aliyun.odps.ivmark.metadata.Table.WEB_PAGE,
                com.aliyun.odps.ivmark.metadata.Table.WEB_SITE,
                com.aliyun.odps.ivmark.metadata.Table.S_STORE};
        int[] offsets = {0, 11, 15, 20, 23, 49};
        for (int i = 0; i < tables.length; i++) {
            assertEquals(tables[i].getScdDateOffset(), offsets[i]);
            assertEquals(SlowlyChangingDimensionUtils.computeScdKey(tables[i], 1).getStartDate(),
                    com.aliyun.odps.ivmark.type.Date.JULIAN_DATA_START_DATE - offsets[i] * 6);
        }
    }

    @Test
    public void testUpdatesDimensionForNewKey()
    {
        int oldInt = 1;
        int newInt = 2;
        boolean isNewKey = true;
        int flag = 11;
        int result = getValueForSlowlyChangingDimension(flag, isNewKey, oldInt, newInt);
        assertEquals(result, newInt);
    }

    @Test
    public void testUpdatesDimensionForEvenFlag()
    {
        int oldInt = 1;
        int newInt = 2;
        boolean isNewKey = false;
        int flag = 10;
        int result = getValueForSlowlyChangingDimension(flag, isNewKey, oldInt, newInt);
        assertEquals(result, newInt);
    }

    @Test
    public void testDoesNotUpdateDimensionForOddFlag()
    {
        int oldInt = 1;
        int newInt = 2;
        boolean isNewKey = false;
        int flag = 11;
        int result = getValueForSlowlyChangingDimension(flag, isNewKey, oldInt, newInt);
        assertEquals(result, oldInt);
    }
}
