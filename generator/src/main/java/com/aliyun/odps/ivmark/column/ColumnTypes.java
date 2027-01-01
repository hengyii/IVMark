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
package com.aliyun.odps.ivmark.column;

import com.aliyun.odps.ivmark.column.ColumnType.Base;

import static com.aliyun.odps.ivmark.column.ColumnType.withDimensions;

public class ColumnTypes
{
    public static final ColumnType INTEGER = withDimensions(Base.INTEGER, null, null);
    public static final ColumnType IDENTIFIER = withDimensions(Base.IDENTIFIER, null, null);
    public static final ColumnType DATE = withDimensions(Base.DATE, null, null);
    public static final ColumnType TIME = withDimensions(Base.TIME, null, null);

    private ColumnTypes() {}

    public static ColumnType varchar(int precision)
    {
        return withDimensions(Base.VARCHAR, precision, null);
    }

    public static ColumnType character(int precision)
    {
        return withDimensions(Base.CHAR, precision, null);
    }

    public static ColumnType decimal(int precision, int scale)
    {
        return withDimensions(Base.DECIMAL, precision, scale);
    }
}
