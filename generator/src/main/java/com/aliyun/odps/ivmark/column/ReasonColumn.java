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

import com.aliyun.odps.ivmark.metadata.Table;

import static com.aliyun.odps.ivmark.metadata.Table.REASON;
import static com.aliyun.odps.ivmark.column.ColumnTypes.IDENTIFIER;
import static com.aliyun.odps.ivmark.column.ColumnTypes.character;

public enum ReasonColumn
        implements Column
{
    R_REASON_SK(IDENTIFIER),
    R_REASON_ID(character(16)),
    R_REASON_DESC(character(100));

    private final ColumnType type;

    ReasonColumn(ColumnType type)
    {
        this.type = type;
    }

    @Override
    public Table getTable()
    {
        return REASON;
    }

    @Override
    public String getName()
    {
        return name().toLowerCase();
    }

    @Override
    public ColumnType getType()
    {
        return type;
    }

    @Override
    public int getPosition()
    {
        return ordinal();
    }
}
