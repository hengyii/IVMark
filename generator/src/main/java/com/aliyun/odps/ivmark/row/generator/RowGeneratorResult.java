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

package com.aliyun.odps.ivmark.row.generator;

import com.google.common.collect.ImmutableList;
import com.aliyun.odps.ivmark.row.TableRow;

import java.util.List;

public class RowGeneratorResult
{
    private final List<TableRow> rowAndChildRows;
    private final boolean shouldEndRow;

    public RowGeneratorResult(TableRow row)
    {
        this(ImmutableList.of(row), true);
    }

    public RowGeneratorResult(List<TableRow> rowAndChildRows, boolean shouldEndRow)
    {
        this.rowAndChildRows = rowAndChildRows;
        this.shouldEndRow = shouldEndRow;
    }

    public List<TableRow> getRowAndChildRows()
    {
        return rowAndChildRows;
    }

    public java.util.Map<com.aliyun.odps.ivmark.metadata.Table, List<TableRow>> getRowsByTable(com.aliyun.odps.ivmark.metadata.Table root)
    {
        java.util.Map<com.aliyun.odps.ivmark.metadata.Table, List<TableRow>> result = new java.util.LinkedHashMap<>();
        for (int index = 0; index < rowAndChildRows.size(); index++) {
            TableRow row = rowAndChildRows.get(index);
            com.aliyun.odps.ivmark.metadata.Table target;
            if (row.getTargetTable().isPresent()) { target = row.getTargetTable().get(); }
            else if (index == 0) { target = root; }
            else { throw new IllegalStateException("多子表结果必须携带目标表"); }
            result.computeIfAbsent(target, ignored -> new java.util.ArrayList<>()).add(row);
        }
        return result;
    }

    public boolean shouldEndRow()
    {
        return shouldEndRow;
    }
}
