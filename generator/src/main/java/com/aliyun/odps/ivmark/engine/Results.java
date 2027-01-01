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
package com.aliyun.odps.ivmark.engine;

import com.google.common.collect.AbstractIterator;
import com.aliyun.odps.ivmark.engine.Parallel.ChunkBoundaries;
import com.aliyun.odps.ivmark.metadata.Table;
import com.aliyun.odps.ivmark.row.TableRow;
import com.aliyun.odps.ivmark.row.generator.AbstractTableRowGenerator;
import com.aliyun.odps.ivmark.row.generator.RowGenerator;
import com.aliyun.odps.ivmark.row.generator.RowGeneratorResult;

import java.util.Iterator;
import java.util.List;
import java.util.stream.Collectors;

import static com.aliyun.odps.ivmark.engine.Parallel.splitWork;
import static java.util.Objects.requireNonNull;

public class Results implements Iterable<List<List<String>>>
{
    private final Table table;
    private final long startingRowNumber;
    private final long endingRowNumber;
    private final Session session;

    public Results(Table table, long startingRowNumber, long endingRowNumber, Session session)
    {
        this.table = requireNonNull(table, "table");
        this.startingRowNumber = startingRowNumber;
        this.endingRowNumber = endingRowNumber;
        this.session = requireNonNull(session, "session");
    }

    public static Results constructResults(Table table, Session session)
    {
        ChunkBoundaries boundaries = splitWork(table, session);
        return new Results(table, boundaries.getFirstRow(), boundaries.getLastRow(), session);
    }

    public static Results constructResults(Table table, long startingRowNumber, long endingRowNumber, Session session)
    {
        return new Results(table, startingRowNumber, endingRowNumber, session);
    }

    @Override
    public Iterator<List<List<String>>> iterator()
    {
        Iterator<TypedStep> typed = typedIterator(42L);
        return new AbstractIterator<List<List<String>>>() {
            @Override protected List<List<String>> computeNext() {
                while (typed.hasNext()) {
                    List<TableRow> rows = typed.next().result.getRowAndChildRows();
                    if (!rows.isEmpty()) {
                        return rows.stream().map(TableRow::getValues).collect(Collectors.toList());
                    }
                }
                return endOfData();
            }
        };
    }

    /** Access generated objects before serialization, preserving complete order boundaries. */
    public Iterator<TypedStep> typedIterator(long seed)
    {
        if (startingRowNumber < 1 || endingRowNumber > session.getScaling().getRowCount(table)) {
            throw new IllegalArgumentException("无效 typed 生成范围");
        }
        if (endingRowNumber < startingRowNumber) { return java.util.Collections.emptyIterator(); }
        return new AbstractIterator<TypedStep>() {
            private long nextRow = startingRowNumber;
            private final RowGenerator root = generator();

            private RowGenerator generator()
            {
                RowGenerator result = createGenerator(table, session, seed);
                result.skipRowsUntilStartingRowNumber(startingRowNumber);
                return result;
            }

            @Override protected TypedStep computeNext()
            {
                if (nextRow > endingRowNumber) { return endOfData(); }
                if (Thread.currentThread().isInterrupted()) {
                    throw new IllegalStateException("ODS生成被中断，必须丢弃本次全部输出");
                }
                long current = nextRow;
                RowGeneratorResult result = root.generateRowAndChildRows(current, session, null, null);
                if (result.shouldEndRow()) {
                    root.consumeRemainingSeedsForRow();
                    nextRow++;
                }
                return new TypedStep(current, result);
            }
        };
    }

    public static RowGenerator createGenerator(Table table, Session session, long seed)
    {
        return AbstractTableRowGenerator.create(table, session, seed);
    }

    public static final class TypedStep
    {
        public final long rowNumber;
        public final RowGeneratorResult result;

        private TypedStep(long rowNumber, RowGeneratorResult result)
        {
            this.rowNumber = rowNumber;
            this.result = result;
        }
    }
}
