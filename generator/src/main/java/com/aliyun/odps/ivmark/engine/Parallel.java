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

import static com.google.common.base.Preconditions.checkArgument;
import com.aliyun.odps.ivmark.metadata.Table;

public final class Parallel
{
    private Parallel() {}

    public static ChunkBoundaries  splitWork(Table table, Session session)
    {
        return splitOdsWork(table, session, session.getScaling().getRowCount(table));
    }

    public static ChunkBoundaries splitOdsWork(Table table, Session session, long totalRows)
    {
        int chunks = session.getParallelism();
        int chunk = session.getChunkNumber();
        checkArgument(chunks > 0 && chunk > 0 && chunk <= chunks, "无效 ODS 分片");
        // 具有全局内容去重子表的根仅在第一片生成一次，禁止各片重放。
        boolean globalChildren = table.getChildren(Table.Model.ODS).stream().anyMatch(t ->
                com.aliyun.odps.ivmark.metadata.Schema.getInstance().table(t.getName()).immutable);
        boolean snapshot = com.aliyun.odps.ivmark.metadata.Schema.getInstance().table(table.getName()).kind.equals("snapshot");
        if (globalChildren || snapshot) { return new ChunkBoundaries(1, chunk == 1 ? totalRows : 0); }
        boolean history = table.keepsHistory(Table.Model.ODS);
        long units = history ? (totalRows / 6) * 3 + new int[] {0, 1, 2, 2, 3, 3}[(int) (totalRows % 6)] : totalRows;
        long size = units / chunks;
        long extra = units % chunks;
        long first = 1 + (chunk - 1L) * size + Math.min(chunk - 1L, extra);
        long count = size + (chunk <= extra ? 1 : 0);
        if (count == 0) { return new ChunkBoundaries(1, 0); }
        if (!history) { return new ChunkBoundaries(first, first + count - 1); }
        long start = ((first - 1) / 3) * 6 + new int[] {1, 2, 4}[(int) ((first - 1) % 3)];
        long next = first + count;
        long end = ((next - 1) / 3) * 6 + new int[] {1, 2, 4}[(int) ((next - 1) % 3)] - 1;
        return new ChunkBoundaries(start, Math.min(end, totalRows));
    }

    public static class ChunkBoundaries
    {
        private final long firstRow;
        private final long lastRow;

        private ChunkBoundaries(long firstRow, long lastRow)
        {
            checkArgument(firstRow >= 0, "firstRow is negative");
            checkArgument(lastRow >= 0, "lastRow is negative");
            this.firstRow = firstRow;
            this.lastRow = lastRow;
        }

        public long getFirstRow()
        {
            return firstRow;
        }

        public long getLastRow()
        {
            return lastRow;
        }
    }

}
