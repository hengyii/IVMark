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

import com.google.common.collect.ImmutableMap;
import com.aliyun.odps.ivmark.metadata.Table;
import com.aliyun.odps.ivmark.generator.GeneratorColumn;
import com.aliyun.odps.ivmark.random.RandomNumberStream;
import com.aliyun.odps.ivmark.random.RandomNumberStreamImpl;

import static com.aliyun.odps.ivmark.random.RandomValueGenerator.generateUniformRandomInt;

public abstract class AbstractRowGenerator
        implements RowGenerator
{
    private ImmutableMap<GeneratorColumn, RandomNumberStream> randomNumberStreamMap;

    public AbstractRowGenerator(Table table)
    {
        this(table.getGeneratorColumns());
    }

    protected AbstractRowGenerator(GeneratorColumn[] columns)
    {
        ImmutableMap.Builder<GeneratorColumn, RandomNumberStream> mapBuilder = ImmutableMap.builder();
        for (GeneratorColumn column : columns) {
            mapBuilder.put(column, new RandomNumberStreamImpl(column.getGlobalColumnNumber(), column.getSeedsPerRow()));
        }
        randomNumberStreamMap = mapBuilder.build();
    }

    // The default seed retains the inherited random streams.
    public final void initializeSeed(long seed)
    {
        if (seed == 42L) { return; }
        long mixed = seed ^ (seed >>> 33);
        mixed *= 0xff51afd7ed558ccdL;
        mixed ^= mixed >>> 33;
        int base = 1 + (int) Math.floorMod(mixed, 20000000L);
        ImmutableMap.Builder<GeneratorColumn, RandomNumberStream> builder = ImmutableMap.builder();
        for (GeneratorColumn column : randomNumberStreamMap.keySet()) {
            builder.put(column, new RandomNumberStreamImpl(column.getGlobalColumnNumber(), base, column.getSeedsPerRow()));
        }
        randomNumberStreamMap = builder.build();
    }

    @Override
    public void consumeRemainingSeedsForRow()
    {
        for (RandomNumberStream randomNumberStream : randomNumberStreamMap.values()) {
            while (randomNumberStream.getSeedsUsed() < randomNumberStream.getSeedsPerRow()) {
                generateUniformRandomInt(1, 100, randomNumberStream);
            }
            randomNumberStream.resetSeedsUsed();
        }
    }

    public void skipRowsUntilStartingRowNumber(long startingRowNumber)
    {
        for (RandomNumberStream randomNumberStream : randomNumberStreamMap.values()) {
            randomNumberStream.skipRows((int) startingRowNumber - 1);  // casting long to int copies C code
        }
    }

    /** 原生 ODS 使用 long 绝对定位；旧接口的 C 兼容强转保持不变。 */
    protected final void skipRowsLong(long startingRowNumber)
    {
        if (startingRowNumber < 1) { throw new IllegalArgumentException("起始行必须为正数"); }
        for (RandomNumberStream stream : randomNumberStreamMap.values()) {
            stream.skipRows(startingRowNumber - 1);
        }
    }

    public RandomNumberStream getRandomNumberStream(GeneratorColumn column)
    {
        return randomNumberStreamMap.get(column);
    }
}
