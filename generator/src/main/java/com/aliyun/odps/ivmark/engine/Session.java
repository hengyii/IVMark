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

import com.aliyun.odps.ivmark.exception.DataGenerationException;
import com.aliyun.odps.ivmark.metadata.Scaling;
import com.aliyun.odps.ivmark.metadata.Table;

import java.util.Optional;

public final class Session
{
    private final Scaling scaling;
    private final Table.Model model;
    private final Optional<Table> table;
    private final int parallelism;
    private final int chunkNumber;

    private Session(double scale, Optional<Table> table, int parallelism, int chunkNumber, Table.Model model)
    {
        this.model = java.util.Objects.requireNonNull(model, "model");
        this.scaling = new Scaling(scale, model);
        this.table = table;
        this.parallelism = parallelism;
        this.chunkNumber = chunkNumber;
    }

    public static Session getDefaultSession()
    {
        return new Session(1, Optional.empty(), 1, 1, Table.Model.ODS);
    }

    public Session withTable(Table table)
    {
        return new Session(scaling.getScale(), Optional.of(table), parallelism, chunkNumber, model);
    }

    public Session withScale(double scale)
    {
        return new Session(scale, table, parallelism, chunkNumber, model);
    }

    public Session withParallelism(int parallelism)
    {
        return new Session(scaling.getScale(), table, parallelism, chunkNumber, model);
    }

    public Session withChunkNumber(int chunkNumber)
    {
        return new Session(scaling.getScale(), table, parallelism, chunkNumber, model);
    }

    public Session withModel(Table.Model model)
    {
        return this.model == model ? this : new Session(scaling.getScale(), table, parallelism, chunkNumber, model);
    }

    public Session withoutTable()
    {
        return table.isPresent() ? new Session(scaling.getScale(), Optional.empty(), parallelism, chunkNumber, model) : this;
    }

    public Scaling getScaling() { return scaling; }
    public Table.Model getModel() { return model; }
    public boolean generateOnlyOneTable() { return table.isPresent(); }
    public int getParallelism() { return parallelism; }
    public int getChunkNumber() { return chunkNumber; }

    // The reference attribute kernel's original default is part of the data identity.
    public boolean isSexist() { return true; }

    public Table getOnlyTableToGenerate()
    {
        if (!table.isPresent()) { throw new DataGenerationException("table not present"); }
        return table.get();
    }
}
