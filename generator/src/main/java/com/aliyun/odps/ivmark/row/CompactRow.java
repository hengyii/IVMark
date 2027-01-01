// Copyright (c) 2026, Alibaba Cloud and its affiliates.
// SPDX-License-Identifier: Apache-2.0

package com.aliyun.odps.ivmark.row;

import com.aliyun.odps.ivmark.metadata.Schema;

import java.math.BigDecimal;
import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.Iterator;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;

/** Read-only JSON scalars in schema order; no retained per-field entries or input keys. */
public final class CompactRow extends AbstractMap<String, Object>
{
    private final Schema.Spec spec;
    private final Object[] values;

    public CompactRow(Schema.Spec spec, Map<String, Object> input)
    {
        this.spec = spec;
        values = new Object[spec.columns.size()];
        for (Schema.Column column : spec.columns) {
            if (!input.containsKey(column.name)) { throw new IllegalArgumentException(spec.name + ": 缺少 " + column.name); }
            Object value = input.get(column.name);
            // Preserve raw scalar types (including invalid column values) for State's validation.
            // Never retain a mutable nested JSON container or a caller-owned value array.
            if (value != null && value.getClass() != String.class && value.getClass() != Long.class &&
                    value.getClass() != Integer.class && value.getClass() != Short.class &&
                    value.getClass() != BigDecimal.class && value.getClass() != Boolean.class) {
                throw new IllegalArgumentException(spec.name + "." + column.name + ": 需要 JSON 标量");
            }
            values[column.getPosition()] = value;
        }
        if (input.size() != values.length) { throw new IllegalArgumentException(spec.name + ": 未知列"); }
    }

    @Override public int size() { return values.length; }
    @Override public boolean containsKey(Object key) { return spec.columnPosition(key) >= 0; }
    @Override public Object get(Object key) {
        int position = spec.columnPosition(key);
        return position < 0 ? null : values[position];
    }
    @Override public Set<String> keySet() { return spec.columnNames(); }
    @Override public Object put(String key, Object value) { throw new UnsupportedOperationException("Read-only ODS row"); }
    @Override public Object remove(Object key) { throw new UnsupportedOperationException("Read-only ODS row"); }
    @Override public void putAll(Map<? extends String, ?> values) { throw new UnsupportedOperationException("Read-only ODS row"); }
    @Override public void clear() { throw new UnsupportedOperationException("Read-only ODS row"); }

    @Override public Set<Entry<String, Object>> entrySet()
    {
        // Views/entries are short-lived, not cached once per row or column.
        return new AbstractSet<Entry<String, Object>>() {
            @Override public int size() { return values.length; }
            @Override public Iterator<Entry<String, Object>> iterator() {
                return new Iterator<Entry<String, Object>>() {
                    private int position;
                    @Override public boolean hasNext() { return position < values.length; }
                    @Override public Entry<String, Object> next() {
                        if (!hasNext()) { throw new NoSuchElementException(); }
                        int index = position++;
                        return new SimpleImmutableEntry<>(spec.columns.get(index).name, values[index]);
                    }
                };
            }
        };
    }
}
