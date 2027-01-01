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

import java.util.Objects;
import java.util.Optional;

public class ColumnType
{
    public enum Base
    {
        INTEGER,
        IDENTIFIER,
        DATE,
        DECIMAL,
        VARCHAR,
        CHAR,
        TIME,
        STRING
    }

    private final Base kind;
    private final Integer width;
    private final Integer fractionalDigits;

    private ColumnType(Integer width, Integer fractionalDigits, Base kind)
    {
        boolean requiresWidth = kind == Base.VARCHAR || kind == Base.DECIMAL;
        if ((requiresWidth && width == null) || (kind == Base.DECIMAL && fractionalDigits == null)) {
            throw new IllegalStateException();
        }
        this.kind = kind;
        this.width = width;
        this.fractionalDigits = fractionalDigits;
    }

    static ColumnType withDimensions(Base kind, Integer width, Integer fractionalDigits)
    {
        return new ColumnType(width, fractionalDigits, kind);
    }

    public ColumnType(Base base, int precision, int scale)
    {
        this(precision, scale, base);
    }

    public ColumnType(Base base, int precision)
    {
        this(precision, null, base);
    }

    public ColumnType(Base base)
    {
        this(null, null, base);
    }

    public Base getBase()
    {
        return kind;
    }

    public Optional<Integer> getPrecision()
    {
        return Optional.ofNullable(width);
    }

    public Optional<Integer> getScale()
    {
        return Optional.ofNullable(fractionalDigits);
    }

    @Override
    public boolean equals(Object other)
    {
        if (other != null && other.getClass() == getClass()) {
            ColumnType value = (ColumnType) other;
            return kind == value.kind && Objects.equals(width, value.width) &&
                    Objects.equals(fractionalDigits, value.fractionalDigits);
        }
        return false;
    }

    @Override
    public int hashCode()
    {
        int hash = 31 + Objects.hashCode(kind);
        hash = 31 * hash + Objects.hashCode(width);
        return 31 * hash + Objects.hashCode(fractionalDigits);
    }
}
