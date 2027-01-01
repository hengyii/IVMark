// Copyright (c) 2026, Alibaba Cloud and its affiliates.
// SPDX-License-Identifier: Apache-2.0

package com.aliyun.odps.ivmark.util;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** 无额外依赖的严格 JSON 编解码；decimal 在上层规范化为字符串。 */
public final class JsonCodec
{
    private JsonCodec() {}

    public static String write(Object value)
    {
        StringBuilder out = new StringBuilder();
        append(out, value);
        return out.toString();
    }

    /** Python-compatible compact JSON: sorted Unicode keys, exact decimal strings, no floats. */
    public static String canonical(Object value)
    {
        return write(canonicalValue(value));
    }

    private static Object canonicalValue(Object value)
    {
        if (value instanceof Map) {
            List<String> keys = new ArrayList<>();
            for (Object key : ((Map<?, ?>) value).keySet()) {
                if (!(key instanceof String)) { throw new IllegalArgumentException("JSON 对象键必须是字符串"); }
                keys.add(validString((String) key));
            }
            // Python sorts Unicode code points, not UTF-16 surrogate code units.
            keys.sort((left, right) -> {
                int a = 0, b = 0;
                while (a < left.length() && b < right.length()) {
                    int x = left.codePointAt(a), y = right.codePointAt(b);
                    if (x != y) { return Integer.compare(x, y); }
                    a += Character.charCount(x); b += Character.charCount(y);
                }
                return Integer.compare(left.length() - a, right.length() - b);
            });
            Map<String, Object> sorted = new LinkedHashMap<>();
            for (String key : keys) { sorted.put(key, canonicalValue(((Map<?, ?>) value).get(key))); }
            return sorted;
        }
        if (value instanceof Iterable) {
            List<Object> items = new ArrayList<>();
            for (Object item : (Iterable<?>) value) { items.add(canonicalValue(item)); }
            return items;
        }
        if (value instanceof java.math.BigDecimal) { return ((java.math.BigDecimal) value).toPlainString(); }
        if (value == null || value instanceof String || value instanceof Boolean || value instanceof Long || value instanceof Integer) { return value; }
        throw new IllegalArgumentException("未规范化 JSON 类型: " + value.getClass());
    }

    public static String validString(String text)
    {
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (Character.isHighSurrogate(c)) {
                if (++i >= text.length() || !Character.isLowSurrogate(text.charAt(i))) {
                    throw new IllegalArgumentException("无效 Unicode surrogate");
                }
            }
            else if (Character.isLowSurrogate(c)) { throw new IllegalArgumentException("无效 Unicode surrogate"); }
        }
        return text;
    }

    private static void append(StringBuilder out, Object value)
    {
        if (value == null) {
            out.append("null");
        }
        else if (value instanceof String) {
            out.append('"');
            String text = validString((String) value);
            for (int i = 0; i < text.length(); i++) {
                char c = text.charAt(i);
                if (c == '"' || c == '\\') {
                    out.append('\\').append(c);
                }
                else if (c == '\b') { out.append("\\b"); }
                else if (c == '\f') { out.append("\\f"); }
                else if (c == '\n') { out.append("\\n"); }
                else if (c == '\r') { out.append("\\r"); }
                else if (c == '\t') { out.append("\\t"); }
                else if (c < 32) {
                    out.append(String.format(java.util.Locale.ROOT, "\\u%04x", (int) c));
                }
                else { out.append(c); }
            }
            out.append('"');
        }
        else if (value instanceof java.math.BigDecimal) {
            out.append(((java.math.BigDecimal) value).toPlainString());
        }
        else if (value instanceof Boolean || value instanceof Long || value instanceof Integer) {
            out.append(value);
        }
        else if (value instanceof Map) {
            out.append('{');
            boolean first = true;
            for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
                if (!(entry.getKey() instanceof String)) {
                    throw new IllegalArgumentException("JSON 对象键必须是字符串");
                }
                if (!first) {
                    out.append(',');
                }
                first = false;
                append(out, entry.getKey());
                out.append(':');
                append(out, entry.getValue());
            }
            out.append('}');
        }
        else if (value instanceof Iterable) {
            out.append('[');
            boolean first = true;
            for (Object element : (Iterable<?>) value) {
                if (!first) {
                    out.append(',');
                }
                first = false;
                append(out, element);
            }
            out.append(']');
        }
        else {
            throw new IllegalArgumentException("未规范化 JSON 类型: " + value.getClass());
        }
    }

    public static Object read(String text)
    {
        Parser parser = new Parser(text);
        Object result = parser.value();
        parser.space();
        if (parser.index != text.length()) {
            throw parser.error();
        }
        return result;
    }

    private static final class Parser
    {
        private final String text;
        private int index;

        private Parser(String text) { this.text = text; }
        private IllegalArgumentException error() { return new IllegalArgumentException("无效 JSON，位置 " + index); }
        private void space() {
            while (index < text.length() && " \t\r\n".indexOf(text.charAt(index)) >= 0) {
                index++;
            }
        }
        private boolean take(char c) {
            space();
            if (index < text.length() && text.charAt(index) == c) {
                index++;
                return true;
            }
            return false;
        }
        private void require(char c) { if (!take(c)) { throw error(); } }

        private Object value()
        {
            space();
            if (index >= text.length()) { throw error(); }
            char c = text.charAt(index);
            if (c == '"') { return string(); }
            if (take('{')) {
                Map<String, Object> result = new LinkedHashMap<>();
                if (take('}')) { return result; }
                do {
                    space();
                    String key = string();
                    require(':');
                    if (result.containsKey(key)) { throw error(); }
                    result.put(key, value());
                } while (take(','));
                require('}');
                return result;
            }
            if (take('[')) {
                List<Object> result = new ArrayList<>();
                if (take(']')) { return result; }
                do { result.add(value()); } while (take(','));
                require(']');
                return result;
            }
            if (text.startsWith("true", index)) { index += 4; return true; }
            if (text.startsWith("false", index)) { index += 5; return false; }
            if (text.startsWith("null", index)) { index += 4; return null; }
            int start = index;
            if (c == '-') { index++; }
            if (index >= text.length() || text.charAt(index) < '0' || text.charAt(index) > '9') { throw error(); }
            if (text.charAt(index) == '0') { index++; }
            else {
                while (index < text.length() && text.charAt(index) >= '0' && text.charAt(index) <= '9') { index++; }
            }
            boolean decimal = false;
            if (index < text.length() && text.charAt(index) == '.') {
                decimal = true; index++;
                int digits = index;
                while (index < text.length() && text.charAt(index) >= '0' && text.charAt(index) <= '9') { index++; }
                if (digits == index) { throw error(); }
            }
            if (index < text.length() && (text.charAt(index) == 'e' || text.charAt(index) == 'E')) {
                decimal = true; index++;
                if (index < text.length() && (text.charAt(index) == '+' || text.charAt(index) == '-')) { index++; }
                int digits = index;
                while (index < text.length() && text.charAt(index) >= '0' && text.charAt(index) <= '9') { index++; }
                if (digits == index) { throw error(); }
            }
            try {
                String number = text.substring(start, index);
                if (decimal) { return new java.math.BigDecimal(number); }
                return Long.parseLong(number);
            }
            catch (NumberFormatException e) { throw error(); }
        }

        private String string()
        {
            require('"');
            StringBuilder out = new StringBuilder();
            while (index < text.length()) {
                char c = text.charAt(index++);
                if (c == '"') { return validString(out.toString()); }
                if (c < 32) { throw error(); }
                if (c != '\\') { out.append(c); continue; }
                if (index >= text.length()) { throw error(); }
                c = text.charAt(index++);
                switch (c) {
                    case '"': case '\\': case '/': out.append(c); break;
                    case 'b': out.append('\b'); break;
                    case 'f': out.append('\f'); break;
                    case 'n': out.append('\n'); break;
                    case 'r': out.append('\r'); break;
                    case 't': out.append('\t'); break;
                    case 'u':
                        if (index + 4 > text.length()) { throw error(); }
                        for (int i = index; i < index + 4; i++) {
                            if ("0123456789abcdefABCDEF".indexOf(text.charAt(i)) < 0) { throw error(); }
                        }
                        out.append((char) Integer.parseInt(text.substring(index, index + 4), 16));
                        index += 4;
                        break;
                    default: throw error();
                }
            }
            throw error();
        }
    }
}
