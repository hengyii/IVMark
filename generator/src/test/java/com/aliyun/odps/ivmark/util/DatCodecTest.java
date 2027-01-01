// Copyright (c) 2026, Alibaba Cloud and its affiliates.
// SPDX-License-Identifier: Apache-2.0

package com.aliyun.odps.ivmark.util;

import com.aliyun.odps.ivmark.metadata.Schema;
import com.aliyun.odps.ivmark.row.SourceRow;
import org.testng.annotations.Test;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

import static com.aliyun.odps.ivmark.delta.DeltaConfig.map;
import static org.testng.Assert.*;

public class DatCodecTest
{
    /** Independent strict test decoder; deliberately not the production encoder in reverse. */
    public static String decodeCell(String wire)
    {
        if (wire.equals("\\N")) { return null; }
        StringBuilder out = new StringBuilder();
        for (int i = 0; i < wire.length(); i++) {
            char c = wire.charAt(i);
            if (c == '\\') {
                if (++i == wire.length()) { throw new IllegalArgumentException("DAT trailing escape"); }
                switch (wire.charAt(i)) {
                    case '\\': out.append('\\'); break;
                    case 'p': out.append('|'); break;
                    case 'n': out.append('\n'); break;
                    case 'r': out.append('\r'); break;
                    case 't': out.append('\t'); break;
                    default: throw new IllegalArgumentException("DAT unknown escape");
                }
            }
            else {
                if (c == '|' || Character.isISOControl(c)) { throw new IllegalArgumentException("DAT unescaped control"); }
                out.append(c);
            }
        }
        return JsonCodec.validString(out.toString());
    }

    public static String[] cells(String line)
    {
        if (!line.endsWith("|") || line.indexOf('\n') >= 0 || line.indexOf('\r') >= 0) {
            throw new IllegalArgumentException("DAT missing delimiter or invalid line");
        }
        return line.substring(0, line.length() - 1).split("\\|", -1);
    }

    private static void rejects(Runnable action)
    {
        try { action.run(); fail("Accepted invalid DAT/JSON"); }
        catch (IllegalArgumentException expected) { assertNotNull(expected.getMessage()); }
    }

    @Test public void escapedRawUtf8KeepsNullEmptyAndLiteralMarkersDistinct()
    {
        Schema.Column column = Schema.getInstance().table("s_warehouse").columns.stream()
                .filter(c -> c.type.equals("STRING") && c.nullable).findFirst().get();
        String[][] examples = {{"", ""}, {"-", "-"}, {"null", "null"}, {"NULL", "NULL"}, {"x", "x"},
                {"\\N", "\\\\N"}, {"\\n", "\\\\n"}, {"\\p", "\\\\p"}, {"|", "\\p"}, {"\\", "\\\\"},
                {"\t\n\r\\'\"|中文\uD840\uDC00\uD83D\uDE00e\u0301", "\\t\\n\\r\\\\'\"\\p中文\uD840\uDC00\uD83D\uDE00e\u0301"}};
        assertEquals(SourceRow.encodeField(column, null), "\\N"); assertNull(decodeCell("\\N"));
        for (String[] example : examples) {
            assertEquals(SourceRow.encodeField(column, example[0]), example[1]);
            assertEquals(decodeCell(example[1]), example[0]);
        }
        assertEquals(cells("1||\\N|\\\\N|"), new String[] {"1", "", "\\N", "\\\\N"});
        for (String wire : Arrays.asList("\\", "\\q", "\\n\\", "raw|pipe", "raw\t", "raw\r", "raw\n", "\uD800")) {
            rejects(() -> decodeCell(wire));
        }
        rejects(() -> cells("1|2")); rejects(() -> cells("1|2|\r"));
    }

    @Test public void unsupportedControlsAndUnpairedSurrogatesFailWithoutReplacement()
    {
        Schema.Column column = Schema.getInstance().table("s_warehouse").columns.stream()
                .filter(c -> c.type.equals("STRING") && c.nullable).findFirst().get();
        for (int c = 0; c <= 0x9f; c++) {
            if (!Character.isISOControl((char) c) || c == '\t' || c == '\r' || c == '\n') { continue; }
            String bad = "prefix" + (char) c + "suffix"; rejects(() -> SourceRow.encodeField(column, bad));
        }
        for (String bad : Arrays.asList("\uD800", "\uDC00", "\uD800x", "x\uDC00", "\uD800\uD800")) {
            rejects(() -> SourceRow.encodeField(column, bad));
        }
    }

    @Test public void canonicalSortedKeysMatchPythonEnsureAsciiFalseGolden()
    {
        Map<String, Object> value = map("z", Arrays.asList(3L, map("β", "中文\\N|\n", "a", Long.MIN_VALUE)),
                "a", "é\uD83D\uDE00e\u0301", "\uD800\uDC00", false, "\uE000", null,
                "decimal", new BigDecimal("100.00"), "integer", Long.MAX_VALUE);
        String expected = "{\"a\":\"é\uD83D\uDE00e\u0301\",\"decimal\":\"100.00\",\"integer\":9223372036854775807,\"z\":[3,{\"a\":-9223372036854775808,\"β\":\"中文\\\\N|\\n\"}],\"\uE000\":null,\"\uD800\uDC00\":false}";
        assertEquals(JsonCodec.canonical(value), expected);
        assertEquals(Schema.sha256(expected.getBytes(StandardCharsets.UTF_8)), "2a932ac5339dc86d5bc62dbb385633f68f8b0c84689c729f9dfb91cb93a96381");
        String insertionOrder = JsonCodec.write(value);
        Map<String, Object> reverse = new LinkedHashMap<>(); java.util.List<String> keys = new java.util.ArrayList<>(value.keySet());
        Collections.reverse(keys); for (String key : keys) { reverse.put(key, value.get(key)); }
        assertEquals(JsonCodec.canonical(reverse), expected); assertEquals(JsonCodec.write(value), insertionOrder, "canonical must not mutate maps");
        assertEquals(JsonCodec.canonical(Arrays.asList(new BigDecimal("1E+2"), new BigDecimal("0.00000000000000000001"))), "[\"100\",\"0.00000000000000000001\"]");
        assertNotEquals(JsonCodec.canonical(Arrays.asList(1L, 2L)), JsonCodec.canonical(Arrays.asList(2L, 1L)));
    }

    @Test public void canonicalRejectsFloatsNonStringKeysAndMalformedUnicode()
    {
        for (Object invalid : Arrays.asList(1.0, Float.valueOf(1), Double.NaN, Double.POSITIVE_INFINITY, new Object())) {
            rejects(() -> JsonCodec.canonical(map("nested", Arrays.asList(invalid))));
        }
        rejects(() -> JsonCodec.canonical(Collections.singletonMap(1L, "not a string key")));
        rejects(() -> JsonCodec.canonical(map("\uD800", "bad key")));
        rejects(() -> JsonCodec.canonical(Arrays.asList("\uDC00")));
    }
}
