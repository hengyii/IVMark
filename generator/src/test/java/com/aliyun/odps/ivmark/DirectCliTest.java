// Copyright (c) 2026, Alibaba Cloud and its affiliates.
// SPDX-License-Identifier: Apache-2.0

package com.aliyun.odps.ivmark;

import com.aliyun.odps.ivmark.engine.DataGenerator;
import com.aliyun.odps.ivmark.engine.GenerationOptions;
import com.aliyun.odps.ivmark.engine.direct.DirectDataGenerator;
import com.aliyun.odps.ivmark.engine.direct.DirectDataGeneratorTest;
import com.aliyun.odps.ivmark.metadata.Schema;
import com.aliyun.odps.ivmark.util.JsonCodec;
import com.google.common.io.ByteStreams;
import org.testng.annotations.Test;
import picocli.CommandLine;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import static org.testng.Assert.*;

public class DirectCliTest
{
    private static final class Result
    {
        final int exit; final String out, err;
        Result(int exit, String out, String err) { this.exit = exit; this.out = out; this.err = err; }
    }
    private static Result run(byte[] input, String... args) throws Exception { return run(new ByteArrayInputStream(input), args); }
    private static Result run(InputStream input, String... args) throws Exception
    {
        InputStream oldIn = System.in; PrintStream oldOut = System.out, oldErr = System.err;
        ByteArrayOutputStream out = new ByteArrayOutputStream(), err = new ByteArrayOutputStream();
        try {
            System.setIn(input); System.setOut(new PrintStream(out, true, "UTF-8")); System.setErr(new PrintStream(err, true, "UTF-8"));
            int exit = CliTestSupport.commandLine().execute(args);
            return new Result(exit, out.toString("UTF-8"), err.toString("UTF-8"));
        }
        finally { System.setIn(oldIn); System.setOut(oldOut); System.setErr(oldErr); }
    }
    private static Result run(Map<String, Object> request) throws Exception
    {
        return run(JsonCodec.write(request).getBytes(StandardCharsets.UTF_8), request.get("action").toString(), "--input", "-");
    }
    private static Map<String, Object> request(String action, String table, int shards, int shard)
    {
        // CLI examples are single-shard only; stream fixtures use full-domain small tables.
        Map<String, Object> config = DirectDataGeneratorTest.config(0, 43), cdc = Schema.object(config.get("cdc"));
        cdc.put("groups", Arrays.asList("store", "warehouse"));
        cdc.put("group_options", Collections.singletonMap("warehouse", Collections.singletonMap("profile", "update")));
        Map<String, Object> packet = DirectDataGeneratorTest.request(config, action, table, action.equals("history") ? 0 : 2, shards, shard);
        if (!action.equals("metadata")) { packet.put("framing", "records"); }
        return packet;
    }
    private static byte[] lines(String... records)
    {
        return (String.join("\n", records) + "\n").getBytes(StandardCharsets.UTF_8);
    }
    private static Map<String, Object> copy(Map<String, Object> request) { return Schema.object(JsonCodec.read(JsonCodec.write(request))); }
    private static long dataCount(Result result)
    {
        boolean framed = result.err.contains("\"framing\":\"records\"");
        return Arrays.stream(result.out.split("\n")).filter(line -> !line.isEmpty() && (!framed || !line.startsWith("C|"))).count();
    }
    private static void receipts(Result result, String action, int requests)
    {
        List<Map<String, Object>> receipts = new ArrayList<>(); Set<Object> shards = new HashSet<>(); long reported = 0;
        for (String line : result.err.split("\n")) {
            if (line.isEmpty()) { continue; }
            Map<String, Object> receipt = Schema.object(JsonCodec.read(line));
            assertEquals(receipt.keySet(), new HashSet<>(Arrays.asList("receipt_version", "complete", "model", "data_format", "framing", "action", "table", "batch_id", "shards", "shard", "request_sha256", "physical_count")));
            assertEquals(receipt.get("receipt_version"), "generator-completion-v1"); assertEquals(receipt.get("complete"), Boolean.TRUE);
            assertEquals(receipt.get("model"), "generator-v6"); assertEquals(receipt.get("data_format"), "generator-dat-v1");
            assertEquals(receipt.get("action"), action); assertTrue(receipt.get("request_sha256").toString().matches("[0-9a-f]{64}"));
            assertTrue(shards.add(receipt.get("shard"))); reported += ((Number) receipt.get("physical_count")).longValue(); receipts.add(receipt);
        }
        assertEquals(receipts.size(), requests); assertEquals(reported, dataCount(result));
        if (requests == 0) { return; }
        boolean framed = receipts.get(0).get("framing").equals("records");
        long pending = 0; int completions = 0;
        for (String line : result.out.split("\n")) {
            if (line.isEmpty()) { continue; }
            assertTrue(line.endsWith("|")); assertFalse(line.contains("\r"));
            if (!framed) { continue; }
            String[] fields = com.aliyun.odps.ivmark.util.DatCodecTest.cells(line);
            Map<String, Object> receipt = receipts.get(completions); assertEquals(Long.valueOf(fields[1]), receipt.get("shard"));
            assertEquals(fields.length, Schema.getInstance().table(receipt.get("table").toString()).columns.size() + 3);
            if (fields[0].equals("C")) {
                assertEquals(Long.parseLong(fields[2]), pending); assertEquals(receipt.get("physical_count"), pending);
                for (int i = 3; i < fields.length; i++) { assertEquals(fields[i], "\\N"); }
                pending = 0; completions++;
            }
            else {
                assertTrue(action.equals("delta") ? Arrays.asList("I", "U", "D").contains(fields[0]) : fields[0].equals("R"));
                assertEquals(fields[2], "\\N"); pending++;
            }
        }
        if (framed) { assertEquals(completions, requests); assertEquals(pending, 0L); }
        else { assertEquals(requests, 1); assertEquals(receipts.get(0).get("framing"), "none"); }
    }

    @Test public void strictCliMutualExclusionAndMalformedStdin() throws Exception
    {
        Map<String, Object> request = DirectDataGeneratorTest.request(DirectDataGeneratorTest.config(12, 42), "metadata", null, 0, 1, 0);
        Result valid = run(request); assertEquals(valid.exit, 0, valid.err); assertEquals(valid.err, "");
        Map<String, Object> metadata = Schema.object(JsonCodec.read(valid.out)); assertEquals(metadata.get("model"), "generator-v6");
        assertEquals(((List<?>) metadata.get("tables")).size(), 36);
        for (String[] mixed : new String[][] {{"--config", "missing.json"}, {"--table", "s_purchase"}, {"--seed", "42"}, {"--batch", "0"},
                {"--scale", "1"}, {"--example", "12"}, {"--parallel", "1"}, {"--child", "1"}, {"--stream"}, {"--stdout=false"}}) {
            List<String> args = new ArrayList<>(Arrays.asList("metadata", "--input", "-")); args.addAll(Arrays.asList(mixed));
            Result failed = run(JsonCodec.write(request).getBytes(StandardCharsets.UTF_8), args.toArray(new String[0]));
            assertNotEquals(failed.exit, 0, args.toString()); assertEquals(failed.out, ""); assertFalse(failed.err.contains("\"complete\":true"));
        }
        Map<String, Object> exhausted = DirectDataGeneratorTest.config(12, 42), cdc = Schema.object(exhausted.get("cdc"));
        cdc.put("groups", Arrays.asList("store_orders")); cdc.put("profile", "delete"); cdc.put("group_options", Collections.emptyMap());
        cdc.put("delta_sizes", Collections.singletonMap("size", "1"));
        Result capacity = run(DirectDataGeneratorTest.request(exhausted, "delta", "s_purchase", 2, 1, 0));
        assertNotEquals(capacity.exit, 0); assertEquals(capacity.out, ""); assertTrue(capacity.err.contains("SCHEDULE_CAPACITY"));
        request.put("horizon", Long.MAX_VALUE); Result obsolete = run(request); assertNotEquals(obsolete.exit, 0); assertEquals(obsolete.out, "");
        for (byte[] invalid : new byte[][] {new byte[] {(byte) 0xc3, 0x28}, "{} trailing".getBytes(StandardCharsets.UTF_8), new byte[1048577]}) {
            Result failed = run(invalid, "metadata", "--input", "-"); assertNotEquals(failed.exit, 0); assertEquals(failed.out, "");
            assertFalse(failed.err.contains("\"complete\":true"));
        }
    }
    @Test public void frozenModelVersionsAreRejectedBeforeDataOutput() throws Exception
    {
        for (Object version : Arrays.asList("ods-direct-v1", "ods-direct-v2", "ods-direct-v3", "ods-direct-v4", "generator-v5", "generator-request-v1", "generator-v6", 1L)) {
            Map<String, Object> request = request("history", "s_store", 1, 0); request.put("version", version);
            Result rejected = run(request); assertNotEquals(rejected.exit, 0); assertEquals(rejected.out, ""); assertTrue(rejected.err.contains("Unsupported"));
            assertFalse(rejected.err.contains("\"complete\":true"));
        }
    }
    @Test public void metadataBatchAndHostFieldsHaveOneStrictContract() throws Exception
    {
        Map<String, Object> request = request("metadata", null, 1, 0); Result valid = run(request); assertEquals(valid.exit, 0, valid.err);
        Map<String, Object> metadata = Schema.object(JsonCodec.read(valid.out)); assertEquals(metadata.get("batch_id"), 2L);
        assertEquals(metadata.get("horizon"), 2L); assertEquals(metadata.get("max_horizon"), 128L);
        assertFalse(Schema.object(metadata.get("logical_counts")).isEmpty()); assertFalse(metadata.containsKey("native_baseline_byte_equivalent"));
        assertEquals(metadata.get("full_sf_admission"), false);
        assertEquals(metadata.get("protocol"), "generator-dat-v1"); assertEquals(metadata.get("data_format"), "generator-dat-v1");
        assertEquals(metadata.get("framed_protocol"), "generator-framed-v1"); assertEquals(metadata.get("encoding"), "UTF-8");
        assertEquals(metadata.get("delimiter"), "|"); assertEquals(metadata.get("null"), "\\N");
        assertEquals(metadata.get("line_ending"), "LF"); assertEquals(metadata.get("trailing_delimiter"), true);
        assertEquals(Schema.object(metadata.get("escapes")), com.aliyun.odps.ivmark.delta.DeltaConfig.map("\\", "\\\\", "|", "\\p", "\n", "\\n", "\r", "\\r", "\t", "\\t"));
        assertFalse(metadata.containsKey("framing"));
        assertEquals(Schema.object(metadata.get("return_sampling")), Schema.object(JsonCodec.read("{\"algorithm\":\"return-tree-certified-v1\",\"probability\":\"1/10\",\"persistent_index\":false,\"finite_budget_failures\":true}")));
        for (Object table : (List<?>) metadata.get("tables")) { assertTrue(Schema.object(table).containsKey("history_count")); assertFalse(Schema.object(table).containsKey("baseline_count")); }
        for (String field : Arrays.asList("table", "shards", "jar", "action", "horizon", "framing")) {
            Map<String, Object> bad = copy(request);
            if (field.equals("table")) { bad.put(field, "s_inventory"); }
            else if (field.equals("jar")) { Schema.object(Schema.object(bad.get("config")).get("generate")).put("jar", "artifact.jar"); }
            else if (field.equals("action")) { bad.put(field, "snapshot"); }
            else { bad.put(field, 2L); }
            Result rejected = run(JsonCodec.write(bad).getBytes(StandardCharsets.UTF_8), "metadata", "--input", "-");
            assertNotEquals(rejected.exit, 0); assertEquals(rejected.out, "");
        }
    }
    @Test public void transportUsesOnlyOriginalSchemaColumns() throws Exception
    {
        for (String action : Arrays.asList("history", "snapshot", "delta")) {
            for (Schema.Spec table : Schema.getInstance().tables().values()) {
                for (String framing : Arrays.asList("none", "records")) {
                    Map<String, Object> request = DirectDataGeneratorTest.request(DirectDataGeneratorTest.config(12, 43), action, table.name, action.equals("history") ? 0 : 2, 1, 0);
                    request.put("framing", framing); Result result = run(request); assertEquals(result.exit, 0, result.err);
                    Map<String, Object> receipt = Schema.object(JsonCodec.read(result.err));
                    assertEquals(receipt.get("request_sha256"), Schema.sha256(JsonCodec.canonical(request).getBytes(StandardCharsets.UTF_8)));
                    for (String line : result.out.split("\n")) {
                        if (line.isEmpty()) { continue; }
                        String[] fields = com.aliyun.odps.ivmark.util.DatCodecTest.cells(line);
                        int offset = framing.equals("records") ? 3 : action.equals("delta") ? 1 : 0;
                        assertEquals(fields.length, table.columns.size() + offset);
                        if (framing.equals("records") && fields[0].equals("C")) { continue; }
                        if (action.equals("delta")) {
                            assertTrue(Arrays.asList("I", "U", "D").contains(fields[0]));
                            if (table.scd) { assertEquals(fields[0], "I"); }
                        }
                        else if (framing.equals("records")) { assertEquals(fields[0], "R"); }
                        for (int i = 0; i < table.columns.size(); i++) {
                            Schema.Column column = table.columns.get(i); String field = fields[offset + i];
                            if (field.equals("\\N")) { assertTrue(column.nullable, table.name + "/" + column.name); }
                            else if (column.type.equals("STRING")) {
                                String decoded = com.aliyun.odps.ivmark.util.DatCodecTest.decodeCell(field);
                                assertEquals(com.aliyun.odps.ivmark.row.SourceRow.encodeField(column, decoded), field, column.name);
                            }
                            else if (column.type.equals("BIGINT")) { assertEquals(Long.toString(Long.parseLong(field)), field, column.name); }
                            else { assertEquals(column.normalize(field).toString(), field, column.name); }
                        }
                    }
                    assertFalse(result.out.contains("\t")); assertFalse(result.out.contains("\r"));
                    if (!result.out.isEmpty()) { assertTrue(result.out.endsWith("|\n")); }
                    receipts(result, action, 1);
                }
            }
        }
    }
    @Test public void streamMatchesSingleRequestBytesAndPerShardCounts() throws Exception
    {
        for (String action : Arrays.asList("history", "snapshot", "delta")) {
            for (String table : Arrays.asList("reason", "s_warehouse", "s_store")) {
                for (int[] order : new int[][] {{2, 0, 1}, {3, 1, 0, 2}}) {
                    StringBuilder input = new StringBuilder(), out = new StringBuilder(), err = new StringBuilder();
                    for (int shard : order) {
                        Map<String, Object> request = request(action, table, order.length, shard); Result single = run(request);
                        assertEquals(single.exit, 0, single.err); receipts(single, action, 1);
                        input.append(JsonCodec.write(request)).append('\n'); out.append(single.out); err.append(single.err);
                    }
                    byte[] bytes = input.toString().getBytes(StandardCharsets.UTF_8); Result stream = run(bytes, action, "--input", "-", "--stream");
                    assertEquals(stream.exit, 0, stream.err); assertEquals(stream.out, out.toString()); assertEquals(stream.err, err.toString()); receipts(stream, action, order.length);
                    Result unsharded = run(request(action, table, 1, 0)); assertEquals(unsharded.exit, 0, unsharded.err); assertEquals(dataCount(stream), dataCount(unsharded));
                    if (action.equals("delta")) {
                        if (table.equals("reason")) { assertEquals(dataCount(unsharded), 0L); assertTrue(unsharded.out.startsWith("C|0|0|")); }
                        else {
                            Set<String> operations = new HashSet<>(); Schema.Spec spec = Schema.getInstance().table(table);
                            int opType = spec.columns.stream().filter(c -> c.name.equals("op_type")).findFirst().get().getPosition() + 3;
                            for (String line : unsharded.out.split("\n")) {
                                if (line.isEmpty() || line.startsWith("C|")) { continue; }
                                String[] fields = com.aliyun.odps.ivmark.util.DatCodecTest.cells(line); assertEquals(fields[0], table.equals("s_store") ? "I" : "U"); operations.add(fields[opType]);
                            }
                            assertEquals(operations, new HashSet<>(table.equals("s_store") ? Arrays.asList("I", "U", "D") : Arrays.asList("U")));
                        }
                    }
                    Result notStream = run(bytes, action, "--input", "-"); assertNotEquals(notStream.exit, 0); assertEquals(notStream.out, "");
                }
            }
        }
    }
    @Test public void emptyAndPartialStreamsNeedNoAggregateReceipt() throws Exception
    {
        Result empty = run(new byte[0], "history", "--input", "-", "--stream"); assertEquals(empty.exit, 0, empty.err); assertEquals(empty.out, ""); assertEquals(empty.err, "");
        Map<String, Object> first = request("history", "s_store", 4, 3), second = request("history", "s_store", 4, 1);
        Result a = run(first), b = run(second), partial = run(lines(JsonCodec.write(first), JsonCodec.write(second)), "history", "--input", "-", "--stream");
        assertEquals(partial.exit, 0, partial.err); assertEquals(partial.out, a.out + b.out); assertEquals(partial.err, a.err + b.err); receipts(partial, "history", 2);
    }
    @Test public void streamRejectsDuplicateAndChangedBindingsBeforeNextShard() throws Exception
    {
        Map<String, Object> first = request("snapshot", "s_store", 4, 0), last = request("snapshot", "s_store", 4, 2); Result prefix = run(first); assertEquals(prefix.exit, 0, prefix.err);
        for (String field : Arrays.asList("shard", "table", "action", "seed", "shards", "horizon", "batch_id", "mechanisms", "config", "framing")) {
            Map<String, Object> bad = request("snapshot", "s_store", 4, 1);
            if (field.equals("shard")) { bad.put(field, 0L); } else if (field.equals("table")) { bad.put(field, "s_inventory"); }
            else if (field.equals("action")) { bad.put(field, "delta"); } else if (field.equals("seed")) { Schema.object(Schema.object(bad.get("config")).get("generate")).put("seed", 44L); }
            else if (field.equals("shards") || field.equals("horizon")) { bad.put(field, 3L); } else if (field.equals("batch_id")) { bad.put(field, 1L); }
            else if (field.equals("mechanisms")) { Schema.object(bad.get(field)).put("category_count", 11L); }
            else if (field.equals("framing")) { bad.put(field, "none"); }
            else { Schema.object(Schema.object(bad.get("config")).get("cdc")).put("lookback_days", 364L); }
            Result failed = run(lines(JsonCodec.write(first), JsonCodec.write(bad), JsonCodec.write(last)), "snapshot", "--input", "-", "--stream");
            assertNotEquals(failed.exit, 0, field); assertEquals(failed.out, prefix.out, field); receipts(prefix, "snapshot", 1);
        }
        Result rejected = run(lines(JsonCodec.write(request("metadata", null, 1, 0))), "snapshot", "--input", "-", "--stream");
        assertNotEquals(rejected.exit, 0); assertEquals(rejected.out, "");
    }
    @Test public void streamRejectsBadFramingUtf8AndLaterJsonWithoutContinuing() throws Exception
    {
        Map<String, Object> first = request("history", "s_store", 4, 0), last = request("history", "s_store", 4, 2);
        String valid = JsonCodec.write(request("history", "s_store", 4, 1)); byte[] head = lines(JsonCodec.write(first)), tail = lines(JsonCodec.write(last));
        byte[] oversized = new byte[1048578]; Arrays.fill(oversized, (byte) ' '); byte[] json = valid.getBytes(StandardCharsets.UTF_8);
        System.arraycopy(json, 0, oversized, 0, json.length); oversized[oversized.length - 1] = '\n'; Result prefix = run(first);
        for (byte[] bad : new byte[][] {lines(""), lines(" "), new byte[] {(byte) 0xc3, 0x28, '\n'}, (valid + "\r\n").getBytes(StandardCharsets.UTF_8),
                (valid + "\r \n").getBytes(StandardCharsets.UTF_8), oversized, lines("{broken}"), lines("{} trailing"), lines(valid + valid), json, new byte[] {(byte) 0xc3}}) {
            ByteArrayOutputStream input = new ByteArrayOutputStream(); input.write(head); input.write(bad); input.write(tail);
            Result failed = run(input.toByteArray(), "history", "--input", "-", "--stream"); assertNotEquals(failed.exit, 0); assertEquals(failed.out, prefix.out);
            assertTrue(failed.err.startsWith(prefix.err));
            assertEquals(failed.err.split("\"receipt_version\"", -1).length - 1, 1);
        }
        Result blank = run(lines("", JsonCodec.write(last)), "history", "--input", "-", "--stream"); assertNotEquals(blank.exit, 0); assertEquals(blank.out, "");
    }
    @Test public void streamAllowsOneMiBPerLineAndAll128DistinctRequests() throws Exception
    {
        ByteArrayOutputStream input = new ByteArrayOutputStream(); StringBuilder out = new StringBuilder(), err = new StringBuilder();
        for (int shard : new int[] {2, 0, 1}) {
            Map<String, Object> request = request("history", "s_store", 3, shard); byte[] padded = new byte[1048576]; Arrays.fill(padded, (byte) ' ');
            byte[] json = JsonCodec.write(request).getBytes(StandardCharsets.UTF_8); System.arraycopy(json, 0, padded, 0, json.length); input.write(padded); input.write('\n');
            Result single = run(request); assertEquals(single.exit, 0, single.err); out.append(single.out); err.append(single.err);
        }
        Result padded = run(input.toByteArray(), "history", "--input", "-", "--stream"); assertEquals(padded.exit, 0, padded.err);
        assertEquals(padded.out, out.toString()); assertEquals(padded.err, err.toString()); receipts(padded, "history", 3);
        Result unsharded = run(request("history", "reason", 1, 0)); assertEquals(unsharded.exit, 0, unsharded.err);
        input.reset(); out.setLength(0); err.setLength(0); int emptyShards = 0;
        for (int shard = 127; shard >= 0; shard--) {
            Map<String, Object> request = request("history", "reason", 128, shard); input.write(lines(JsonCodec.write(request)));
            Result single = run(request); assertEquals(single.exit, 0, single.err); receipts(single, "history", 1); out.append(single.out); err.append(single.err);
            if (dataCount(single) == 0) { emptyShards++; }
        }
        Result maximum = run(input.toByteArray(), "history", "--input", "-", "--stream"); assertEquals(maximum.exit, 0, maximum.err);
        assertEquals(maximum.out, out.toString()); assertEquals(maximum.err, err.toString());
        receipts(maximum, "history", 128); assertEquals(dataCount(maximum), dataCount(unsharded)); assertTrue(dataCount(unsharded) > 0); assertTrue(emptyShards > 0);
    }
    @Test public void streamConsumesEachLineImmediatelyAndPropagatesConsumerFailure() throws Exception
    {
        byte[] first = lines(JsonCodec.write(request("history", "s_store", 4, 3))), second = lines(JsonCodec.write(request("history", "s_store", 4, 1)));
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(); bytes.write(first); bytes.write(second); byte[] input = bytes.toByteArray(); int[] accepted = {0};
        class GatedInput extends InputStream {
            int position;
            private void boundary() { if (position >= first.length && accepted[0] == 0) { fail("Read next request before consuming first line"); } }
            @Override public int read() { boundary(); return position == input.length ? -1 : input[position++] & 0xff; }
            @Override public int read(byte[] target, int offset, int length) {
                boundary(); if (position == input.length) { return -1; }
                int count = Math.min(length, (position < first.length ? first.length : input.length) - position);
                System.arraycopy(input, position, target, offset, count); position += count; return count;
            }
        }
        GenerationOptions options = new GenerationOptions("history"); CommandLine command = new CommandLine(CommandLine.Model.CommandSpec.create().name("history"));
        options.bindCommandLine(command); command.parseArgs("--input", "-", "--stream"); InputStream oldIn = System.in;
        try {
            GatedInput source = new GatedInput(); System.setIn(source); options.readStream(packet -> {
                assertEquals(source.position, accepted[0] == 0 ? first.length : input.length);
                assertEquals(((Number) packet.get("shard")).intValue(), accepted[0] == 0 ? 3 : 1); accepted[0]++;
            }); assertEquals(accepted[0], 2);
            accepted[0] = 0; GatedInput failing = new GatedInput(); System.setIn(failing); IllegalStateException injected = new IllegalStateException("consumer failure");
            try { options.readStream(packet -> { throw injected; }); fail("Consumer failure swallowed"); } catch (IllegalStateException expected) { assertSame(expected, injected); }
            assertEquals(failing.position, first.length); assertEquals(accepted[0], 0);
        }
        finally { System.setIn(oldIn); }
    }
    @Test public void streamReadAndOutputFailuresHaveNonzeroExit() throws Exception
    {
        Map<String, Object> request = request("history", "s_store", 4, 0); byte[] first = lines(JsonCodec.write(request));
        InputStream failing = new InputStream() {
            int position;
            @Override public int read() throws IOException { if (position == first.length) { throw new IOException("injected input failure"); } return first[position++] & 0xff; }
            @Override public int read(byte[] target, int offset, int length) throws IOException {
                if (position == first.length) { throw new IOException("injected input failure"); }
                int count = Math.min(length, first.length - position); System.arraycopy(first, position, target, offset, count); position += count; return count;
            }
        };
        Result prefix = run(request), failed = run(failing, "history", "--input", "-", "--stream");
        assertEquals(prefix.exit, 0, prefix.err); assertNotEquals(failed.exit, 0); assertEquals(failed.out, prefix.out); assertTrue(failed.err.contains("injected input failure"));
        for (String action : Arrays.asList("history", "delta")) {
            for (boolean stdout : new boolean[] {true, false}) {
                InputStream oldIn = System.in; PrintStream oldOut = System.out, oldErr = System.err; ByteArrayOutputStream out = new ByteArrayOutputStream(), err = new ByteArrayOutputStream();
                PrintStream broken = new PrintStream(stdout ? out : err, true, "UTF-8") {
                    boolean failed;
                    @Override public void write(byte[] bytes, int offset, int length) {
                        if (!failed) { failed = true; throw new IllegalStateException("injected output failure"); }
                        super.write(bytes, offset, length);
                    }
                };
                try {
                    System.setIn(new ByteArrayInputStream(lines(JsonCodec.write(request(action, "s_store", 4, 0)), JsonCodec.write(request(action, "s_store", 4, 1)))));
                    System.setOut(stdout ? broken : new PrintStream(out, true, "UTF-8")); System.setErr(stdout ? new PrintStream(err, true, "UTF-8") : broken);
                    int exit = CliTestSupport.commandLine().execute(action, "--input", "-", "--stream"); assertNotEquals(exit, 0);
                    String partial = out.toString("UTF-8");
                    assertFalse(partial.startsWith("C|") || partial.contains("\nC|"), "failed output channels cannot certify a shard");
                    if (!stdout) { assertFalse(err.toString("UTF-8").contains("\"complete\":true")); }
                    assertTrue(err.toString("UTF-8").contains("injected output failure"));
                }
                finally { System.setIn(oldIn); System.setOut(oldOut); System.setErr(oldErr); }
            }
        }
    }
    @Test public void oldBooleanRoutesAndMachineHumanMixNeverCreateFiles() throws Exception
    {
        java.nio.file.Path directory = java.nio.file.Paths.get(System.getProperty("user.dir")); Set<String> before = entries(directory);
        for (String old : Arrays.asList("--ods-direct", "--ods-direct=false", "--ods-direct-stream", "--ods-direct-stream=false", "--ods", "--ods=false", "--ods-replay", "--ods-select-orders", "--delta", "--ddl", "--ods-lineage", "--ods-closed-sample")) {
            for (String[] args : new String[][] {{old}, {"history", "--input", "-", old}}) {
                Result failed = run(lines(JsonCodec.write(request("history", "s_store", 1, 0))), args); assertNotEquals(failed.exit, 0); assertEquals(failed.out, ""); assertEquals(entries(directory), before);
            }
        }
        for (String[] extra : new String[][] {{"--table", "s_store"}, {"--scale", "1"}, {"--seed", "42"}, {"--example", "12"}, {"--batch", "0"}, {"--parallel", "1"}, {"--child", "1"}, {"--config", "missing.json"}, {"--stream=false"}}) {
            List<String> args = new ArrayList<>(Arrays.asList("history", "--input", "-", "--stream")); args.addAll(Arrays.asList(extra));
            Result failed = run(lines(JsonCodec.write(request("history", "s_store", 1, 0))), args.toArray(new String[0])); assertNotEquals(failed.exit, 0); assertEquals(failed.out, "");
        }
    }
    private static Set<String> entries(java.nio.file.Path directory) throws Exception
    {
        try (java.util.stream.Stream<java.nio.file.Path> paths = java.nio.file.Files.list(directory)) { return paths.map(path -> path.getFileName().toString()).collect(java.util.stream.Collectors.toSet()); }
    }
    private static Result fork(byte[] input, String... args) throws Exception
    {
        List<String> command = new ArrayList<>(Arrays.asList(System.getProperty("java.home") + "/bin/java", "-cp", System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")), DataGenerator.class.getName()));
        command.addAll(Arrays.asList(args)); Process process = new ProcessBuilder(command).start(); ExecutorService readers = Executors.newFixedThreadPool(2);
        try {
            Future<byte[]> out = readers.submit(() -> ByteStreams.toByteArray(process.getInputStream())), err = readers.submit(() -> ByteStreams.toByteArray(process.getErrorStream()));
            process.getOutputStream().write(input); process.getOutputStream().close(); assertTrue(process.waitFor(30, TimeUnit.SECONDS), "Cross-JVM timeout");
            return new Result(process.exitValue(), new String(out.get(), StandardCharsets.UTF_8), new String(err.get(), StandardCharsets.UTF_8));
        }
        finally { process.destroyForcibly(); readers.shutdownNow(); }
    }
    @Test(timeOut = 180000) public void streamForkProcessesRequestsAndExitsNonzeroOnLaterFailure() throws Exception
    {
        for (String action : Arrays.asList("history", "delta")) {
            Map<String, Object> first = request(action, "s_store", 4, 3), second = request(action, "s_store", 4, 1); Result a = run(first), b = run(second);
            byte[] input = lines(JsonCodec.write(first), JsonCodec.write(second)); Result success = fork(input, action, "--input", "-", "--stream");
            assertEquals(success.exit, 0, success.err); assertEquals(success.out, a.out + b.out); assertEquals(success.err, a.err + b.err); receipts(success, action, 2);
            Result failed = fork(lines(JsonCodec.write(first), "{broken}", JsonCodec.write(second)), action, "--input", "-", "--stream");
            assertNotEquals(failed.exit, 0); assertEquals(failed.out, a.out); assertTrue(failed.err.startsWith(a.err)); assertFalse(failed.err.contains("\"shard\":1"));
            Result notStream = fork(input, action, "--input", "-"); assertNotEquals(notStream.exit, 0); assertEquals(notStream.out, "");
        }
    }
    @Test(timeOut = 60000) public void separateJvmAndOutOfOrderBatchDeterminism() throws Exception
    {
        for (int batch : new int[] {4, 1, 3}) {
            Map<String, Object> request = DirectDataGeneratorTest.request(DirectDataGeneratorTest.config(24, -43), "delta", "s_store_returns", batch, 1, 0);
            StringWriter out = new StringWriter(), err = new StringWriter(); new DirectDataGenerator(request).write(new PrintWriter(out), new PrintWriter(err));
            Result separate = fork(JsonCodec.write(request).getBytes(StandardCharsets.UTF_8), "delta", "--input", "-");
            assertEquals(separate.exit, 0, separate.err); assertEquals(separate.out, out.toString()); assertEquals(separate.err, err.toString());
            assertTrue(dataCount(separate) > 0); receipts(separate, "delta", 1);
            for (String line : separate.out.split("\n")) {
                if (line.isEmpty()) { continue; }
                String[] fields = com.aliyun.odps.ivmark.util.DatCodecTest.cells(line); assertTrue(Arrays.asList("I", "U", "D").contains(fields[0]));
                assertEquals(fields.length, Schema.getInstance().table("s_store_returns").columns.size() + 1);
            }
        }
        for (String table : Arrays.asList("s_category", "s_class", "s_brand", "s_market", "s_product")) {
            for (int batch : new int[] {3, 4}) {
                Map<String, Object> request = DirectDataGeneratorTest.request(DirectDataGeneratorTest.config(24, 43), "snapshot", table, batch, 1, 0);
                Result local = run(request), separate = fork(JsonCodec.write(request).getBytes(StandardCharsets.UTF_8), "snapshot", "--input", "-");
                assertEquals(local.exit, 0, local.err); assertEquals(separate.exit, 0, separate.err); assertEquals(separate.out, local.out); assertEquals(separate.err, local.err);
            }
        }
    }
}
