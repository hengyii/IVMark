// Copyright (c) 2026, Alibaba Cloud and its affiliates.
// SPDX-License-Identifier: Apache-2.0

package com.aliyun.odps.ivmark;

import com.aliyun.odps.ivmark.distribution.StringValuesDistribution;
import com.aliyun.odps.ivmark.engine.DataGenerator;
import com.aliyun.odps.ivmark.engine.GenerationOptions;
import com.aliyun.odps.ivmark.engine.Session;
import com.aliyun.odps.ivmark.engine.direct.DirectDataGenerator;
import com.aliyun.odps.ivmark.util.JsonCodec;
import org.testng.annotations.Test;
import picocli.CommandLine;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.PrintStream;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static com.aliyun.odps.ivmark.delta.DeltaConfig.map;
import static com.aliyun.odps.ivmark.delta.DeltaConfig.object;
import static org.testng.Assert.*;

public class GeneratorInterfaceTest
{
    private static final class Result
    {
        final int exit;
        final String out, err;
        Result(int exit, String out, String err) { this.exit = exit; this.out = out; this.err = err; }
    }

    private static Result run(InputStream input, String... args) throws Exception
    {
        InputStream oldIn = System.in;
        PrintStream oldOut = System.out, oldErr = System.err;
        ByteArrayOutputStream out = new ByteArrayOutputStream(), err = new ByteArrayOutputStream();
        try {
            System.setIn(input);
            System.setOut(new PrintStream(out, true, "UTF-8"));
            System.setErr(new PrintStream(err, true, "UTF-8"));
            int exit = CliTestSupport.commandLine().execute(args);
            return new Result(exit, out.toString("UTF-8"), err.toString("UTF-8"));
        }
        finally { System.setIn(oldIn); System.setOut(oldOut); System.setErr(oldErr); }
    }

    @Test public void swallowedPrintStreamErrorsCannotReportSuccess() throws Exception
    {
        InputStream oldIn = System.in;
        PrintStream oldOut = System.out, oldErr = System.err;
        try {
            for (String action : Arrays.asList("history", "metadata", "ddl")) {
                ByteArrayOutputStream errors = new ByteArrayOutputStream();
                PrintStream broken = new PrintStream(new java.io.OutputStream() {
                    @Override public void write(int value) throws java.io.IOException { throw new java.io.IOException("injected write failure"); }
                }, true, "UTF-8");
                System.setOut(broken);
                System.setErr(new PrintStream(errors, true, "UTF-8"));
                String[] args = action.equals("metadata") ? new String[] {action, "--example", "3"}
                        : action.equals("ddl") ? new String[] {action, "--table", "reason"}
                        : new String[] {action, "--table", "reason", "--example", "3"};
                assertNotEquals(CliTestSupport.commandLine().execute(args), 0, action);
                assertTrue(broken.checkError(), action);
                assertFalse(errors.toString("UTF-8").contains("\"complete\":true"), action);
            }
            ByteArrayOutputStream output = new ByteArrayOutputStream();
            PrintStream broken = new PrintStream(new java.io.OutputStream() {
                @Override public void write(int value) throws java.io.IOException { throw new java.io.IOException("injected diagnostics failure"); }
            }, true, "UTF-8");
            Map<String, Object> request = packet("history", "reason", 0);
            request.put("framing", "records");
            System.setIn(new ByteArrayInputStream(JsonCodec.write(request).getBytes(StandardCharsets.UTF_8)));
            System.setOut(new PrintStream(output, true, "UTF-8"));
            System.setErr(broken);
            assertNotEquals(CliTestSupport.commandLine().execute("history", "--input", "-"), 0);
            String partial = output.toString("UTF-8");
            assertFalse(partial.startsWith("C|") || partial.contains("\nC|"));
        }
        finally { System.setIn(oldIn); System.setOut(oldOut); System.setErr(oldErr); }
    }

    private static Result run(String... args) throws Exception { return run(new ByteArrayInputStream(new byte[0]), args); }
    private static Result run(Map<String, Object> packet, String... args) throws Exception
    {
        return run(new ByteArrayInputStream(JsonCodec.write(packet).getBytes(StandardCharsets.UTF_8)), args);
    }

    private static GenerationOptions parsed(String action, String... args)
    {
        GenerationOptions options = new GenerationOptions(action);
        CommandLine command = new CommandLine(CommandLine.Model.CommandSpec.create().name(action));
        options.bindCommandLine(command);
        command.parseArgs(args);
        return options;
    }

    private static Map<String, Object> config(long sample, long seed)
    {
        return map("type", "generate", "generate", map("data_model", "ods_v1", "scale", 1L, "seed", seed, "jar", "", "sample_limit", sample),
                "cdc", map("profile", "C-etl", "delta_size", "S3", "profiles", Collections.emptyMap(),
                        "delta_sizes", Collections.emptyMap(), "groups", Arrays.asList("catalog_orders", "store_orders", "web_orders"),
                        "group_options", Collections.emptyMap(), "schedule", Collections.emptyMap(), "round_granularity", "day", "lookback_days", 7L, "intensity", "1"));
    }

    private static Map<String, Object> packet(String action, String table, long batch)
    {
        Map<String, Object> packet = map("version", "generator-request-v2", "config", config(12, 73),
                "mechanisms", map("category_count", 10L, "class_count", 40L, "brand_count", 400L, "manufacturer_count", 1000L, "market_count", 6L, "division_count", 5L, "company_count", 3L),
                "action", action, "batch_id", batch, "shards", 1L, "shard", 0L);
        if (table != null) { packet.put("table", table); }
        if (!action.equals("metadata")) { packet.put("framing", "none"); }
        return packet;
    }

    private static Path file(Map<String, Object> value) throws Exception
    {
        Path file = Files.createTempFile("interface-test-", ".json");
        Files.write(file, JsonCodec.write(value).getBytes(StandardCharsets.UTF_8));
        return file;
    }

    private static void rejected(Result result, String label)
    {
        assertNotEquals(result.exit, 0, label);
        assertEquals(result.out, "", label);
        assertFalse(result.err.contains("\"complete\":true"), label);
    }

    @Test public void officialTpcdsDistributionsLoadWithExpectedLayouts()
    {
        assertDistributions(1, 1, "adjectives adverbs articles auxiliaries brand_syllables buy_potential call_center_classes call_center_hours countries credit_ratings dep_count genders last_names marital_statuses nouns prepositions purchase_band sentences ship_mode_carrier ship_mode_code ship_mode_type street_types syllables terminators top_domains units vehicle_count verbs web_page_use");
        assertDistributions(1, 2, "call_centers catalog_page_types location_types street_names");
        assertDistributions(1, 3, "first_names salutations sizes");
        assertDistributions(1, 4, "education");
        assertDistributions(1, 5, "colors");
        assertDistributions(1, 6, "cities return_reasons");
        assertDistributions(2, 1, "book_class children_class electronic_class home_class income_band jewelry_class men_class music_class shoe_class sport_class women_class");
        assertDistributions(3, 1, "categories");
        assertDistributions(3, 4, "item_current_price item_manager_id item_manufact_id");
        assertDistributions(5, 3, "hours");
        assertDistributions(6, 6, "fips");
        assertDistributions(8, 10, "calendar");
    }

    private static void assertDistributions(int valueFields, int weightFields, String names)
    {
        for (String name : names.split(" ")) {
            StringValuesDistribution distribution = StringValuesDistribution.buildStringValuesDistribution(name + ".dst", valueFields, weightFields);
            assertTrue(distribution.getSize() > 0, name);
        }
    }

    @Test public void historyGeneratesOfficialReasonRows() throws Exception
    {
        Result result = run("history", "--table", "reason", "--example", "75");
        assertEquals(result.exit, 0, result.err);
        List<String> rows = Arrays.asList(result.out.split("\n"));
        assertEquals(rows.size(), 35);
        assertEquals(rows.get(29).split("\\|", -1)[2], "reason 30");
        assertEquals(rows.get(30).split("\\|", -1)[2], "reason 31");
        assertTrue(result.err.contains("\"complete\":true"), result.err);
    }

    @Test public void versionsAndDefaultSessionStayFixed()
    {
        assertEquals(DataGenerator.VERSION, "generator-v6");
        assertEquals(DirectDataGenerator.VERSION, "generator-v6");
        assertEquals(DirectDataGenerator.REQUEST_VERSION, "generator-request-v2");
        Session session = Session.getDefaultSession();
        assertTrue(session.isSexist());
        assertEquals(session.getScaling().getScale(), 1.0);
        assertEquals(session.getParallelism(), 1);
        assertEquals(session.getChunkNumber(), 1);
    }

    @Test public void configCannotRepeatShortParametersEvenDefaults() throws Exception
    {
        for (String action : Arrays.asList("history", "metadata")) {
            for (String[] option : new String[][] {{"--scale", "1"}, {"--seed", "42"}, {"--example", "12"}}) {
                List<String> args = new ArrayList<>(Arrays.asList(action, "--config", "/not/read/config.json"));
                if (action.equals("history")) { args.addAll(Arrays.asList("--table", "s_purchase")); }
                args.addAll(Arrays.asList(option));
                Result result = run(args.toArray(new String[0]));
                rejected(result, args.toString());
                assertTrue(result.err.contains("mutually exclusive"), result.err);
            }
        }
    }

    @Test public void inputCannotRepeatAnyHumanParameterOrReadBeforeRejection() throws Exception
    {
        for (String[] option : new String[][] {{"--config", "/not/read/config.json"}, {"--scale", "1"}, {"--seed", "42"},
                {"--example", "12"}, {"--table", "s_purchase"}, {"--parallel", "1"}, {"--child", "1"}}) {
            List<String> args = new ArrayList<>(Arrays.asList("history", "--input", "-"));
            args.addAll(Arrays.asList(option));
            Result result = run(new InputStream() { @Override public int read() { throw new AssertionError("Input must not be read"); } }, args.toArray(new String[0]));
            rejected(result, args.toString());
            assertTrue(result.err.contains("mutually exclusive"), result.err);
        }
        for (String action : Arrays.asList("delta", "snapshot", "metadata")) {
            Result result = run(action, "--input", "/not/read/input.json", "--batch", "0");
            rejected(result, action);
            assertTrue(result.err.contains("mutually exclusive"), result.err);
        }
    }

    @Test public void tablesBatchesAndConfigurationAreRequired() throws Exception
    {
        for (String[] args : new String[][] {{"history"}, {"history", "--config", "/not/read/config.json"},
                {"delta", "--config", "/not/read/config.json", "--batch", "1"},
                {"snapshot", "--config", "/not/read/config.json", "--batch", "0"},
                {"delta", "--config", "/not/read/config.json", "--table", "s_purchase"},
                {"snapshot", "--config", "/not/read/config.json", "--table", "s_purchase"},
                {"delta", "--batch", "1", "--table", "s_purchase"},
                {"snapshot", "--batch", "0", "--table", "s_purchase"}, {"metadata", "--batch", "1"}}) {
            Result result = run(args);
            rejected(result, Arrays.toString(args));
            assertTrue(result.err.contains("requires --"), result.err);
            assertFalse(result.err.contains("Cannot read"), result.err);
        }
    }

    @Test public void multipleShardsRequireExplicitOneBasedChild() throws Exception
    {
        for (String[] args : new String[][] {{"history", "--table", "s_purchase", "--parallel", "2"},
                {"delta", "--config", "/not/read/config.json", "--table", "s_purchase", "--batch", "1", "--parallel", "2"},
                {"snapshot", "--config", "/not/read/config.json", "--table", "s_purchase", "--batch", "0", "--parallel", "2"},
                {"history", "--table", "s_purchase", "--child", "0"},
                {"history", "--table", "s_purchase", "--parallel", "2", "--child", "3"}}) {
            rejected(run(args), Arrays.toString(args));
        }
        Map<String, Object> request = parsed("history", "--table", "s_purchase", "--parallel", "128", "--child", "128").request();
        assertEquals(request.get("shards"), 128L);
        assertEquals(request.get("shard"), 127L);
        assertEquals(parsed("history", "--table", "s_purchase").request().get("shard"), 0L);
    }

    @Test public void strictIntegerAndExampleBoundsAreEnforced() throws Exception
    {
        for (String[] option : new String[][] {{"--scale", "2"}, {"--scale", "1.0"}, {"--scale", "1e3"},
                {"--seed", "42.0"}, {"--seed", "9223372036854775808"}, {"--example", "0"}, {"--example", "101"},
                {"--parallel", "0"}, {"--parallel", "129"}, {"--example", "12", "--parallel", "2", "--child", "1"}}) {
            List<String> args = new ArrayList<>(Arrays.asList("history", "--table", "s_purchase"));
            args.addAll(Arrays.asList(option));
            rejected(run(args.toArray(new String[0])), args.toString());
        }
        for (String seed : Arrays.asList("-9223372036854775808", "9223372036854775807")) {
            Map<String, Object> config = object(parsed("metadata", "--seed", seed).request().get("config"));
            assertEquals(object(config.get("generate")).get("seed"), Long.valueOf(seed));
        }
        rejected(run("delta", "--config", "/not/read/config.json", "--table", "s_purchase", "--batch", "0"), "delta zero");
        rejected(run("snapshot", "--config", "/not/read/config.json", "--table", "s_purchase", "--batch", "129"), "snapshot overflow");
        rejected(run("metadata", "--batch", "-1"), "metadata negative");
    }

    @Test public void operationSpecificOptionsAndAllLegacyFlagsAreRejected() throws Exception
    {
        for (String action : Arrays.asList("metadata", "ddl")) {
            for (String[] option : new String[][] {{"--parallel", "1"}, {"--child", "1"}, {"--stream"}}) {
                List<String> args = new ArrayList<>(Collections.singletonList(action)); args.addAll(Arrays.asList(option));
                rejected(run(args.toArray(new String[0])), args.toString());
            }
        }
        rejected(run("metadata", "--table", "s_purchase"), "metadata table");
        for (String option : Arrays.asList("config", "batch", "scale", "seed", "example", "input")) {
            rejected(run("ddl", "--" + option, "1"), "ddl " + option);
        }
        rejected(run("history", "--batch", "0", "--table", "s_purchase"), "history batch");
        for (String action : Arrays.asList("delta", "snapshot")) {
            for (String option : Arrays.asList("scale", "seed", "example")) { rejected(run(action, "--" + option, "1"), action + option); }
        }
        for (String flag : Arrays.asList("model", "group", "limit", "round", "iud", "size-schedule", "directory", "suffix", "separator", "null", "parallelism", "format", "framing",
                "ods", "ods-metadata", "ods-closed-sample", "ods-direct", "ods-direct-stream", "ods-state", "ods-replay", "ods-select-orders", "stdout", "ddl", "delta", "no-sexism", "overwrite", "do-not-terminate")) {
            rejected(run("history", "--table", "s_purchase", "--" + flag), flag);
        }
        for (String[] args : new String[][] {{}, {"baseline"}, {"generate"}, {"unknown"}, {"--ods-direct"}, {"history", "--table", "unknown"}, {"history", "--table", "all"}, {"ddl", "--table", "item"}}) {
            rejected(run(args), Arrays.toString(args));
        }
        rejected(run("history", "--table", "s_purchase", "--stream"), "stream needs input");
    }

    @Test public void machineInputActionVersionAndObsoleteFieldsAreRejected() throws Exception
    {
        Map<String, Object> wrongAction = packet("snapshot", "s_purchase", 0);
        Result mismatch = run(wrongAction, "history", "--input", "-");
        rejected(mismatch, "action mismatch");
        assertTrue(mismatch.err.contains("must match subcommand"), mismatch.err);
        for (String version : Arrays.asList("ods-direct-v4", "ods-direct-v3", "generator-v5", "generator-request-v1", "generator-v6")) {
            Map<String, Object> request = packet("history", "s_purchase", 0); request.put("version", version);
            Result result = run(request, "history", "--input", "-");
            rejected(result, version); assertTrue(result.err.contains("Unsupported generator request version"), result.err);
        }
        for (String field : Arrays.asList("horizon", "model", "group", "limit", "state", "eligible_orders", "operation_logs")) {
            Map<String, Object> request = packet("history", "s_purchase", 0); request.put(field, 1L);
            rejected(run(request, "history", "--input", "-"), field);
        }
        Map<String, Object> invalid = packet("history", "s_purchase", 1);
        rejected(run(invalid, "history", "--input", "-"), "history nonzero batch");
        invalid = packet("delta", "s_purchase", 0);
        rejected(run(invalid, "delta", "--input", "-"), "delta zero batch");
        invalid = packet("metadata", "s_purchase", 0);
        rejected(run(invalid, "metadata", "--input", "-"), "metadata table");
        invalid = packet("history", "s_purchase", 0);
        object(object(invalid.get("config")).get("generate")).put("jar", "/host/secret.jar");
        rejected(run(invalid, "history", "--input", "-"), "machine host path");
    }

    @Test public void framingIsMandatoryForDataAbsentForMetadataAndRecordsOnlyForStream() throws Exception
    {
        for (String action : Arrays.asList("history", "delta", "snapshot")) {
            for (Object framing : Arrays.asList("unknown", "", "None", 1L, false)) {
                Map<String, Object> request = packet(action, "s_purchase", action.equals("history") ? 0 : 1);
                request.put("framing", framing); rejected(run(request, action, "--input", "-"), "invalid framing " + framing);
            }
            Map<String, Object> missing = packet(action, "s_purchase", action.equals("history") ? 0 : 1);
            missing.remove("framing"); rejected(run(missing, action, "--input", "-"), "missing framing");
            Map<String, Object> plain = packet(action, "s_purchase", action.equals("history") ? 0 : 1);
            rejected(run(new ByteArrayInputStream((JsonCodec.write(plain) + "\n").getBytes(StandardCharsets.UTF_8)), action, "--input", "-", "--stream"), "plain stream");
        }
        Map<String, Object> metadata = packet("metadata", null, 0); metadata.put("framing", "none");
        rejected(run(metadata, "metadata", "--input", "-"), "metadata framing");
    }

    @Test public void machineInputIsBoundedAndStrictUtf8() throws Exception
    {
        for (byte[] input : new byte[][] {new byte[] {(byte) 0xc3, 0x28}, new byte[1048577], "{} trailing".getBytes(StandardCharsets.UTF_8)}) {
            rejected(run(new ByteArrayInputStream(input), "history", "--input", "-"), "malformed input");
        }
        Path request = file(packet("history", "s_purchase", 0));
        try {
            Result fileResult = run("history", "--input", request.toString());
            Result stdinResult = run(packet("history", "s_purchase", 0), "history", "--input", "-");
            assertEquals(fileResult.exit, 0, fileResult.err);
            assertEquals(fileResult.out, stdinResult.out);
            assertEquals(fileResult.err, stdinResult.err);
        }
        finally { Files.deleteIfExists(request); }
    }

    @Test public void shortParametersCreateExactlyTheFrozenPacket() throws Exception
    {
        Map<String, Object> request = parsed("history", "--table", "s_purchase", "--example", "12", "--seed", "73").request();
        assertEquals(request, packet("history", "s_purchase", 0));
        assertEquals(request.keySet(), new java.util.HashSet<>(Arrays.asList("version", "config", "mechanisms", "action", "batch_id", "table", "shards", "shard", "framing")));
        assertEquals(request.get("framing"), "none");
        assertFalse(parsed("metadata").request().containsKey("framing"));
        assertEquals(object(object(request.get("config")).get("generate")).get("jar"), "");
        Map<String, Object> defaults = object(parsed("metadata").request().get("config"));
        assertEquals(defaults, config(0, 42));
    }

    @Test public void completeConfigIsRequiredAndHostJarIsRemoved() throws Exception
    {
        Map<String, Object> config = config(12, 73);
        object(config.get("generate")).put("jar", "/private/host/generator.jar");
        Path file = file(config);
        try {
            Map<String, Object> request = parsed("history", "--config", file.toString(), "--table", "s_purchase").request();
            assertEquals(object(object(request.get("config")).get("generate")).get("jar"), "");
            assertFalse(JsonCodec.write(request).contains("/private/host"));
            assertFalse(JsonCodec.write(request).contains(file.toString()));
        }
        finally { Files.deleteIfExists(file); }
        for (String section : Arrays.asList("config", "generate", "cdc")) {
            Map<String, Object> bad = config(12, 73);
            Map<String, Object> target = section.equals("config") ? bad : object(bad.get(section));
            target.remove(section.equals("config") ? "type" : section.equals("generate") ? "seed" : "schedule");
            file = file(bad);
            try {
                Result result = run("history", "--config", file.toString(), "--table", "s_purchase");
                rejected(result, section); assertTrue(result.err.contains("complete frozen structure"), result.err);
            }
            finally { Files.deleteIfExists(file); }
        }
    }

    @Test public void machineMechanismCustomizationIsPreserved() throws Exception
    {
        Map<String, Object> request = packet("metadata", null, 0);
        object(request.get("mechanisms")).put("category_count", 3L);
        InputStream old = System.in;
        try {
            System.setIn(new ByteArrayInputStream(JsonCodec.write(request).getBytes(StandardCharsets.UTF_8)));
            assertEquals(parsed("metadata", "--input", "-").request().get("mechanisms"), request.get("mechanisms"));
        }
        finally { System.setIn(old); }
    }

    private static Set<String> data(Result result)
    {
        assertEquals(result.exit, 0, result.err);
        Set<String> rows = new TreeSet<>();
        for (String line : result.out.split("\n")) {
            if (!line.isEmpty()) { assertTrue(line.endsWith("|"), line); assertTrue(rows.add(line), "duplicate row"); }
        }
        Map<String, Object> receipt = object(JsonCodec.read(result.err));
        assertEquals(receipt.get("receipt_version"), "generator-completion-v1");
        assertEquals(receipt.get("framing"), "none"); assertEquals(receipt.get("physical_count"), (long) rows.size());
        return rows;
    }

    @Test public void historyMatchesSnapshotZeroAndConfigDoesNotChangePayload() throws Exception
    {
        Path config = file(config(12, 73));
        try {
            for (String table : Arrays.asList("s_purchase", "s_purchase_lineitem", "s_store_returns", "s_item")) {
                Result history = run("history", "--table", table, "--example", "12", "--seed", "73");
                Result frozen = run("history", "--table", table, "--config", config.toString());
                Result snapshot = run("snapshot", "--table", table, "--config", config.toString(), "--batch", "0");
                assertEquals(data(history), data(snapshot), table);
                assertEquals(data(history), data(frozen), table);
                assertEquals(history.out, snapshot.out, table + "/exact history=snapshot(0)");
                assertEquals(history.out, frozen.out, table + "/exact human=config");
            }
        }
        finally { Files.deleteIfExists(config); }
    }

    @Test public void deltaAndSnapshotUseTheSameFrozenConfiguration() throws Exception
    {
        Map<String, Object> config = config(12, 73);
        Map<String, Object> cdc = object(config.get("cdc"));
        cdc.put("profile", "C-append"); cdc.put("delta_size", "test");
        cdc.put("delta_sizes", Collections.singletonMap("test", "0.25"));
        cdc.put("groups", Collections.singletonList("store_orders"));
        Path file = file(config);
        try {
            Map<String, Object> deltaRequest = parsed("delta", "--config", file.toString(), "--batch", "2", "--table", "s_purchase").request();
            Map<String, Object> snapshotRequest = parsed("snapshot", "--config", file.toString(), "--batch", "2", "--table", "s_purchase").request();
            assertEquals(deltaRequest.get("config"), snapshotRequest.get("config"));
            assertEquals(deltaRequest.get("mechanisms"), snapshotRequest.get("mechanisms"));
            Set<String> state = data(run("history", "--config", file.toString(), "--table", "s_purchase"));
            Set<String> previousChanges = Collections.emptySet();
            for (int batch = 1; batch <= 2; batch++) {
                Result delta = run("delta", "--config", file.toString(), "--batch", Integer.toString(batch), "--table", "s_purchase");
                assertEquals(delta.exit, 0, delta.err);
                assertTrue(delta.err.contains("\"complete\":true"), delta.err);
                Set<String> changes = new TreeSet<>();
                for (String line : delta.out.split("\n")) {
                    if (line.isEmpty()) { continue; }
                    assertTrue(line.startsWith("I|"), line);
                    assertTrue(changes.add(line.substring(2)));
                    assertTrue(state.add(line.substring(2)), "delta repeats earlier row");
                }
                assertEquals(changes.size(), 3);
                assertTrue(Collections.disjoint(previousChanges, changes));
                previousChanges = changes;
                assertEquals(state, data(run("snapshot", "--config", file.toString(), "--batch", Integer.toString(batch), "--table", "s_purchase")));
            }
        }
        finally { Files.deleteIfExists(file); }
    }

    @Test public void streamEnforcesLfDistinctShardsAndOneBinding() throws Exception
    {
        Map<String, Object> first = packet("history", "s_purchase", 0);
        object(object(first.get("config")).get("generate")).put("sample_limit", 0L);
        first.put("shards", 2L); first.put("framing", "records");
        Map<String, Object> second = new LinkedHashMap<>(first); second.put("shard", 1L);
        String line = JsonCodec.write(first), next = JsonCodec.write(second);
        Path file = Files.createTempFile("interface-stream-", ".jsonl");
        try {
            Files.write(file, (line + "\n" + next + "\n").getBytes(StandardCharsets.UTF_8));
            List<Map<String, Object>> requests = new ArrayList<>();
            parsed("history", "--input", file.toString(), "--stream").readStream(requests::add);
            assertEquals(requests.size(), 2);
            for (String input : Arrays.asList(line + "\n" + line + "\n", line + "\r\n", line, "\n", line + "\n\n")) {
                Files.write(file, input.getBytes(StandardCharsets.UTF_8));
                try { parsed("history", "--input", file.toString(), "--stream").readStream(ignored -> {}); fail("Accepted invalid stream"); }
                catch (IllegalArgumentException expected) { assertNotNull(expected.getMessage()); }
            }
            for (String field : Arrays.asList("table", "action", "batch_id", "config", "mechanisms", "framing")) {
                Map<String, Object> changed = object(JsonCodec.read(next));
                if (field.equals("table")) { changed.put(field, "s_item"); }
                else if (field.equals("action")) { changed.put(field, "snapshot"); }
                else if (field.equals("batch_id")) { changed.put(field, 1L); }
                else if (field.equals("config")) { object(object(changed.get(field)).get("generate")).put("seed", 42L); }
                else if (field.equals("framing")) { changed.put(field, "none"); }
                else { object(changed.get(field)).put("category_count", 3L); }
                Files.write(file, (line + "\n" + JsonCodec.write(changed) + "\n").getBytes(StandardCharsets.UTF_8));
                try { parsed("history", "--input", file.toString(), "--stream").readStream(ignored -> {}); fail("Mixed " + field); }
                catch (IllegalArgumentException expected) { assertNotNull(expected.getMessage()); }
            }
            for (byte[] input : new byte[][] {new byte[] {(byte) 0xc3, 0x28, '\n'}, new byte[1048577]}) {
                Files.write(file, input);
                try { parsed("history", "--input", file.toString(), "--stream").readStream(ignored -> {}); fail("Malformed stream"); }
                catch (IllegalArgumentException expected) { assertNotNull(expected.getMessage()); }
            }
        }
        finally { Files.deleteIfExists(file); }
    }

    @Test public void machineExamplesCannotBypassSingleShardRule() throws Exception
    {
        for (String action : Arrays.asList("history", "delta", "snapshot")) {
            Map<String, Object> request = packet(action, "s_purchase", action.equals("history") ? 0 : 1);
            request.put("shards", 2L);
            Result rejected = run(request, action, "--input", "-");
            assertNotEquals(rejected.exit, 0);
            assertEquals(rejected.out, "");
            assertTrue(rejected.err.contains("one shard"));
        }
    }

    @Test public void ddlPrintsOnlyCurrentDropAndCreate() throws Exception
    {
        Result single = run("ddl", "--table", "s_purchase");
        assertEquals(single.exit, 0, single.err);
        assertTrue(single.out.contains("DROP TABLE"), single.out);
        assertTrue(single.out.contains("CREATE TABLE"), single.out);
        assertFalse(single.out.contains("TBLPROPERTIES"), single.out);
        Result all = run("ddl");
        assertEquals(all.exit, 0, all.err);
        assertEquals(all.out.split("DROP TABLE", -1).length - 1, 36);
        assertEquals(all.out.split("CREATE TABLE", -1).length - 1, 36);
    }

    @Test public void rootAndOperationHelpOnlyShowApplicableOptions() throws Exception
    {
        Result root = run("--help");
        assertEquals(root.exit, 0, root.err);
        for (String action : Arrays.asList("history", "delta", "snapshot", "metadata", "ddl")) { assertTrue(root.out.contains(action)); }
        assertFalse(root.out.contains("--scale"));
        assertFalse(root.out.contains("--ods"));
        for (String action : Arrays.asList("history", "delta", "snapshot", "metadata", "ddl")) {
            Result help = run(action, "--help");
            assertEquals(help.exit, 0, help.err);
            assertFalse(help.out.contains("--model")); assertFalse(help.out.contains("--group")); assertFalse(help.out.contains("--limit"));
            if (action.equals("metadata") || action.equals("ddl")) { assertFalse(help.out.contains("--parallel")); assertFalse(help.out.contains("--child")); }
            if (action.equals("metadata")) { assertFalse(help.out.contains("--table")); assertFalse(help.out.contains("--stream")); }
            if (action.equals("delta") || action.equals("snapshot") || action.equals("ddl")) { assertFalse(help.out.contains("--scale")); }
            if (action.equals("history") || action.equals("ddl")) { assertFalse(help.out.contains("--batch")); }
            Result version = run(action, "--version");
            assertEquals(version.exit, 0, version.err); assertEquals(version.out.trim(), "generator-v6");
        }
        assertEquals(run("--version").out.trim(), "generator-v6");
    }

    @Test public void helpAndVersionDoNotReadInputConfigOrResources() throws Exception
    {
        String[] entries = System.getProperty("java.class.path").split(java.io.File.pathSeparator);
        URL[] urls = new URL[entries.length];
        for (int i = 0; i < entries.length; i++) { urls[i] = Paths.get(entries[i]).toUri().toURL(); }
        final int[] resources = {0};
        try (URLClassLoader loader = new URLClassLoader(urls, null) {
            @Override public URL getResource(String name) { resources[0]++; return null; }
            @Override public InputStream getResourceAsStream(String name) { resources[0]++; return null; }
            @Override public Enumeration<URL> getResources(String name) { resources[0]++; return Collections.enumeration(Collections.<URL>emptyList()); }
        }) {
            Class<?> generator = loader.loadClass("com.aliyun.odps.ivmark.engine.DataGenerator");
            for (String[] args : new String[][] {{"--help"}, {"--version"}, {"history", "--help", "--config", "/not/read/config.json"},
                    {"history", "--version", "--input", "-"}, {"delta", "--help"}, {"snapshot", "--help"}, {"metadata", "--help"}, {"ddl", "--help"}}) {
                InputStream oldIn = System.in;
                PrintStream oldOut = System.out, oldErr = System.err;
                ByteArrayOutputStream out = new ByteArrayOutputStream(), err = new ByteArrayOutputStream();
                try {
                    System.setIn(new InputStream() { @Override public int read() { throw new AssertionError("Help read input"); } });
                    System.setOut(new PrintStream(out, true, "UTF-8")); System.setErr(new PrintStream(err, true, "UTF-8"));
                    Object command = generator.getMethod("commandLine").invoke(null);
                    int exit = (Integer) command.getClass().getMethod("execute", String[].class).invoke(command, (Object) args);
                    assertEquals(exit, 0, err.toString("UTF-8"));
                    assertFalse(out.toString("UTF-8").contains("R|0|\\N|"));
                    assertFalse(out.toString("UTF-8").contains("C|0|"));
                }
                finally { System.setIn(oldIn); System.setOut(oldOut); System.setErr(oldErr); }
            }
            assertEquals(resources[0], 0, "Help/version accessed resources");
        }
    }
}
