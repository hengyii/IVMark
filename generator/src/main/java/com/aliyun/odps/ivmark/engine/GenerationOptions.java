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

import com.aliyun.odps.ivmark.engine.direct.DirectDataGenerator;
import com.aliyun.odps.ivmark.util.JsonCodec;
import picocli.CommandLine;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.function.Consumer;

import static com.aliyun.odps.ivmark.delta.DeltaConfig.integer;
import static com.aliyun.odps.ivmark.delta.DeltaConfig.map;
import static com.aliyun.odps.ivmark.delta.DeltaConfig.object;
import static com.aliyun.odps.ivmark.delta.DeltaConfig.require;

public final class GenerationOptions
{
    private static final int REQUEST_LIMIT = 1048576;
    private static final String[] HUMAN_OPTIONS = {"config", "scale", "seed", "example", "table", "batch", "parallel", "child"};
    private final String action;
    private CommandLine command;

    public GenerationOptions(String action)
    {
        require(Arrays.asList("history", "delta", "snapshot", "metadata", "ddl").contains(action), "Unknown operation: " + action);
        this.action = action;
    }

    public void bindCommandLine(CommandLine command)
    {
        this.command = command;
        if (action.equals("ddl")) {
            option("table", "NAME", "One source table; omitted: all source tables.", "-t");
            return;
        }
        option("input", "FILE|-", "Versioned machine request; mutually exclusive with all human parameters.");
        option("config", "FILE", "Complete frozen generation configuration; replaces scale, seed and example.");
        if (action.equals("history") || action.equals("metadata")) {
            option("scale", "N", "Defined scale: 1, 10, 100, 300, 1000, 3000, 10000, 30000, 100000 (default: 1).", "-s");
            option("seed", "N", "Signed 64-bit integer seed (default: 42).");
            option("example", "N", "Bound each root business domain to 1..100 entities; omitted: full domain.");
        }
        if (!action.equals("history")) {
            option("batch", "N", action.equals("delta") ? "Required target batch, 1..128." : action.equals("snapshot") ? "Required target batch, 0..128." : "Target batch, 0..128 (default: 0); positive batch requires config.");
        }
        if (!action.equals("metadata")) {
            option("table", "NAME", "Required: one declared source table.", "-t");
            option("parallel", "N", "Total output shards, 1..128 (default: 1); not thread count.");
            option("child", "K", "One-based shard, 1..parallel; required when parallel > 1 (serial default: 1).");
            command.getCommandSpec().addOption(CommandLine.Model.OptionSpec.builder("--stream")
                    .type(boolean.class).description("LF-delimited records-framed machine requests; requires input; one table/action/batch/config, distinct shards.").build());
        }
    }

    private void option(String name, String label, String description, String... aliases)
    {
        String[] names = new String[aliases.length + 1];
        names[0] = "--" + name;
        System.arraycopy(aliases, 0, names, 1, aliases.length);
        command.getCommandSpec().addOption(CommandLine.Model.OptionSpec.builder(names)
                .type(String.class).paramLabel(label).description(description).build());
    }

    private boolean supplied(String name) { return command.getParseResult().hasMatchedOption("--" + name); }
    private String text(String name) { return command.getParseResult().matchedOptionValue("--" + name, null); }

    private long number(String name, long fallback, long min, long max)
    {
        if (!supplied(name)) { return fallback; }
        String value = text(name);
        require(value != null && value.matches("[+-]?[0-9]+"), "--" + name + " requires a strict integer");
        long parsed;
        try { parsed = Long.parseLong(value); }
        catch (NumberFormatException e) { throw new IllegalArgumentException("--" + name + " exceeds signed 64-bit range", e); }
        require(parsed >= min && parsed <= max, "--" + name + " outside " + min + ".." + max);
        return parsed;
    }

    private void validateSelection()
    {
        if (action.equals("ddl")) { return; }
        if (supplied("input")) {
            for (String name : HUMAN_OPTIONS) {
                require(!supplied(name), "--input is mutually exclusive with --" + name + ", including explicit defaults");
            }
            require(text("input") != null && !text("input").isEmpty(), "--input requires a file or -");
            return;
        }
        require(!supplied("stream"), "--stream requires --input");
        if (supplied("config")) {
            for (String name : Arrays.asList("scale", "seed", "example")) {
                require(!supplied(name), "--config is mutually exclusive with --" + name + ", including explicit defaults");
            }
            require(text("config") != null && !text("config").isEmpty(), "--config requires a file");
        }
        if (!action.equals("metadata")) { require(supplied("table") && !text("table").isEmpty(), action + " requires --table"); }
        if (action.equals("delta") || action.equals("snapshot")) {
            require(supplied("config"), action + " requires --config");
            require(supplied("batch"), action + " requires --batch");
        }
        long batch = batch();
        require(!action.equals("metadata") || batch == 0 || supplied("config"), "metadata --batch > 0 requires --config");
        long parallel = number("parallel", 1, 1, 128);
        require(parallel == 1 || supplied("child"), "--parallel > 1 requires explicit --child");
        number("child", 1, 1, parallel);
        if (!supplied("config")) {
            long scale = number("scale", 1, 1, 100000);
            require(DataGenerator.definedScale(scale), "--scale must be a defined scale: " + Arrays.toString(DataGenerator.DEFINED_SCALES));
            number("seed", 42, Long.MIN_VALUE, Long.MAX_VALUE);
            number("example", 0, 1, 100);
        }
    }

    private long batch() { return number("batch", 0, action.equals("delta") ? 1 : 0, 128); }

    public String table()
    {
        validateSelection();
        return text("table");
    }

    public boolean streaming()
    {
        validateSelection();
        return command.getParseResult().matchedOptionValue("--stream", false);
    }

    public Map<String, Object> request()
    {
        validateSelection();
        require(!action.equals("ddl"), "ddl does not accept generation requests");
        require(!streaming(), "Use readStream for --stream requests");
        if (supplied("input")) { return normalize(readRequest(text("input"))); }
        Map<String, Object> config = supplied("config") ? readConfig(text("config")) : defaultConfig();
        long parallel = number("parallel", 1, 1, 128), child = number("child", 1, 1, parallel);
        long sample = integer(object(config.get("generate")).get("sample_limit"), "sample_limit", 0, 100);
        require(sample == 0 || parallel == 1, "example data requires --parallel=1 and --child=1");
        Map<String, Object> packet = map("version", DirectDataGenerator.REQUEST_VERSION, "config", config,
                "mechanisms", map("category_count", 10L, "class_count", 40L, "brand_count", 400L,
                        "manufacturer_count", 1000L, "market_count", 6L, "division_count", 5L, "company_count", 3L),
                "action", action, "batch_id", batch(), "shards", parallel, "shard", child - 1);
        if (!action.equals("metadata")) {
            packet.put("table", text("table"));
            packet.put("framing", "none");
        }
        return normalize(packet);
    }

    private Map<String, Object> defaultConfig()
    {
        return map("type", "generate", "generate", map("data_model", "ods_v1",
                "scale", number("scale", 1, 1, 100000), "seed", number("seed", 42, Long.MIN_VALUE, Long.MAX_VALUE),
                "jar", "", "sample_limit", number("example", 0, 1, 100)),
                "cdc", map("profile", "C-etl", "delta_size", "S3", "profiles", Collections.emptyMap(),
                        "delta_sizes", Collections.emptyMap(), "groups", Arrays.asList("catalog_orders", "store_orders", "web_orders"),
                        "group_options", Collections.emptyMap(), "schedule", Collections.emptyMap(),
                        "round_granularity", "day", "lookback_days", 7L, "intensity", "1"));
    }

    private Map<String, Object> readConfig(String file)
    {
        try (InputStream input = Files.newInputStream(Paths.get(file))) {
            Map<String, Object> config = object(JsonCodec.read(readBounded(input)));
            complete(config, "config", "type", "generate", "cdc");
            Map<String, Object> generate = object(config.get("generate")), cdc = object(config.get("cdc"));
            complete(generate, "generate", "data_model", "scale", "seed", "jar", "sample_limit");
            DirectDataGenerator.validateCdcFields(cdc);
            require(generate.get("jar") instanceof String, "generate.jar must be a string");
            String jar = (String) generate.get("jar");
            require(!jar.matches("(?s).*[\\n\\r\\x00?#].*") && !jar.matches("^[A-Za-z][A-Za-z0-9+.-]*://[^/]*@.*"), "generate.jar cannot contain credentials, controls, query or fragment");
            generate.put("jar", "");
            return config;
        }
        catch (IOException e) { throw new IllegalArgumentException("Cannot read strict UTF-8 config file", e); }
    }

    private static void complete(Map<String, Object> value, String label, String... fields)
    {
        require(value.keySet().equals(new HashSet<>(Arrays.asList(fields))), label + " must be the complete frozen structure: " + Arrays.toString(fields));
    }

    private Map<String, Object> normalize(Map<String, Object> packet)
    {
        if (action.equals("metadata")) { complete(packet, "request", "version", "config", "mechanisms", "action", "batch_id", "shards", "shard"); }
        else { complete(packet, "request", "version", "config", "mechanisms", "action", "batch_id", "shards", "shard", "table", "framing"); }
        require(DirectDataGenerator.REQUEST_VERSION.equals(packet.get("version")), "Unsupported generator request version");
        require(action.equals(packet.get("action")), "Input action must match subcommand: " + action);
        Map<String, Object> normalized = DirectDataGenerator.request(JsonCodec.write(packet));
        long sample = integer(object(object(normalized.get("config")).get("generate")).get("sample_limit"), "example", 0, 100);
        require(sample == 0 || integer(normalized.get("shards"), "shards", 1, 128) == 1,
                "example data requires one shard in human and machine requests");
        return normalized;
    }

    private Map<String, Object> readRequest(String file)
    {
        if (file.equals("-")) { return object(JsonCodec.read(readBounded(System.in))); }
        try (InputStream input = Files.newInputStream(Paths.get(file))) { return object(JsonCodec.read(readBounded(input))); }
        catch (IOException e) { throw new IllegalArgumentException("Cannot read machine request file", e); }
    }

    private static String readBounded(InputStream input)
    {
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            byte[] buffer = new byte[8192];
            int read;
            while ((read = input.read(buffer, 0, Math.min(buffer.length, REQUEST_LIMIT + 1 - bytes.size()))) != -1) {
                bytes.write(buffer, 0, read);
                require(bytes.size() <= REQUEST_LIMIT, "Machine request exceeds 1MiB");
            }
            return decode(bytes.toByteArray());
        }
        catch (IOException e) { throw new IllegalArgumentException("Cannot read strict UTF-8 machine request", e); }
    }

    private static String decode(byte[] bytes) throws IOException
    {
        return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
    }

    public void readStream(Consumer<Map<String, Object>> consumer)
    {
        require(streaming(), "--stream requires machine data --input");
        if (text("input").equals("-")) { readStream(System.in, consumer); return; }
        try (InputStream input = Files.newInputStream(Paths.get(text("input")))) { readStream(input, consumer); }
        catch (IOException e) { throw new IllegalArgumentException("Cannot read machine request stream file", e); }
    }

    private void readStream(InputStream source, Consumer<Map<String, Object>> consumer)
    {
        BufferedInputStream input = new BufferedInputStream(source);
        byte[] line = new byte[REQUEST_LIMIT];
        int length = 0;
        boolean[] seen = new boolean[128];
        Map<String, Object> binding = null;
        try {
            int value;
            while ((value = input.read()) != -1) {
                require(value != '\r', "Machine stream forbids CR; use LF");
                if (value != '\n') {
                    require(length < line.length, "Machine stream request line exceeds 1MiB");
                    line[length++] = (byte) value;
                    continue;
                }
                require(length != 0, "Machine stream forbids empty lines");
                String json = StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(line, 0, length)).toString();
                Map<String, Object> packet = normalize(object(JsonCodec.read(json)));
                require("records".equals(packet.get("framing")), "--stream requires framing=records");
                Map<String, Object> current = new LinkedHashMap<>(packet);
                int shard = (int) integer(current.remove("shard"), "shard", 0, 127);
                if (binding == null) { binding = current; }
                else { require(binding.equals(current), "Machine stream requests must match except shard"); }
                require(!seen[shard], "Machine stream duplicate shard: " + shard);
                seen[shard] = true;
                consumer.accept(packet);
                length = 0;
            }
            require(length == 0, "Machine stream final request must end with LF");
        }
        catch (IOException e) { throw new IllegalArgumentException("Cannot read strict UTF-8 machine request stream", e); }
    }
}
