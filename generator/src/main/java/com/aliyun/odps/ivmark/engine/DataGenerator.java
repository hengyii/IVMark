// Copyright (c) 2026, Alibaba Cloud and its affiliates.
// SPDX-License-Identifier: Apache-2.0

package com.aliyun.odps.ivmark.engine;

import com.aliyun.odps.ivmark.engine.direct.DirectDataGenerator;
import com.aliyun.odps.ivmark.metadata.DdlGenerator;
import com.aliyun.odps.ivmark.metadata.Table;
import picocli.CommandLine;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

public final class DataGenerator
{
    public static final String VERSION = "generator-v6";
    public static final long[] DEFINED_SCALES = {1, 10, 100, 300, 1000, 3000, 10000, 30000, 100000};

    private DataGenerator() {}

    public static boolean definedScale(double scale)
    {
        for (long defined : DEFINED_SCALES) { if (scale == defined) { return true; } }
        return false;
    }

    public static void main(String[] args)
    {
        System.exit(commandLine().execute(args));
    }

    public static CommandLine commandLine()
    {
        CommandLine command = new CommandLine(CommandLine.Model.CommandSpec
                .wrapWithoutInspection((Runnable) () -> { throw new IllegalArgumentException("Choose history, delta, snapshot, metadata or ddl"); })
                .name("generator").version(VERSION).mixinStandardHelpOptions(true));
        for (String action : Arrays.asList("history", "delta", "snapshot", "metadata", "ddl")) {
            GenerationOptions options = new GenerationOptions(action);
            CommandLine operation = new CommandLine(CommandLine.Model.CommandSpec
                    .wrapWithoutInspection((Runnable) () -> run(action, options))
                    .name(action).version(VERSION).mixinStandardHelpOptions(true));
            operation.getCommandSpec().usageMessage().description(action.equals("ddl")
                    ? "Print DROP + CREATE source-table DDL; includes destructive DROP statements; does not execute SQL."
                    : action.equals("history") ? "Generate historical source data at batch 0."
                    : action.equals("delta") ? "Generate only the changes in the selected batch."
                    : action.equals("snapshot") ? "Generate the full source state through the selected batch."
                    : "Describe the frozen configuration and logical counts; does not generate business data.");
            options.bindCommandLine(operation);
            command.addSubcommand(action, operation);
        }
        return command;
    }

    private static java.io.PrintWriter writer(java.io.PrintStream stream)
    {
        return new java.io.PrintWriter(new java.io.BufferedWriter(new java.io.OutputStreamWriter(stream, java.nio.charset.StandardCharsets.UTF_8))) {
            @Override public boolean checkError()
            {
                boolean failed = super.checkError();
                return stream.checkError() || failed;
            }
        };
    }

    private static void run(String action, GenerationOptions options)
    {
        java.io.PrintWriter output = writer(System.out);
        if (action.equals("ddl")) {
            String selected = options.table();
            List<Table> tables = selected == null ? Table.getTables(Table.Model.ODS)
                    : Collections.singletonList(Table.getTable(selected, Table.Model.ODS));
            for (Table table : tables) {
                output.println(DdlGenerator.generateDropSQL(table) + ";");
                output.println(DdlGenerator.generateCreateSQL(table, Table.Model.ODS) + ";");
            }
            output.flush();
            if (output.checkError()) { throw new IllegalStateException("DDL output failed"); }
            return;
        }
        java.io.PrintWriter diagnostics = writer(System.err);
        if (options.streaming()) { options.readStream(packet -> new DirectDataGenerator(packet).write(output, diagnostics)); }
        else { new DirectDataGenerator(options.request()).write(output, diagnostics); }
    }
}
