// Copyright (c) 2026, Alibaba Cloud and its affiliates.
// SPDX-License-Identifier: Apache-2.0

package com.aliyun.odps.ivmark;

import com.aliyun.odps.ivmark.engine.DataGenerator;
import picocli.CommandLine;

public final class CliTestSupport
{
    private CliTestSupport() {}

    public static CommandLine commandLine()
    {
        return DataGenerator.commandLine();
    }
}
