// Copyright (c) 2026, Alibaba Cloud and its affiliates.
// SPDX-License-Identifier: Apache-2.0

package com.aliyun.odps.ivmark.util;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.security.MessageDigest;
import java.util.jar.JarFile;

public final class JarFingerprint
{
    private JarFingerprint() {}

    static String hash(InputStream input) throws Exception
    {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        byte[] buffer = new byte[1 << 20];
        int size;
        while ((size = input.read(buffer)) != -1) { digest.update(buffer, 0, size); }
        StringBuilder result = new StringBuilder();
        for (byte value : digest.digest()) { result.append(String.format("%02x", value & 255)); }
        return result.toString();
    }

    public static void main(String[] args) throws Exception
    {
        if (args.length != 1) { throw new IllegalArgumentException("Expected the JAR resource path"); }
        String jar;
        try (InputStream input = Files.newInputStream(Paths.get(args[0]))) { jar = hash(input); }
        try (JarFile archive = new JarFile(args[0]);
             InputStream schema = archive.getInputStream(archive.getJarEntry("ods/schema.json"))) {
            System.out.println(jar + "\t" + hash(schema));
            if (System.out.checkError()) { throw new IllegalStateException("Resource fingerprint output failed"); }
        }
    }
}
