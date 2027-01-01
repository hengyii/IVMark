// Copyright (c) 2026, Alibaba Cloud and its affiliates.
// SPDX-License-Identifier: Apache-2.0

package com.aliyun.odps.ivmark.util;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import org.testng.annotations.Test;
import static org.testng.Assert.*;

public class JarFingerprintTest
{
    @Test
    public void fingerprintsAreCanonicalSha256() throws Exception
    {
        assertEquals(JarFingerprint.hash(new ByteArrayInputStream(new byte[0])),
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
        assertEquals(JarFingerprint.hash(new ByteArrayInputStream("abc".getBytes(StandardCharsets.UTF_8))),
                "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
    }

    @Test
    public void commandEmitsArtifactAndNewSchemaOnly() throws Exception
    {
        java.nio.file.Path artifact = java.nio.file.Files.createTempFile("generator-fingerprint-", ".jar");
        java.io.PrintStream original = System.out;
        java.io.ByteArrayOutputStream output = new java.io.ByteArrayOutputStream();
        try {
            try (java.util.jar.JarOutputStream jar = new java.util.jar.JarOutputStream(java.nio.file.Files.newOutputStream(artifact));
                 java.io.InputStream schema = com.aliyun.odps.ivmark.metadata.Schema.class.getResourceAsStream("/ods/schema.json")) {
                assertNotNull(schema);
                jar.putNextEntry(new java.util.jar.JarEntry("ods/schema.json"));
                byte[] buffer = new byte[4096];
                int count;
                while ((count = schema.read(buffer)) != -1) { jar.write(buffer, 0, count); }
                jar.closeEntry();
            }
            byte[] bytes = java.nio.file.Files.readAllBytes(artifact);
            System.setOut(new java.io.PrintStream(output, true, "UTF-8"));
            JarFingerprint.main(new String[] {artifact.toString()});
            String[] fields = output.toString("UTF-8").trim().split("\t", -1);
            assertEquals(fields.length, 2, "No retired lineage hash in the fingerprint protocol");
            assertEquals(fields[0], JarFingerprint.hash(new ByteArrayInputStream(bytes)));
            assertEquals(fields[1], com.aliyun.odps.ivmark.metadata.Schema.getInstance().checksum());
            assertNotEquals(fields[1], "14cd2518ca06d5de1f2cca8da6d680f6366d49befb4c03bb7ae9a22f9c86bde5",
                    "The new construct must not share the frozen pre-reorganization schema identity");
        }
        finally { System.setOut(original); java.nio.file.Files.deleteIfExists(artifact); }
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void invalidArgumentsFailBeforeOpeningAnything() throws Exception
    {
        JarFingerprint.main(new String[0]);
    }
}
