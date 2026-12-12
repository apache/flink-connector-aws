/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.connector.dynamodb;

import org.apache.flink.packaging.PackagingTestUtils;
import org.apache.flink.table.factories.Factory;
import org.apache.flink.test.resources.ResourceTestUtils;

import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

class PackagingITCase {

    @Test
    void testPackaging() throws Exception {
        final Path jar =
                ResourceTestUtils.getResource(".*/flink-sql-connector-dynamodb[^/]*\\.jar");

        PackagingTestUtils.assertJarContainsOnlyFilesMatching(
                jar,
                Arrays.asList(
                        "org/apache/flink/",
                        "org/apache/commons/",
                        "META-INF/",
                        "mozilla/",
                        "mime.types",
                        "VersionInfo.java"));
        PackagingTestUtils.assertJarContainsServiceEntry(jar, Factory.class);
    }

    /**
     * The AWS SDK loads every non-blank line of an {@code execution.interceptors} file as a class
     * name, so comments or license headers there break every client the SDK builds.
     */
    @Test
    void testExecutionInterceptorsNameClassesInJar() throws Exception {
        final Path jar =
                ResourceTestUtils.getResource(".*/flink-sql-connector-dynamodb[^/]*\\.jar");

        try (JarFile jarFile = new JarFile(jar.toFile())) {
            final List<JarEntry> interceptorFiles =
                    jarFile.stream()
                            .filter(entry -> entry.getName().endsWith("/execution.interceptors"))
                            .collect(Collectors.toList());
            assertThat(interceptorFiles).isNotEmpty();

            for (JarEntry interceptorFile : interceptorFiles) {
                try (BufferedReader reader =
                        new BufferedReader(
                                new InputStreamReader(
                                        jarFile.getInputStream(interceptorFile),
                                        StandardCharsets.UTF_8))) {
                    final List<String> classNames =
                            reader.lines()
                                    .map(String::trim)
                                    .filter(line -> !line.isEmpty())
                                    .collect(Collectors.toList());
                    assertThat(classNames).as(interceptorFile.getName()).isNotEmpty();
                    for (String className : classNames) {
                        assertThat(jarFile.getEntry(className.replace('.', '/') + ".class"))
                                .as("%s lists %s", interceptorFile.getName(), className)
                                .isNotNull();
                    }
                }
            }
        }
    }
}
