/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.vortex;

import dev.vortex.api.DataSource;
import dev.vortex.api.FileDecryption;
import dev.vortex.api.Session;
import dev.vortex.api.VortexColumnStatistics;
import dev.vortex.io.NativeReadable;
import dev.vortex.jni.NativeFiles;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.mapping.NameMapping;
import org.apache.iceberg.mapping.NameMappingParser;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;

/** Public accessors for the file-level metadata a Vortex file carries. */
public class VortexFiles {
  private VortexFiles() {}

  /**
   * Reads the key/value metadata stored in a Vortex file.
   *
   * <p>This is the channel Iceberg uses to persist the writer's name mapping (under {@link
   * VortexSchemas#NAME_MAPPING_KEY}, so that readers can rebind renamed columns by field id) as
   * well as any user metadata set through the write builder's {@code meta} methods.
   *
   * @param inputFile the Vortex file to read
   * @return the file's metadata, keyed by name, with values exactly as written
   * @throws IOException if the file cannot be read
   */
  public static Map<String, byte[]> metadata(InputFile inputFile) throws IOException {
    try (NativeReadable readable = VortexIO.readable(VortexEncryption.rawInputFile(inputFile))) {
      return NativeFiles.readMetadata(
          VortexSessions.shared(), readable, VortexEncryption.fileDecryption(inputFile));
    }
  }

  /**
   * Reads Iceberg {@link Metrics} from a Vortex file's footer statistics.
   *
   * @param inputFile the Vortex file to read
   * @param metricsConfig metrics configuration controlling per-column modes
   * @return the file's {@link Metrics}
   */
  public static Metrics fileMetrics(InputFile inputFile, MetricsConfig metricsConfig) {
    return fileMetrics(inputFile, metricsConfig, null);
  }

  /**
   * Reads Iceberg {@link Metrics} from a Vortex file's footer statistics and name mapping.
   *
   * @param inputFile the Vortex file to read
   * @param metricsConfig metrics configuration controlling per-column modes
   * @param fallbackMapping name mapping used when the file carries no embedded mapping, or null
   * @return the file's {@link Metrics}
   */
  public static Metrics fileMetrics(
      InputFile inputFile, MetricsConfig metricsConfig, NameMapping fallbackMapping) {
    Preconditions.checkNotNull(inputFile, "Invalid input file: null");
    Preconditions.checkNotNull(metricsConfig, "Invalid metrics config: null");
    Session session = VortexSessions.shared();
    FileDecryption decryption = VortexEncryption.fileDecryption(inputFile);
    try (NativeReadable readable = VortexIO.readable(VortexEncryption.rawInputFile(inputFile))) {
      byte[] mappingJson =
          NativeFiles.readMetadata(session, readable, decryption)
              .get(VortexSchemas.NAME_MAPPING_KEY);
      NameMapping mapping =
          mappingJson != null
              ? NameMappingParser.fromJson(new String(mappingJson, StandardCharsets.UTF_8))
              : fallbackMapping;
      List<VortexColumnStatistics> statistics =
          NativeFiles.readStatistics(session, readable, decryption);
      try (DataSource dataSource = DataSource.open(session, readable, decryption)) {
        Preconditions.checkState(
            dataSource.rowCount() instanceof DataSource.RowCount.Exact,
            "Expected exact row count for Vortex file %s, got: %s",
            inputFile.location(),
            dataSource.rowCount());
        long rowCount = ((DataSource.RowCount.Exact) dataSource.rowCount()).value();
        return VortexMetrics.fromFileStatistics(
            rowCount,
            VortexSchemas.toArrowSchema(
                dataSource.arrowSchema(VortexArrowBridge.vortexAllocator())),
            mapping,
            metricsConfig,
            statistics);
      }
    } catch (IOException e) {
      throw new RuntimeIOException(e, "Failed to read footer of file: %s", inputFile.location());
    }
  }
}
