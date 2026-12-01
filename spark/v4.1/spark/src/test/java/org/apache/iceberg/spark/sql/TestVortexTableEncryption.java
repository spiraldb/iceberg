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
package org.apache.iceberg.spark.sql;

import static org.apache.iceberg.Files.localInput;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.Parameters;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.actions.RewriteManifests;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.encryption.UnitestKMS;
import org.apache.iceberg.formats.FormatModelRegistry;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Streams;
import org.apache.iceberg.spark.CatalogTestBase;
import org.apache.iceberg.spark.SparkCatalogConfig;
import org.apache.iceberg.spark.actions.SparkActions;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.vortex.VortexFiles;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestTemplate;

class TestVortexTableEncryption extends CatalogTestBase {
  private static Map<String, String> appendCatalogEncryptionProperties(Map<String, String> props) {
    Map<String, String> newProps = Maps.newHashMap();
    newProps.putAll(props);
    newProps.put(CatalogProperties.ENCRYPTION_KMS_IMPL, UnitestKMS.class.getCanonicalName());
    return newProps;
  }

  @Parameters(name = "catalogName = {0}, implementation = {1}, config = {2}")
  protected static Object[][] parameters() {
    return new Object[][] {
      {
        SparkCatalogConfig.HIVE.catalogName(),
        SparkCatalogConfig.HIVE.implementation(),
        appendCatalogEncryptionProperties(SparkCatalogConfig.HIVE.properties())
      }
    };
  }

  @BeforeEach
  public void createTables() {
    sql(
        "CREATE TABLE %s (id bigint, data string, score double) USING iceberg "
            + "TBLPROPERTIES ("
            + "'write.format.default'='vortex', "
            + "'write.delete.format.default'='vortex', "
            + "'encryption.key-id'='%s', "
            + "'format-version'='3')",
        tableName, UnitestKMS.MASTER_KEY_NAME1);

    sql("INSERT INTO %s VALUES (1, 'a', 1.5), (2, 'b', 2.5), (3, 'c', double('NaN'))", tableName);
  }

  @AfterEach
  public void removeTables() {
    sql("DROP TABLE IF EXISTS %s", tableName);
    sql("DROP TABLE IF EXISTS %s_ctas", tableName);
  }

  @TestTemplate
  void insertDeleteAndFilterVectorizedAndRowReads() {
    sql("INSERT INTO %s VALUES (4, 'd', 4.5), (5, 'e', 5.5)", tableName);
    sql("DELETE FROM %s WHERE id = 2 OR id = 4", tableName);

    List<Object[]> expected =
        ImmutableList.of(row(1L, "a", 1.5D), row(3L, "c", Double.NaN), row(5L, "e", 5.5D));

    assertEquals(
        "Vectorized read should return expected rows",
        expected,
        sql("SELECT * FROM %s ORDER BY id", tableName));

    withSQLConf(
        Map.of("spark.sql.iceberg.vectorization.enabled", "false"),
        () ->
            assertEquals(
                "Row-based read should return expected rows",
                expected,
                sql("SELECT * FROM %s ORDER BY id", tableName)));

    assertEquals(
        "Filtered read should prune and decrypt matching rows",
        ImmutableList.of(row(5L, "e", 5.5D)),
        sql("SELECT * FROM %s WHERE id > 3", tableName));
  }

  @TestTemplate
  void ctasAndRewriteManifestsPreserveEncryptedVortexFiles() {
    sql("INSERT INTO %s VALUES (4, 'd', 4.5)", tableName);

    validationCatalog.initialize(catalogName, catalogConfig);
    Table table = validationCatalog.loadTable(tableIdent);

    List<DataFile> files =
        Streams.stream(table.newScan().planFiles())
            .map(FileScanTask::file)
            .collect(Collectors.toList());
    assertThat(files).hasSizeGreaterThan(1);
    assertThat(files)
        .allSatisfy(
            file -> {
              assertThat(file.format()).isEqualTo(FileFormat.VORTEX);
              assertThat(file.keyMetadata()).isNotNull();
            });

    RewriteManifests.Result result = SparkActions.get().rewriteManifests(table).execute();
    assertThat(result.rewrittenManifests()).hasSizeGreaterThan(1);
    sql("REFRESH TABLE %s", tableName);

    sql(
        "CREATE TABLE %s_ctas USING iceberg "
            + "TBLPROPERTIES ("
            + "'write.format.default'='vortex', "
            + "'encryption.key-id'='%s', "
            + "'encryption.data-key-length'='32', "
            + "'format-version'='3') "
            + "AS SELECT * FROM %s",
        tableName, UnitestKMS.MASTER_KEY_NAME2, tableName);

    assertEquals(
        "CTAS encrypted Vortex table should match source rows",
        sql("SELECT * FROM %s ORDER BY id", tableName),
        sql("SELECT * FROM %s_ctas ORDER BY id", tableName));
  }

  @TestTemplate
  void directDataFileReadWithoutKeysFails() {
    List<Object[]> rows =
        sql("SELECT file_path FROM %s.%s", tableName, MetadataTableType.ALL_DATA_FILES);
    List<String> dataFiles = rows.stream().map(row -> (String) row[0]).toList();
    assertThat(dataFiles).isNotEmpty();

    Schema projection = new Schema(optional(1, "id", Types.LongType.get()));
    for (String filePath : dataFiles) {
      assertThatThrownBy(
              () ->
                  FormatModelRegistry.readBuilder(
                          FileFormat.VORTEX, Record.class, localInput(filePath))
                      .project(projection)
                      .build()
                      .iterator()
                      .next())
          .isInstanceOf(RuntimeException.class)
          .hasMessageContaining("encrypted");
      assertThatThrownBy(() -> VortexFiles.metadata(localInput(filePath)))
          .isInstanceOf(RuntimeException.class)
          .hasMessageContaining("encrypted");
    }
  }
}
