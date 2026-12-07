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
package org.apache.iceberg.spark.extensions;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Parameter;
import org.apache.iceberg.Parameters;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.encryption.EncryptedFiles;
import org.apache.iceberg.formats.FormatModelRegistry;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.spark.SparkCatalogConfig;
import org.apache.iceberg.types.Comparators;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.TestTemplate;

/**
 * End-to-end coverage for reading and writing {@code timestamp_ns} through Spark SQL. Per-format
 * reader and writer round trips live in the {@code AvroDataTestBase} subclasses and {@code
 * TestSparkFormatModel}; this covers what only a real query can: the rewrite rewrites nanosecond
 * values without losing precision, sorts on them, and renders them under a session time zone.
 */
public class TestRewriteNanosecondTimestamps extends ExtensionsTestBase {

  // Spark gates its nanosecond timestamp types behind this conf, which is off by default
  private static final String NANOS_TYPES_ENABLED = "spark.sql.timestampNanosTypes.enabled";

  @Parameter(index = 3)
  private FileFormat fileFormat;

  @Parameters(name = "catalog = {0}, format = {3}")
  protected static Object[][] parameters() {
    List<Object[]> parameters = Lists.newArrayList();
    for (FileFormat format : List.of(FileFormat.PARQUET, FileFormat.AVRO, FileFormat.ORC)) {
      parameters.add(
          new Object[] {
            SparkCatalogConfig.HADOOP.catalogName(),
            SparkCatalogConfig.HADOOP.implementation(),
            SparkCatalogConfig.HADOOP.properties(),
            format
          });
    }
    return parameters.toArray(Object[][]::new);
  }

  @AfterEach
  public void removeTable() {
    sql("DROP TABLE IF EXISTS %s", tableName);
  }

  @TestTemplate
  public void testRewriteTimestampNanos() throws IOException {
    checkRewrite(Types.TimestampNanoType.withoutZone());
  }

  @TestTemplate
  public void testRewriteTimestamptzNanos() throws IOException {
    checkRewrite(Types.TimestampNanoType.withZone());
  }

  private void checkRewrite(Types.TimestampNanoType type) throws IOException {
    Schema schema =
        new Schema(
            Types.NestedField.optional(1, "ts", type),
            Types.NestedField.required(2, "id", Types.IntegerType.get()));
    Table table =
        validationCatalog.createTable(
            tableIdent,
            schema,
            PartitionSpec.unpartitioned(),
            ImmutableMap.of(
                TableProperties.FORMAT_VERSION,
                "3",
                TableProperties.DEFAULT_FILE_FORMAT,
                fileFormat.name(),
                // vectorized readers cannot read timestamp_ns, so this also asserts that the scan
                // falls back to the row-based reader rather than failing or losing precision
                TableProperties.PARQUET_VECTORIZATION_ENABLED,
                "true",
                TableProperties.ORC_VECTORIZATION_ENABLED,
                "true"));

    List<Record> expected = seed(table, schema, type.shouldAdjustToUTC());
    table.replaceSortOrder().asc("ts").asc("id").commit();

    // the rewrite runs under a non-UTC session zone to catch a conversion that shifts the value
    withSQLConf(
        ImmutableMap.of(
            NANOS_TYPES_ENABLED, "true", "spark.sql.session.timeZone", "America/Los_Angeles"),
        () -> {
          List<Object[]> result =
              sql(
                  "CALL %s.system.rewrite_data_files(table => '%s', strategy => 'sort', "
                      + "options => map('rewrite-all', 'true', "
                      + "'shuffle-partitions-per-file', '1'))",
                  catalogName, tableIdent);
          assertThat(result.get(0)[0]).as("Should rewrite every file").isEqualTo(3);
          assertThat(result.get(0)[1]).as("Should write a single file").isEqualTo(1);
        });

    table.refresh();

    // sorting on nanoseconds orders the sub-microsecond remainders, which a comparison that
    // truncated to microseconds would leave in insertion order
    Comparator<Record> byTimestampThenId =
        Comparator.<Record, Object>comparing(
                record -> record.getField("ts"), Comparator.nullsFirst(Comparators.forType(type)))
            .thenComparingInt(record -> (Integer) record.getField("id"));
    expected.sort(byTimestampThenId);

    assertThat(rewrittenRows(table))
        .as("Rewrite must preserve nanoseconds and sort on them")
        .containsExactlyElementsOf(expected);

    assertSessionValues(expected, type.shouldAdjustToUTC());
  }

  /** Writes three files of nanosecond values with Iceberg's own writers and appends them. */
  private List<Record> seed(Table table, Schema schema, boolean adjustToUTC) throws IOException {
    List<Record> expected = Lists.newArrayList();
    AppendFiles append = table.newAppend();

    for (int file = 0; file < 3; file += 1) {
      List<Record> records = Lists.newArrayList();

      for (int nanos : new int[] {999, 1, 500}) {
        // file 1 is before the epoch, where nanoseconds from the epoch are negative, and sits on a
        // second boundary so a lost sub-microsecond remainder changes the second
        LocalDateTime local =
            file == 1
                ? LocalDateTime.of(1968, 12, 31, 23, 59, 59).withNano(999999000 + nanos)
                : LocalDateTime.of(2024, 3, 10, 1, 59, 59).withNano(nanos + file);
        GenericRecord record = GenericRecord.create(schema);
        record.setField(
            "ts",
            adjustToUTC
                ? local.atOffset(ZoneOffset.ofHours(5)).withOffsetSameInstant(ZoneOffset.UTC)
                : local);
        record.setField("id", expected.size());
        records.add(record);
        expected.add(record);
      }

      GenericRecord nullRecord = GenericRecord.create(schema);
      nullRecord.setField("id", expected.size());
      records.add(nullRecord);
      expected.add(nullRecord);

      append.appendFile(write(table, schema, records, file));
    }

    append.commit();
    return expected;
  }

  private DataFile write(Table table, Schema schema, List<Record> records, int ordinal)
      throws IOException {
    DataWriter<Record> writer =
        FormatModelRegistry.dataWriteBuilder(
                fileFormat,
                Record.class,
                EncryptedFiles.plainAsEncryptedOutput(
                    table
                        .io()
                        .newOutputFile(
                            temp.resolve("input-" + ordinal + "." + fileFormat.name()).toString())))
            .schema(schema)
            .spec(table.spec())
            .build();

    try (writer) {
      for (Record record : records) {
        writer.write(record);
      }
    }

    return writer.toDataFile();
  }

  /** Reads the rewritten files back with Iceberg's own readers, asserting the sort order held. */
  private List<Record> rewrittenRows(Table table) throws IOException {
    List<Record> rows = Lists.newArrayList();

    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      for (FileScanTask task : tasks) {
        assertThat(task.file().sortOrderId()).isEqualTo(table.sortOrder().orderId());

        try (CloseableIterable<Record> records =
            FormatModelRegistry.readBuilder(
                    fileFormat, Record.class, table.io().newInputFile(task.file().location()))
                .project(table.schema())
                .build()) {
          records.forEach(record -> rows.add(record.copy()));
        }
      }
    }

    return rows;
  }

  private void assertSessionValues(List<Record> expected, boolean adjustToUTC) {
    Map<Object, Record> byId = Maps.uniqueIndex(expected, record -> record.getField("id"));

    for (String zone : List.of("UTC", "America/Los_Angeles")) {
      withSQLConf(
          ImmutableMap.of(NANOS_TYPES_ENABLED, "true", "spark.sql.session.timeZone", zone),
          () -> {
            List<Object[]> actual = sql("SELECT id, CAST(ts AS STRING) FROM %s", tableName);
            assertThat(actual).hasSameSizeAs(expected);

            for (Object[] row : actual) {
              Object value = byId.get(row[0]).getField("ts");
              if (value == null) {
                assertThat(row[1]).as("Null timestamps should render as null").isNull();
              } else {
                // a timestamptz_ns renders in the session zone; a timestamp_ns is zone-independent
                LocalDateTime local =
                    adjustToUTC
                        ? ((OffsetDateTime) value)
                            .atZoneSameInstant(ZoneId.of(zone))
                            .toLocalDateTime()
                        : (LocalDateTime) value;
                assertThat(LocalDateTime.parse(row[1].toString().replace(' ', 'T')))
                    .as("Rendered timestamp in %s", zone)
                    .isEqualTo(local);
              }
            }
          });
    }
  }
}
