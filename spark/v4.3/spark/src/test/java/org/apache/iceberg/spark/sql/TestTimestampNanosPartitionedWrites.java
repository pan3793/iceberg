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

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Date;
import java.time.LocalDateTime;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.iceberg.Parameter;
import org.apache.iceberg.ParameterizedTestExtension;
import org.apache.iceberg.Parameters;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.spark.CatalogTestBase;
import org.apache.iceberg.spark.SparkCatalogConfig;
import org.apache.iceberg.spark.actions.SparkActions;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.DateTimeUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * End-to-end coverage for a table partitioned on a {@code timestamp_ns} column: writing through
 * Spark applies the partition transform, and the resulting partition values are read back through
 * the metadata tables.
 */
@ExtendWith(ParameterizedTestExtension.class)
public class TestTimestampNanosPartitionedWrites extends CatalogTestBase {

  // Spark gates its nanosecond timestamp types behind this conf, which is off by default
  private static final String NANOS_TYPES_ENABLED = "spark.sql.timestampNanosTypes.enabled";

  private static final Types.TimestampNanoType TS_TYPE = Types.TimestampNanoType.withoutZone();

  private static final Schema SCHEMA =
      new Schema(required(1, "id", Types.LongType.get()), optional(2, "ts", TS_TYPE));

  // values straddle the epoch and carry sub-microsecond remainders, so truncating to microseconds
  // would change both the stored value and the partition it lands in
  private static final List<String> TIMESTAMPS =
      ImmutableList.of(
          "2024-03-10T01:59:59.123456789",
          "2024-03-10T23:00:00.000000001",
          "1968-12-31T23:59:59.999999999",
          "1969-07-20T20:17:40.000000500");

  @Parameter(index = 3)
  private String transform;

  @Parameters(name = "catalogName = {0}, transform = {3}")
  protected static Object[][] parameters() {
    List<Object[]> parameters = Lists.newArrayList();
    for (String transform :
        ImmutableList.of("identity", "year", "month", "day", "hour", "bucket")) {
      parameters.add(
          new Object[] {
            SparkCatalogConfig.HADOOP.catalogName(),
            SparkCatalogConfig.HADOOP.implementation(),
            SparkCatalogConfig.HADOOP.properties(),
            transform
          });
    }
    return parameters.toArray(Object[][]::new);
  }

  @AfterEach
  public void removeTables() {
    sql("DROP TABLE IF EXISTS %s", tableName);
  }

  @TestTemplate
  public void testPartitionedInsertAndRead() {
    createAndInsert();

    withSQLConf(
        ImmutableMap.of(NANOS_TYPES_ENABLED, "true"),
        () ->
            assertEquals(
                "Nanoseconds should survive a partitioned write",
                expectedRows(),
                sql("SELECT id, ts FROM %s ORDER BY id", selectTarget())));
  }

  @TestTemplate
  public void testPartitionValuesInMetadataTable() {
    createAndInsert();

    // reading a partition value back through Spark goes through StructInternalRow, which holds
    // timestamp_ns as nanoseconds rather than the microseconds used by timestamp
    withSQLConf(
        ImmutableMap.of(NANOS_TYPES_ENABLED, "true"),
        () -> {
          List<Object[]> actual =
              sql("SELECT partition.%s FROM %s.files", partitionFieldName(), tableName);
          assertThat(actual.stream().map(row -> row[0]).collect(Collectors.toList()))
              .as("Partition values should match the Iceberg transform")
              .containsExactlyInAnyOrderElementsOf(expectedPartitionValues());
        });
  }

  @TestTemplate
  public void testFilterOnNanosecondColumn() {
    createAndInsert();

    withSQLConf(
        ImmutableMap.of(NANOS_TYPES_ENABLED, "true"),
        () -> {
          // a pushed-down literal has to be converted from Spark's split representation before it
          // can be used in an Iceberg expression
          assertEquals(
              "Should return only the matching row",
              ImmutableList.of(row(0L, localDateTime(TIMESTAMPS.get(0)))),
              sql(
                  "SELECT id, ts FROM %s WHERE ts = CAST('%s' AS TIMESTAMP_NTZ(9))",
                  selectTarget(), TIMESTAMPS.get(0)));

          // the sub-microsecond remainder must take part in the comparison
          assertThat(
                  scalarSql(
                      "SELECT count(*) FROM %s WHERE ts > CAST('%s' AS TIMESTAMP_NTZ(9))",
                      selectTarget(), "2024-03-10T01:59:59.123456788"))
              .as("A nanosecond greater-than should not truncate to microseconds")
              .isEqualTo(2L);
        });
  }

  @TestTemplate
  public void testRewriteManifests() {
    createAndInsert();
    Table table = validationCatalog.loadTable(tableIdent);

    withSQLConf(
        ImmutableMap.of(NANOS_TYPES_ENABLED, "true"),
        () -> {
          // rewriting manifests reads the partition values back through SparkDataFile, which
          // converts them with SparkValueConverter. The action needs the nanosecond types enabled
          // because it builds a Spark encoder over the entries metadata table, whose
          // readable_metrics struct carries the nanosecond column's own type.
          SparkActions.get().rewriteManifests(table).stagingLocation(temp.toString()).execute();

          assertEquals(
              "Rewriting manifests should preserve the rows",
              expectedRows(),
              sql("SELECT id, ts FROM %s ORDER BY id", selectTarget()));
        });
  }

  private void createAndInsert() {
    // timestamp_ns requires format version 3
    validationCatalog.createTable(
        tableIdent, SCHEMA, spec(), ImmutableMap.of(TableProperties.FORMAT_VERSION, "3"));

    withSQLConf(
        ImmutableMap.of(NANOS_TYPES_ENABLED, "true"),
        () -> {
          for (int i = 0; i < TIMESTAMPS.size(); i += 1) {
            sql(
                "INSERT INTO %s VALUES (%d, CAST('%s' AS TIMESTAMP_NTZ(9)))",
                commitTarget(), i, TIMESTAMPS.get(i));
          }
        });
  }

  private PartitionSpec spec() {
    PartitionSpec.Builder builder = PartitionSpec.builderFor(SCHEMA);
    switch (transform) {
      case "identity":
        return builder.identity("ts").build();
      case "year":
        return builder.year("ts").build();
      case "month":
        return builder.month("ts").build();
      case "day":
        return builder.day("ts").build();
      case "hour":
        return builder.hour("ts").build();
      case "bucket":
        return builder.bucket("ts", 4).build();
      default:
        throw new IllegalArgumentException("Unknown transform: " + transform);
    }
  }

  private String partitionFieldName() {
    return spec().fields().get(0).name();
  }

  private List<Object[]> expectedRows() {
    List<Object[]> rows = Lists.newArrayList();
    for (int i = 0; i < TIMESTAMPS.size(); i += 1) {
      rows.add(row((long) i, localDateTime(TIMESTAMPS.get(i))));
    }
    return rows;
  }

  /** The partition value Iceberg's own transform produces, in Spark's external representation. */
  private List<Object> expectedPartitionValues() {
    return TIMESTAMPS.stream()
        .map(timestamp -> DateTimeUtil.nanosFromTimestamp(localDateTime(timestamp)))
        .map(this::applyTransform)
        .collect(Collectors.toList());
  }

  private Object applyTransform(long nanos) {
    switch (transform) {
      case "identity":
        return DateTimeUtil.timestampFromNanos(nanos);
      case "year":
        return Transforms.year().bind(TS_TYPE).apply(nanos);
      case "month":
        return Transforms.month().bind(TS_TYPE).apply(nanos);
      case "day":
        // a day partition is a date, which Spark returns as a java.sql.Date by default
        return Date.valueOf(
            DateTimeUtil.dateFromDays((Integer) Transforms.day().bind(TS_TYPE).apply(nanos)));
      case "hour":
        return Transforms.hour().bind(TS_TYPE).apply(nanos);
      case "bucket":
        return Transforms.bucket(4).bind(TS_TYPE).apply(nanos);
      default:
        throw new IllegalArgumentException("Unknown transform: " + transform);
    }
  }

  private static LocalDateTime localDateTime(String timestamp) {
    return LocalDateTime.parse(timestamp);
  }
}
