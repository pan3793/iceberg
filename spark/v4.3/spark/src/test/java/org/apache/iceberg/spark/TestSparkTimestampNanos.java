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
package org.apache.iceberg.spark;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import org.apache.spark.sql.connector.expressions.LiteralValue;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.types.TimestampLTZNanosType;
import org.apache.spark.sql.types.TimestampNTZNanosType;
import org.apache.spark.unsafe.types.TimestampNanosVal;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestSparkTimestampNanos {

  private static final Schema NANOS_SCHEMA =
      new Schema(
          optional(1, "ts", Types.TimestampNanoType.withoutZone()),
          optional(2, "tz", Types.TimestampNanoType.withZone()));

  @ParameterizedTest
  @ValueSource(
      longs = {
        Long.MIN_VALUE,
        Long.MIN_VALUE + 1,
        -1001,
        -1000,
        -999,
        -1,
        0,
        1,
        999,
        1000,
        1001,
        Long.MAX_VALUE
      })
  void preservesSignedNanoseconds(long nanos) {
    TimestampNanosVal value = SparkUtil.toTimestampNanos(nanos);
    assertThat(value.epochMicros).isEqualTo(Math.floorDiv(nanos, 1000));
    assertThat(value.nanosWithinMicro).isEqualTo((short) Math.floorMod(nanos, 1000));
    assertThat(SparkUtil.fromTimestampNanos(value)).isEqualTo(nanos);
    assertThat(SparkUtil.internalToSpark(Types.TimestampNanoType.withZone(), nanos))
        .isEqualTo(value);
    assertThat(SparkUtil.internalToSpark(Types.TimestampNanoType.withoutZone(), nanos))
        .isEqualTo(value);
  }

  @Test
  void rejectsValuesOutsideTimestampNanoRange() {
    TimestampNanosVal min = SparkUtil.toTimestampNanos(Long.MIN_VALUE);
    TimestampNanosVal max = SparkUtil.toTimestampNanos(Long.MAX_VALUE);

    assertThatThrownBy(
            () ->
                SparkUtil.fromTimestampNanos(
                    new TimestampNanosVal(min.epochMicros, (short) (min.nanosWithinMicro - 1))))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageStartingWith("Cannot convert timestamp to timestamp_ns, outside the range");

    assertThatThrownBy(
            () ->
                SparkUtil.fromTimestampNanos(
                    new TimestampNanosVal(max.epochMicros, (short) (max.nanosWithinMicro + 1))))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageStartingWith("Cannot convert timestamp to timestamp_ns, outside the range");
  }

  @Test
  void convertsSchemasInBothDirections() {
    StructType sparkSchema = SparkSchemaUtil.convert(NANOS_SCHEMA);
    assertThat(sparkSchema.apply("ts").dataType())
        .isEqualTo(new TimestampNTZNanosType(SparkUtil.TIMESTAMP_NANO_PRECISION));
    assertThat(sparkSchema.apply("tz").dataType())
        .isEqualTo(new TimestampLTZNanosType(SparkUtil.TIMESTAMP_NANO_PRECISION));
    // converting back assigns fresh field ids, since Spark types carry none, so compare the types
    Schema roundTrip = SparkSchemaUtil.convert(sparkSchema);
    assertThat(roundTrip.findField("ts").type()).isEqualTo(Types.TimestampNanoType.withoutZone());
    assertThat(roundTrip.findField("tz").type()).isEqualTo(Types.TimestampNanoType.withZone());
  }

  @Test
  void convertsPushedDownLiteralsToEpochNanos() {
    // Spark splits the value into microseconds and a sub-microsecond remainder, so a literal has
    // to be converted before it can be used in an Iceberg expression
    TimestampNanosVal value = SparkUtil.toTimestampNanos(-1);
    assertThat(
            SparkV2Filters.convertLiteral(
                new LiteralValue<>(
                    value, new TimestampLTZNanosType(SparkUtil.TIMESTAMP_NANO_PRECISION))))
        .isEqualTo(-1L);
    assertThat(
            SparkV2Filters.convertLiteral(
                new LiteralValue<>(
                    value, new TimestampNTZNanosType(SparkUtil.TIMESTAMP_NANO_PRECISION))))
        .isEqualTo(-1L);
  }
}
