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
package org.apache.iceberg.spark.functions;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.stream.Stream;
import org.apache.iceberg.spark.SparkUtil;
import org.apache.iceberg.transforms.Transform;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Types;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow;
import org.apache.spark.sql.connector.catalog.functions.ScalarFunction;
import org.apache.spark.sql.connector.catalog.functions.UnboundFunction;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.types.TimestampLTZNanosType;
import org.apache.spark.sql.types.TimestampNTZNanosType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Checks that the Spark functions backing Iceberg's partition transforms agree with the Iceberg
 * transforms themselves for {@code timestamp_ns} and {@code timestamptz_ns}.
 */
class TestTimestampNanosTransforms {

  private static final int NUM_BUCKETS = 16;

  private static final DataType LTZ_NANOS =
      new TimestampLTZNanosType(SparkUtil.TIMESTAMP_NANO_PRECISION);
  private static final DataType NTZ_NANOS =
      new TimestampNTZNanosType(SparkUtil.TIMESTAMP_NANO_PRECISION);

  // sub-microsecond remainders either side of zero, so a transform that mistook nanoseconds for
  // microseconds or dropped the remainder would disagree with Iceberg
  private static final List<Long> NANOS =
      List.of(
          0L,
          1L,
          999L,
          -1L,
          -999L,
          1_709_000_399_999_999_999L,
          -32_000_000_000_000_000L,
          Long.MIN_VALUE,
          Long.MAX_VALUE);

  private static Stream<Arguments> timeTransforms() {
    return Stream.of(
            Arguments.of(new YearsFunction(), Transforms.year()),
            Arguments.of(new MonthsFunction(), Transforms.month()),
            Arguments.of(new DaysFunction(), Transforms.day()),
            Arguments.of(new HoursFunction(), Transforms.hour()))
        .flatMap(
            transform ->
                Stream.of(
                    Arguments.of(
                        transform.get()[0],
                        transform.get()[1],
                        LTZ_NANOS,
                        Types.TimestampNanoType.withZone()),
                    Arguments.of(
                        transform.get()[0],
                        transform.get()[1],
                        NTZ_NANOS,
                        Types.TimestampNanoType.withoutZone())));
  }

  private static Stream<Arguments> nanoTypes() {
    return Stream.of(
        Arguments.of(LTZ_NANOS, Types.TimestampNanoType.withZone()),
        Arguments.of(NTZ_NANOS, Types.TimestampNanoType.withoutZone()));
  }

  @ParameterizedTest(name = "{0} over {3}")
  @MethodSource("timeTransforms")
  void timeTransformsMatchIceberg(
      UnboundFunction function,
      Transform<Long, Integer> transform,
      DataType sparkType,
      Types.TimestampNanoType icebergType) {
    ScalarFunction<?> bound = bind(function, sparkType);

    for (long nanos : NANOS) {
      assertThat(bound.produceResult(row(nanos)))
          .as("%s of %s", bound.canonicalName(), nanos)
          .isEqualTo(transform.bind(icebergType).apply(nanos));
    }

    assertThat(bound.produceResult(new GenericInternalRow(new Object[] {null})))
        .as("%s of null", bound.canonicalName())
        .isNull();
  }

  @ParameterizedTest(name = "bucket over {1}")
  @MethodSource("nanoTypes")
  void bucketMatchesIceberg(DataType sparkType, Types.TimestampNanoType icebergType) {
    ScalarFunction<?> bound =
        bind(
            new BucketFunction(),
            new StructType()
                .add("num_buckets", DataTypes.IntegerType, false)
                .add("value", sparkType, true));

    for (long nanos : NANOS) {
      assertThat(bound.produceResult(bucketRow(nanos)))
          .as("%s of %s", bound.canonicalName(), nanos)
          .isEqualTo(Transforms.bucket(NUM_BUCKETS).bind(icebergType).apply(nanos));
    }

    assertThat(bound.produceResult(new GenericInternalRow(new Object[] {NUM_BUCKETS, null})))
        .as("%s of null", bound.canonicalName())
        .isNull();
  }

  @Test
  void boundFunctionsHaveDistinctCanonicalNames() {
    List<String> names =
        List.of(
            bind(new DaysFunction(), LTZ_NANOS).canonicalName(),
            bind(new DaysFunction(), NTZ_NANOS).canonicalName(),
            bind(new DaysFunction(), DataTypes.TimestampType).canonicalName(),
            bind(new DaysFunction(), DataTypes.TimestampNTZType).canonicalName());

    assertThat(names).doesNotHaveDuplicates();
  }

  private static ScalarFunction<?> bind(UnboundFunction function, DataType sparkType) {
    return bind(function, new StructType().add("value", sparkType, true));
  }

  private static ScalarFunction<?> bind(UnboundFunction function, StructType inputType) {
    return (ScalarFunction<?>) function.bind(inputType);
  }

  private static InternalRow row(long nanos) {
    return new GenericInternalRow(new Object[] {SparkUtil.toTimestampNanos(nanos)});
  }

  private static InternalRow bucketRow(long nanos) {
    return new GenericInternalRow(new Object[] {NUM_BUCKETS, SparkUtil.toTimestampNanos(nanos)});
  }
}
