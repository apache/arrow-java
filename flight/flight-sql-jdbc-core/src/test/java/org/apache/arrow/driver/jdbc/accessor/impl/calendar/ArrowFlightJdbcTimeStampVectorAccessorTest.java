/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.arrow.driver.jdbc.accessor.impl.calendar;

import static org.apache.arrow.driver.jdbc.accessor.impl.calendar.ArrowFlightJdbcTimeStampVectorAccessor.*;
import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.sql.Date;
import java.sql.SQLException;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Calendar;
import java.util.Objects;
import java.util.TimeZone;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.apache.arrow.driver.jdbc.accessor.impl.text.ArrowFlightJdbcVarCharVectorAccessor;
import org.apache.arrow.driver.jdbc.utils.AccessorTestUtils;
import org.apache.arrow.driver.jdbc.utils.RootAllocatorTestExtension;
import org.apache.arrow.vector.TimeStampMicroVector;
import org.apache.arrow.vector.TimeStampMilliTZVector;
import org.apache.arrow.vector.TimeStampMilliVector;
import org.apache.arrow.vector.TimeStampNanoVector;
import org.apache.arrow.vector.TimeStampSecVector;
import org.apache.arrow.vector.TimeStampVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.util.Text;
import org.hamcrest.CoreMatchers;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

public class ArrowFlightJdbcTimeStampVectorAccessorTest {

  public static final String AMERICA_VANCOUVER = "America/Vancouver";
  public static final String ASIA_BANGKOK = "Asia/Bangkok";
  public static final String AMERICA_SAO_PAULO = "America/Sao_Paulo";

  @RegisterExtension
  public static RootAllocatorTestExtension rootAllocatorTestExtension =
      new RootAllocatorTestExtension();

  private TimeStampVector vector;

  private final AccessorTestUtils.AccessorSupplier<ArrowFlightJdbcTimeStampVectorAccessor>
      accessorSupplier =
          (vector, getCurrentRow) ->
              new ArrowFlightJdbcTimeStampVectorAccessor(
                  (TimeStampVector) vector, getCurrentRow, (boolean wasNull) -> {});

  private final AccessorTestUtils.AccessorIterator<ArrowFlightJdbcTimeStampVectorAccessor>
      accessorIterator = new AccessorTestUtils.AccessorIterator<>(accessorSupplier);

  public static Stream<Arguments> data() {
    return Stream.of(
        Arguments.of(
            (Supplier<TimeStampVector>)
                () -> rootAllocatorTestExtension.createTimeStampNanoVector(),
            "TimeStampNanoVector",
            null),
        Arguments.of(
            (Supplier<TimeStampVector>)
                () -> rootAllocatorTestExtension.createTimeStampNanoTZVector("UTC"),
            "TimeStampNanoTZVector",
            "UTC"),
        Arguments.of(
            (Supplier<TimeStampVector>)
                () -> rootAllocatorTestExtension.createTimeStampNanoTZVector(AMERICA_VANCOUVER),
            "TimeStampNanoTZVector",
            AMERICA_VANCOUVER),
        Arguments.of(
            (Supplier<TimeStampVector>)
                () -> rootAllocatorTestExtension.createTimeStampNanoTZVector(ASIA_BANGKOK),
            "TimeStampNanoTZVector",
            ASIA_BANGKOK),
        Arguments.of(
            (Supplier<TimeStampVector>)
                () -> rootAllocatorTestExtension.createTimeStampMicroVector(),
            "TimeStampMicroVector",
            null),
        Arguments.of(
            (Supplier<TimeStampVector>)
                () -> rootAllocatorTestExtension.createTimeStampMicroTZVector("UTC"),
            "TimeStampMicroTZVector",
            "UTC"),
        Arguments.of(
            (Supplier<TimeStampVector>)
                () -> rootAllocatorTestExtension.createTimeStampMicroTZVector(AMERICA_VANCOUVER),
            "TimeStampMicroTZVector",
            AMERICA_VANCOUVER),
        Arguments.of(
            (Supplier<TimeStampVector>)
                () -> rootAllocatorTestExtension.createTimeStampMicroTZVector(ASIA_BANGKOK),
            "TimeStampMicroTZVector",
            ASIA_BANGKOK),
        Arguments.of(
            (Supplier<TimeStampVector>)
                () -> rootAllocatorTestExtension.createTimeStampMilliVector(),
            "TimeStampMilliVector",
            null),
        Arguments.of(
            (Supplier<TimeStampVector>)
                () -> rootAllocatorTestExtension.createTimeStampMilliTZVector("UTC"),
            "TimeStampMilliTZVector",
            "UTC"),
        Arguments.of(
            (Supplier<TimeStampVector>)
                () -> rootAllocatorTestExtension.createTimeStampMilliTZVector(AMERICA_VANCOUVER),
            "TimeStampMilliTZVector",
            AMERICA_VANCOUVER),
        Arguments.of(
            (Supplier<TimeStampVector>)
                () -> rootAllocatorTestExtension.createTimeStampMilliTZVector(ASIA_BANGKOK),
            "TimeStampMilliTZVector",
            ASIA_BANGKOK),
        Arguments.of(
            (Supplier<TimeStampVector>) () -> rootAllocatorTestExtension.createTimeStampSecVector(),
            "TimeStampSecVector",
            null),
        Arguments.of(
            (Supplier<TimeStampVector>)
                () -> rootAllocatorTestExtension.createTimeStampSecTZVector("UTC"),
            "TimeStampSecTZVector",
            "UTC"),
        Arguments.of(
            (Supplier<TimeStampVector>)
                () -> rootAllocatorTestExtension.createTimeStampSecTZVector(AMERICA_VANCOUVER),
            "TimeStampSecTZVector",
            AMERICA_VANCOUVER),
        Arguments.of(
            (Supplier<TimeStampVector>)
                () -> rootAllocatorTestExtension.createTimeStampSecTZVector(ASIA_BANGKOK),
            "TimeStampSecTZVector",
            ASIA_BANGKOK));
  }

  public void setup(Supplier<TimeStampVector> vectorSupplier) {
    this.vector = vectorSupplier.get();
  }

  @AfterEach
  public void tearDown() {
    this.vector.close();
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetTimestampReturnValidTimestampWithoutCalendar(
      Supplier<TimeStampVector> vectorSupplier, String vectorType, String timeZone)
      throws Exception {
    setup(vectorSupplier);
    accessorIterator.assertAccessorGetter(
        vector,
        accessor -> accessor.getTimestamp(null),
        (accessor, currentRow) -> is(getTimestampForVector(currentRow, timeZone)));
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetTimestampReturnValidTimestampWithCalendar(
      Supplier<TimeStampVector> vectorSupplier) throws Exception {
    setup(vectorSupplier);
    TimeZone timeZone = TimeZone.getTimeZone(AMERICA_SAO_PAULO);
    Calendar calendar = Calendar.getInstance(timeZone);

    TimeZone timeZoneForVector = getTimeZoneForVector(vector);

    accessorIterator.iterate(
        vector,
        (accessor, currentRow) -> {
          final Timestamp resultWithoutCalendar = accessor.getTimestamp(null);
          final Timestamp result = accessor.getTimestamp(calendar);

          long offset =
              (long) timeZone.getOffset(resultWithoutCalendar.getTime())
                  - timeZoneForVector.getOffset(resultWithoutCalendar.getTime());

          assertThat(resultWithoutCalendar.getTime() - result.getTime(), is(offset));
          assertThat(accessor.wasNull(), is(false));
        });
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetObjectReturnValidLocalDateTime(
      Supplier<TimeStampVector> vectorSupplier, String vectorType, String timeZone)
      throws Exception {
    setup(vectorSupplier);
    final String expectedTimeZone = Objects.requireNonNullElse(timeZone, "UTC");

    accessorIterator.iterate(
        vector,
        (accessor, currentRow) -> {
          final LocalDateTime value = accessor.getObject(LocalDateTime.class);
          final LocalDateTime expectedValue =
              getZonedDateTime(currentRow, expectedTimeZone).toLocalDateTime();

          assertThat(value, equalTo(expectedValue));
          assertThat(accessor.wasNull(), is(false));
        });
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetObjectReturnValidInstant(
      Supplier<TimeStampVector> vectorSupplier, String vectorType, String timeZone)
      throws Exception {
    setup(vectorSupplier);
    final String expectedTimeZone = Objects.requireNonNullElse(timeZone, "UTC");
    final boolean vectorHasTz = timeZone != null;
    accessorIterator.iterate(
        vector,
        (accessor, currentRow) -> {
          if (vectorHasTz) {
            final Instant value = accessor.getObject(Instant.class);
            final Instant expectedValue =
                getZonedDateTime(currentRow, expectedTimeZone).toInstant();

            assertThat(value, equalTo(expectedValue));
            assertThat(accessor.wasNull(), is(false));
          } else {
            assertThrows(SQLException.class, () -> accessor.getObject(Instant.class));
          }
        });
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetObjectReturnValidOffsetDateTime(
      Supplier<TimeStampVector> vectorSupplier, String vectorType, String timeZone)
      throws Exception {
    setup(vectorSupplier);
    final String expectedTimeZone = Objects.requireNonNullElse(timeZone, "UTC");
    final boolean vectorHasTz = timeZone != null;
    accessorIterator.iterate(
        vector,
        (accessor, currentRow) -> {
          if (vectorHasTz) {
            final OffsetDateTime value = accessor.getObject(OffsetDateTime.class);
            final OffsetDateTime expectedValue =
                getZonedDateTime(currentRow, expectedTimeZone).toOffsetDateTime();

            assertThat(value, equalTo(expectedValue));
            assertThat(value.getOffset(), equalTo(expectedValue.getOffset()));
            assertThat(accessor.wasNull(), is(false));
          } else {
            assertThrows(SQLException.class, () -> accessor.getObject(OffsetDateTime.class));
          }
        });
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetObjectReturnValidZonedDateTime(
      Supplier<TimeStampVector> vectorSupplier, String vectorType, String timeZone)
      throws Exception {
    setup(vectorSupplier);
    final String expectedTimeZone = Objects.requireNonNullElse(timeZone, "UTC");
    final boolean vectorHasTz = timeZone != null;
    accessorIterator.iterate(
        vector,
        (accessor, currentRow) -> {
          if (vectorHasTz) {
            final ZonedDateTime value = accessor.getObject(ZonedDateTime.class);
            final ZonedDateTime expectedValue = getZonedDateTime(currentRow, expectedTimeZone);

            assertThat(value, equalTo(expectedValue));
            assertThat(value.getZone(), equalTo(ZoneId.of(expectedTimeZone)));
            assertThat(accessor.wasNull(), is(false));
          } else {
            assertThrows(SQLException.class, () -> accessor.getObject(ZonedDateTime.class));
          }
        });
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetTimestampReturnNull(Supplier<TimeStampVector> vectorSupplier) {
    setup(vectorSupplier);
    vector.setNull(0);
    ArrowFlightJdbcTimeStampVectorAccessor accessor = accessorSupplier.supply(vector, () -> 0);
    assertThat(accessor.getTimestamp(null), CoreMatchers.equalTo(null));
    assertThat(accessor.wasNull(), is(true));
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetDateReturnValidDateWithoutCalendar(
      Supplier<TimeStampVector> vectorSupplier, String vectorType, String timeZone)
      throws Exception {
    setup(vectorSupplier);
    accessorIterator.assertAccessorGetter(
        vector,
        accessor -> accessor.getDate(null),
        (accessor, currentRow) ->
            is(new Date(getTimestampForVector(currentRow, timeZone).getTime())));
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetDateReturnValidDateWithCalendar(Supplier<TimeStampVector> vectorSupplier)
      throws Exception {
    setup(vectorSupplier);
    TimeZone timeZone = TimeZone.getTimeZone(AMERICA_SAO_PAULO);
    Calendar calendar = Calendar.getInstance(timeZone);

    TimeZone timeZoneForVector = getTimeZoneForVector(vector);

    accessorIterator.iterate(
        vector,
        (accessor, currentRow) -> {
          final Date resultWithoutCalendar = accessor.getDate(null);
          final Date result = accessor.getDate(calendar);

          long offset =
              (long) timeZone.getOffset(resultWithoutCalendar.getTime())
                  - timeZoneForVector.getOffset(resultWithoutCalendar.getTime());

          assertThat(resultWithoutCalendar.getTime() - result.getTime(), is(offset));
          assertThat(accessor.wasNull(), is(false));
        });
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetDateReturnNull(Supplier<TimeStampVector> vectorSupplier) {
    setup(vectorSupplier);
    vector.setNull(0);
    ArrowFlightJdbcTimeStampVectorAccessor accessor = accessorSupplier.supply(vector, () -> 0);
    assertThat(accessor.getDate(null), CoreMatchers.equalTo(null));
    assertThat(accessor.wasNull(), is(true));
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetTimeReturnValidTimeWithoutCalendar(
      Supplier<TimeStampVector> vectorSupplier, String vectorType, String timeZone)
      throws Exception {
    setup(vectorSupplier);
    accessorIterator.assertAccessorGetter(
        vector,
        accessor -> accessor.getTime(null),
        (accessor, currentRow) ->
            is(new Time(getTimestampForVector(currentRow, timeZone).getTime())));
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetTimeReturnValidTimeWithCalendar(Supplier<TimeStampVector> vectorSupplier)
      throws Exception {
    setup(vectorSupplier);
    TimeZone timeZone = TimeZone.getTimeZone(AMERICA_SAO_PAULO);
    Calendar calendar = Calendar.getInstance(timeZone);

    TimeZone timeZoneForVector = getTimeZoneForVector(vector);

    accessorIterator.iterate(
        vector,
        (accessor, currentRow) -> {
          final Time resultWithoutCalendar = accessor.getTime(null);
          final Time result = accessor.getTime(calendar);

          long offset =
              (long) timeZone.getOffset(resultWithoutCalendar.getTime())
                  - timeZoneForVector.getOffset(resultWithoutCalendar.getTime());

          assertThat(resultWithoutCalendar.getTime() - result.getTime(), is(offset));
          assertThat(accessor.wasNull(), is(false));
        });
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetTimeReturnNull(Supplier<TimeStampVector> vectorSupplier) {
    setup(vectorSupplier);
    vector.setNull(0);
    ArrowFlightJdbcTimeStampVectorAccessor accessor = accessorSupplier.supply(vector, () -> 0);
    assertThat(accessor.getTime(null), CoreMatchers.equalTo(null));
    assertThat(accessor.wasNull(), is(true));
  }

  private Timestamp getTimestampForVector(int currentRow, String timeZone) {
    Object object = vector.getObject(currentRow);

    Timestamp expectedTimestamp = null;
    if (object instanceof LocalDateTime) {
      expectedTimestamp = Timestamp.valueOf((LocalDateTime) object);
    } else if (object instanceof Long) {
      TimeUnit timeUnit = getTimeUnitForVector(vector);
      long millis = timeUnit.toMillis((Long) object);
      long offset = TimeZone.getTimeZone(timeZone).getOffset(millis);
      expectedTimestamp = new Timestamp(millis + offset);
    }
    return expectedTimestamp;
  }

  /** ZonedDateTime contains all necessary information to generate any java.time object. */
  private ZonedDateTime getZonedDateTime(int currentRow, String timeZone) {
    Object object = vector.getObject(currentRow);
    TimeZone tz = TimeZone.getTimeZone(timeZone);
    ZonedDateTime expectedTimestamp = null;
    if (object instanceof LocalDateTime) {
      expectedTimestamp = ((LocalDateTime) object).atZone(tz.toZoneId());
    } else if (object instanceof Long) {
      TimeUnit timeUnit = getTimeUnitForVector(vector);
      Instant instant = Instant.ofEpochMilli(timeUnit.toMillis((Long) object));
      expectedTimestamp = ZonedDateTime.ofInstant(instant, tz.toZoneId());
    }
    return expectedTimestamp;
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetObjectClass(Supplier<TimeStampVector> vectorSupplier) throws Exception {
    setup(vectorSupplier);
    accessorIterator.assertAccessorGetter(
        vector, ArrowFlightJdbcTimeStampVectorAccessor::getObjectClass, equalTo(Timestamp.class));
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetStringBeConsistentWithVarCharAccessorWithoutCalendar(
      Supplier<TimeStampVector> vectorSupplier) throws Exception {
    setup(vectorSupplier);
    assertGetStringIsConsistentWithVarCharAccessor(null);
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetStringBeConsistentWithVarCharAccessorWithCalendar(
      Supplier<TimeStampVector> vectorSupplier) throws Exception {
    setup(vectorSupplier);
    // Ignore for TimeStamp vectors with TZ, as VarChar accessor won't consider their TZ
    Assumptions.assumeTrue(
        vector instanceof TimeStampNanoVector
            || vector instanceof TimeStampMicroVector
            || vector instanceof TimeStampMilliVector
            || vector instanceof TimeStampSecVector);
    Calendar calendar = Calendar.getInstance(TimeZone.getTimeZone(AMERICA_VANCOUVER));
    assertGetStringIsConsistentWithVarCharAccessor(calendar);
  }

  private void assertGetStringIsConsistentWithVarCharAccessor(Calendar calendar) throws Exception {
    try (VarCharVector varCharVector =
        new VarCharVector("", rootAllocatorTestExtension.getRootAllocator())) {
      varCharVector.allocateNew(1);
      ArrowFlightJdbcVarCharVectorAccessor varCharVectorAccessor =
          new ArrowFlightJdbcVarCharVectorAccessor(varCharVector, () -> 0, (boolean wasNull) -> {});

      accessorIterator.iterate(
          vector,
          (accessor, currentRow) -> {
            final String string = accessor.getString();
            varCharVector.set(0, new Text(string));
            varCharVector.setValueCount(1);

            Timestamp timestampFromVarChar = varCharVectorAccessor.getTimestamp(calendar);
            Timestamp timestamp = accessor.getTimestamp(calendar);

            assertThat(timestamp, is(timestampFromVarChar));
            assertThat(accessor.wasNull(), is(false));
          });
    }
  }

  private static final Instant INSTANT = Instant.parse("2024-03-15T09:00:00Z");

  private static TimeStampMilliTZVector createTimeStampMilliTZVector(String timeZone) {
    TimeStampMilliTZVector vector =
        new TimeStampMilliTZVector("", rootAllocatorTestExtension.getRootAllocator(), timeZone);
    vector.allocateNew(1);
    vector.setSafe(0, INSTANT.toEpochMilli());
    vector.setValueCount(1);
    return vector;
  }

  /** Time zones given as an offset from UTC, as the Arrow format allows, and that offset. */
  public static Stream<Arguments> offsetTimeZones() {
    return Stream.of(
        Arguments.of("+03:00", ZoneOffset.ofHours(3)),
        Arguments.of("-05:30", ZoneOffset.ofHoursMinutes(-5, -30)),
        Arguments.of("+0300", ZoneOffset.ofHours(3)),
        Arguments.of("UTC+3", ZoneOffset.ofHours(3)));
  }

  @ParameterizedTest
  @MethodSource("offsetTimeZones")
  public void testShouldApplyOffsetTimeZoneOfVector(String timeZone, ZoneOffset offset)
      throws Exception {
    vector = createTimeStampMilliTZVector(timeZone);
    ArrowFlightJdbcTimeStampVectorAccessor accessor = accessorSupplier.supply(vector, () -> 0);
    LocalDateTime localDateTime = LocalDateTime.ofInstant(INSTANT, offset);

    assertThat(accessor.getObject(LocalDateTime.class), is(localDateTime));
    assertThat(accessor.getObject(Instant.class), is(INSTANT));
    assertThat(accessor.getObject(OffsetDateTime.class), is(INSTANT.atOffset(offset)));
    assertThat(accessor.getTimestamp(null), is(Timestamp.valueOf(localDateTime)));
  }

  @Test
  public void testShouldReadVectorWithEmptyTimeZoneAsVectorWithoutTimeZone() throws Exception {
    // The Arrow format treats an empty time zone like an unset one
    vector = createTimeStampMilliTZVector("");
    ArrowFlightJdbcTimeStampVectorAccessor accessor = accessorSupplier.supply(vector, () -> 0);
    Calendar calendar = Calendar.getInstance(TimeZone.getTimeZone(AMERICA_SAO_PAULO));

    try (TimeStampMilliVector withoutTimeZone =
        new TimeStampMilliVector("", rootAllocatorTestExtension.getRootAllocator())) {
      withoutTimeZone.allocateNew(1);
      withoutTimeZone.setSafe(0, INSTANT.toEpochMilli());
      withoutTimeZone.setValueCount(1);
      ArrowFlightJdbcTimeStampVectorAccessor expected =
          accessorSupplier.supply(withoutTimeZone, () -> 0);

      assertThat(
          accessor.getObject(LocalDateTime.class), is(expected.getObject(LocalDateTime.class)));
      assertThat(accessor.getTimestamp(null), is(expected.getTimestamp(null)));
      assertThat(accessor.getTimestamp(calendar), is(expected.getTimestamp(calendar)));
      assertThat(accessor.getDate(calendar), is(expected.getDate(calendar)));
      assertThat(accessor.getTime(calendar), is(expected.getTime(calendar)));
    }
    assertThrows(SQLException.class, () -> accessor.getObject(Instant.class));
    assertThrows(SQLException.class, () -> accessor.getObject(OffsetDateTime.class));
    assertThrows(SQLException.class, () -> accessor.getObject(ZonedDateTime.class));
  }

  @ParameterizedTest
  @ValueSource(strings = {"Not/AZone", "utc"})
  public void testShouldReadVectorWithUnknownTimeZoneAsGmt(String timeZone) throws Exception {
    vector = createTimeStampMilliTZVector(timeZone);
    ArrowFlightJdbcTimeStampVectorAccessor accessor = accessorSupplier.supply(vector, () -> 0);

    assertThat(
        accessor.getObject(LocalDateTime.class), is(LocalDateTime.parse("2024-03-15T09:00")));
    assertThat(accessor.getObject(Instant.class), is(INSTANT));
  }
}
