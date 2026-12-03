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
package org.apache.arrow.driver.jdbc.converter.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Calendar;
import java.util.stream.Stream;
import org.apache.arrow.driver.jdbc.accessor.impl.calendar.ArrowFlightJdbcTimeStampVectorAccessor;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.TimeStampVector;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.calcite.avatica.ColumnMetaData;
import org.apache.calcite.avatica.remote.TypedValue;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Tests for {@link TimestampAvaticaParameterConverter}. */
public class TimestampAvaticaParameterConverterTest {

  private static final String NEW_YORK = "America/New_York";
  private static final LocalDateTime LOCAL_DATE_TIME =
      LocalDateTime.parse("2024-03-15T12:34:56.123456789");
  // 2024-03-15T12:34:56 UTC
  private static final long EPOCH_SECOND = 1_710_506_096L;
  // New York is at UTC-4 on that day
  private static final long NEW_YORK_EPOCH_SECOND = EPOCH_SECOND + 4 * 60 * 60;

  private BufferAllocator allocator;

  @BeforeEach
  public void setUp() {
    allocator = new RootAllocator();
  }

  @AfterEach
  public void tearDown() {
    allocator.close();
  }

  /** Time unit, and the expected vector value for 12:34:56.123456789 at the given epoch second. */
  public static Stream<Arguments> units() {
    return Stream.of(
        Arguments.of(TimeUnit.SECOND, 1L, 0L),
        Arguments.of(TimeUnit.MILLISECOND, 1_000L, 123L),
        Arguments.of(TimeUnit.MICROSECOND, 1_000_000L, 123_456L),
        Arguments.of(TimeUnit.NANOSECOND, 1_000_000_000L, 123_456_789L));
  }

  private long bind(TimeUnit unit, String timeZone, TypedValue value) {
    ArrowType.Timestamp type = new ArrowType.Timestamp(unit, timeZone);
    try (FieldVector vector = FieldType.nullable(type).createNewSingleVector("", allocator, null)) {
      assertTrue(new TimestampAvaticaParameterConverter(type).bindParameter(vector, value, 0));
      vector.setValueCount(1);
      return ((TimeStampVector) vector).get(0);
    }
  }

  /** The value Avatica creates for {@code PreparedStatement.setObject(i, value)}. */
  private static TypedValue objectValue(Object value) {
    return TypedValue.ofJdbc(value, Calendar.getInstance());
  }

  @ParameterizedTest
  @MethodSource("units")
  public void testBindSqlTimestampConvertsToVectorUnit(
      TimeUnit unit, long unitsPerSecond, long fraction) {
    // For PreparedStatement.setTimestamp(i, timestamp), Avatica passes the wall-clock time of the
    // timestamp as milliseconds since the epoch, so nothing below milliseconds reaches the
    // converter.
    long millis = EPOCH_SECOND * 1_000 + 123;
    TypedValue value = TypedValue.ofLocal(ColumnMetaData.Rep.JAVA_SQL_TIMESTAMP, millis);
    long expected = EPOCH_SECOND * unitsPerSecond + (123L * unitsPerSecond) / 1_000;

    assertEquals(expected, bind(unit, null, value));
    assertEquals(expected, bind(unit, "UTC", value));
    assertEquals(expected, bind(unit, NEW_YORK, value));
  }

  @ParameterizedTest
  @MethodSource("units")
  public void testBindSqlTimestampBeforeEpoch(TimeUnit unit, long unitsPerSecond, long fraction) {
    // 1969-12-31T23:59:59.500 is half a second before the epoch
    TypedValue value = TypedValue.ofLocal(ColumnMetaData.Rep.JAVA_SQL_TIMESTAMP, -500L);
    long expected = unit == TimeUnit.SECOND ? -1L : -unitsPerSecond / 2;

    assertEquals(expected, bind(unit, null, value));
  }

  @ParameterizedTest
  @MethodSource("units")
  public void testBindLongIsNotConverted(TimeUnit unit, long unitsPerSecond, long fraction) {
    // For PreparedStatement.setLong(i, value) and setObject(i, Long), the value is already in the
    // unit of the vector. The last value does not fit in a long if it is read as milliseconds.
    long[] longs = {
      0L, -1L, EPOCH_SECOND, 1_710_506_096_123L, 1_710_506_096_123_456L, 1_710_506_096_123_456_789L
    };
    for (long expected : longs) {
      TypedValue value =
          TypedValue.ofJdbc(ColumnMetaData.Rep.LONG, expected, Calendar.getInstance());

      assertEquals(expected, bind(unit, null, value));
      assertEquals(expected, bind(unit, "UTC", value));
      assertEquals(expected, bind(unit, NEW_YORK, value));
    }
  }

  @ParameterizedTest
  @MethodSource("units")
  public void testBindLocalDateTime(TimeUnit unit, long unitsPerSecond, long fraction) {
    TypedValue value = objectValue(LOCAL_DATE_TIME);

    assertEquals(EPOCH_SECOND * unitsPerSecond + fraction, bind(unit, null, value));
    assertEquals(EPOCH_SECOND * unitsPerSecond + fraction, bind(unit, "UTC", value));
    // Wall-clock time in the time zone of the vector
    assertEquals(NEW_YORK_EPOCH_SECOND * unitsPerSecond + fraction, bind(unit, NEW_YORK, value));
  }

  @Test
  public void testBindLocalDateTimeToVectorWithOffsetTimeZone() {
    TypedValue value = objectValue(LocalDateTime.parse("2024-03-15T12:00:00"));
    long noon = Instant.parse("2024-03-15T12:00:00Z").getEpochSecond();

    assertEquals(noon - 3 * 60 * 60, bind(TimeUnit.SECOND, "+03:00", value));
    assertEquals(noon + 5 * 60 * 60 + 30 * 60, bind(TimeUnit.SECOND, "-05:30", value));
    assertEquals(noon, bind(TimeUnit.SECOND, "+00:00", value));
  }

  @Test
  public void testBindLocalDateTimeToVectorWithUnknownTimeZone() {
    TypedValue value = objectValue(LOCAL_DATE_TIME);

    assertThrows(DateTimeException.class, () -> bind(TimeUnit.SECOND, "Not/AZone", value));
  }

  @ParameterizedTest
  @MethodSource("units")
  public void testBindInstantTypesToVectorWithTimeZone(
      TimeUnit unit, long unitsPerSecond, long fraction) {
    Instant instant = LOCAL_DATE_TIME.toInstant(ZoneOffset.UTC);
    long expected = EPOCH_SECOND * unitsPerSecond + fraction;

    for (String timeZone : new String[] {"UTC", NEW_YORK}) {
      assertEquals(expected, bind(unit, timeZone, objectValue(instant)));
      assertEquals(
          expected,
          bind(
              unit,
              timeZone,
              objectValue(OffsetDateTime.ofInstant(instant, ZoneOffset.ofHours(5)))));
      assertEquals(
          expected,
          bind(unit, timeZone, objectValue(ZonedDateTime.ofInstant(instant, ZoneId.of(NEW_YORK)))));
    }
  }

  @Test
  public void testBindInstantTypesToVectorWithoutTimeZone() {
    Instant instant = LOCAL_DATE_TIME.toInstant(ZoneOffset.UTC);
    Object[] values = {
      instant, instant.atOffset(ZoneOffset.UTC), instant.atZone(ZoneId.of(NEW_YORK))
    };
    for (Object value : values) {
      assertThrows(
          UnsupportedOperationException.class,
          () -> bind(TimeUnit.MICROSECOND, null, objectValue(value)));
    }
  }

  @ParameterizedTest
  @MethodSource("units")
  public void testBindToVectorWithEmptyTimeZone(TimeUnit unit, long unitsPerSecond, long fraction) {
    // The Arrow format treats an empty time zone like an unset one
    assertEquals(
        EPOCH_SECOND * unitsPerSecond + fraction, bind(unit, "", objectValue(LOCAL_DATE_TIME)));
    assertThrows(
        UnsupportedOperationException.class,
        () -> bind(unit, "", objectValue(LOCAL_DATE_TIME.toInstant(ZoneOffset.UTC))));
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(strings = {"", "UTC", NEW_YORK, "EST", "+03:00", "-05:30", "+0300", "UTC+3"})
  public void testBoundLocalDateTimeReadsBackUnchanged(String timeZone) throws Exception {
    LocalDateTime localDateTime = LocalDateTime.parse("2024-03-15T12:34:56");
    for (TimeUnit unit : TimeUnit.values()) {
      ArrowType.Timestamp type = new ArrowType.Timestamp(unit, timeZone);
      try (FieldVector vector =
          FieldType.nullable(type).createNewSingleVector("", allocator, null)) {
        assertTrue(
            new TimestampAvaticaParameterConverter(type)
                .bindParameter(vector, objectValue(localDateTime), 0));
        vector.setValueCount(1);
        ArrowFlightJdbcTimeStampVectorAccessor accessor =
            new ArrowFlightJdbcTimeStampVectorAccessor(
                (TimeStampVector) vector, () -> 0, (boolean wasNull) -> {});

        assertEquals(localDateTime, accessor.getObject(LocalDateTime.class), unit.toString());
      }
    }
  }

  @Test
  public void testBindValueThatDoesNotFitInVectorUnit() {
    TypedValue value = objectValue(LocalDateTime.parse("2300-01-01T00:00:00"));

    assertEquals(10_413_792_000L, bind(TimeUnit.SECOND, null, value));
    assertThrows(ArithmeticException.class, () -> bind(TimeUnit.NANOSECOND, null, value));
  }

  /** Time unit and the number of nanoseconds in it. */
  public static Stream<Arguments> subSecondUnits() {
    return Stream.of(
        Arguments.of(TimeUnit.MILLISECOND, 1_000_000L),
        Arguments.of(TimeUnit.MICROSECOND, 1_000L),
        Arguments.of(TimeUnit.NANOSECOND, 1L));
  }

  @ParameterizedTest
  @MethodSource("subSecondUnits")
  public void testBindSmallestAndLargestValueOfVectorUnit(TimeUnit unit, long nanosPerUnit) {
    long unitsPerSecond = 1_000_000_000L / nanosPerUnit;
    for (long value : new long[] {Long.MIN_VALUE, Long.MIN_VALUE + 1, -1L, Long.MAX_VALUE}) {
      Instant instant =
          Instant.ofEpochSecond(
              Math.floorDiv(value, unitsPerSecond),
              Math.floorMod(value, unitsPerSecond) * nanosPerUnit);

      assertEquals(value, bind(unit, "UTC", objectValue(instant)));
    }

    Instant smallest =
        Instant.ofEpochSecond(
            Math.floorDiv(Long.MIN_VALUE, unitsPerSecond),
            Math.floorMod(Long.MIN_VALUE, unitsPerSecond) * nanosPerUnit);
    Instant largest =
        Instant.ofEpochSecond(
            Math.floorDiv(Long.MAX_VALUE, unitsPerSecond),
            Math.floorMod(Long.MAX_VALUE, unitsPerSecond) * nanosPerUnit);
    // One unit outside of the range of a long
    assertThrows(
        ArithmeticException.class,
        () -> bind(unit, "UTC", objectValue(smallest.minusNanos(nanosPerUnit))));
    assertThrows(
        ArithmeticException.class,
        () -> bind(unit, "UTC", objectValue(largest.plusNanos(nanosPerUnit))));
  }

  @Test
  public void testBindUnsupportedValue() {
    assertThrows(
        ClassCastException.class,
        () ->
            bind(
                TimeUnit.MICROSECOND,
                null,
                TypedValue.ofLocal(ColumnMetaData.Rep.STRING, "2024-03-15 12:34:56")));
  }
}
