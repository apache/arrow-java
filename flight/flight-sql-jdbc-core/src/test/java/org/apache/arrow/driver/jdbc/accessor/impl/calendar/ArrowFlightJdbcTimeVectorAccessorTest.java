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

import static org.apache.arrow.driver.jdbc.accessor.impl.calendar.ArrowFlightJdbcTimeVectorAccessor.getTimeUnitForVector;
import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.not;
import static org.hamcrest.MatcherAssert.assertThat;

import java.sql.Time;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.temporal.ChronoField;
import java.time.temporal.ChronoUnit;
import java.util.Calendar;
import java.util.SimpleTimeZone;
import java.util.TimeZone;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.apache.arrow.driver.jdbc.accessor.ArrowFlightJdbcAccessorFactory;
import org.apache.arrow.driver.jdbc.accessor.impl.text.ArrowFlightJdbcVarCharVectorAccessor;
import org.apache.arrow.driver.jdbc.utils.AccessorTestUtils;
import org.apache.arrow.driver.jdbc.utils.RootAllocatorTestExtension;
import org.apache.arrow.vector.BaseFixedWidthVector;
import org.apache.arrow.vector.TimeMicroVector;
import org.apache.arrow.vector.TimeMilliVector;
import org.apache.arrow.vector.TimeNanoVector;
import org.apache.arrow.vector.TimeSecVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.util.Text;
import org.hamcrest.CoreMatchers;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

public class ArrowFlightJdbcTimeVectorAccessorTest {

  public static final String AMERICA_VANCOUVER = "America/Vancouver";

  @RegisterExtension
  public static RootAllocatorTestExtension rootAllocatorTestExtension =
      new RootAllocatorTestExtension();

  private BaseFixedWidthVector vector;

  private final AccessorTestUtils.AccessorSupplier<ArrowFlightJdbcTimeVectorAccessor>
      accessorSupplier =
          (vector, getCurrentRow) -> {
            ArrowFlightJdbcAccessorFactory.WasNullConsumer noOpWasNullConsumer =
                (boolean wasNull) -> {};
            if (vector instanceof TimeNanoVector) {
              return new ArrowFlightJdbcTimeVectorAccessor(
                  (TimeNanoVector) vector, getCurrentRow, noOpWasNullConsumer);
            } else if (vector instanceof TimeMicroVector) {
              return new ArrowFlightJdbcTimeVectorAccessor(
                  (TimeMicroVector) vector, getCurrentRow, noOpWasNullConsumer);
            } else if (vector instanceof TimeMilliVector) {
              return new ArrowFlightJdbcTimeVectorAccessor(
                  (TimeMilliVector) vector, getCurrentRow, noOpWasNullConsumer);
            } else if (vector instanceof TimeSecVector) {
              return new ArrowFlightJdbcTimeVectorAccessor(
                  (TimeSecVector) vector, getCurrentRow, noOpWasNullConsumer);
            }
            return null;
          };

  private final AccessorTestUtils.AccessorIterator<ArrowFlightJdbcTimeVectorAccessor>
      accessorIterator = new AccessorTestUtils.AccessorIterator<>(accessorSupplier);

  public static Stream<Arguments> data() {
    return Stream.of(
        Arguments.of(
            (Supplier<TimeNanoVector>) () -> rootAllocatorTestExtension.createTimeNanoVector(),
            "TimeNanoVector"),
        Arguments.of(
            (Supplier<TimeMicroVector>) () -> rootAllocatorTestExtension.createTimeMicroVector(),
            "TimeMicroVector"),
        Arguments.of(
            (Supplier<TimeMilliVector>) () -> rootAllocatorTestExtension.createTimeMilliVector(),
            "TimeMilliVector"),
        Arguments.of(
            (Supplier<TimeSecVector>) () -> rootAllocatorTestExtension.createTimeSecVector(),
            "TimeSecVector"));
  }

  public void setup(Supplier<BaseFixedWidthVector> vectorSupplier) {
    this.vector = vectorSupplier.get();
  }

  @AfterEach
  public void tearDown() {
    this.vector.close();
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetTimestampReturnValidTimestampWithoutCalendar(
      Supplier<BaseFixedWidthVector> vectorSupplier) throws Exception {
    setup(vectorSupplier);
    accessorIterator.assertAccessorGetter(
        vector,
        accessor -> accessor.getTimestamp(null),
        (accessor, currentRow) -> is(getTimestampForVector(currentRow)));
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetTimestampReturnValidTimestampWithCalendar(
      Supplier<BaseFixedWidthVector> vectorSupplier) throws Exception {
    setup(vectorSupplier);
    TimeZone timeZone = TimeZone.getTimeZone(AMERICA_VANCOUVER);
    Calendar calendar = Calendar.getInstance(timeZone);

    accessorIterator.iterate(
        vector,
        (accessor, currentRow) -> {
          final Timestamp resultWithoutCalendar = accessor.getTimestamp(null);
          final Timestamp result = accessor.getTimestamp(calendar);

          long offset = timeZone.getOffset(resultWithoutCalendar.getTime());

          assertThat(resultWithoutCalendar.getTime() - result.getTime(), is(offset));
          assertThat(accessor.wasNull(), is(false));
        });
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetTimestampReturnNull(Supplier<BaseFixedWidthVector> vectorSupplier) {
    setup(vectorSupplier);
    vector.setNull(0);
    ArrowFlightJdbcTimeVectorAccessor accessor = accessorSupplier.supply(vector, () -> 0);
    assertThat(accessor.getTimestamp(null), CoreMatchers.equalTo(null));
    assertThat(accessor.wasNull(), is(true));
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetTimeReturnValidTimeWithoutCalendar(
      Supplier<BaseFixedWidthVector> vectorSupplier) throws Exception {
    setup(vectorSupplier);
    accessorIterator.assertAccessorGetter(
        vector,
        accessor -> accessor.getTime(null),
        (accessor, currentRow) -> {
          Timestamp expectedTimestamp = getTimestampForVector(currentRow);
          return is(new Time(expectedTimestamp.getTime()));
        });
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetTimeReturnValidTimeWithCalendar(
      Supplier<BaseFixedWidthVector> vectorSupplier) throws Exception {
    setup(vectorSupplier);
    TimeZone timeZone = TimeZone.getTimeZone(AMERICA_VANCOUVER);
    Calendar calendar = Calendar.getInstance(timeZone);

    accessorIterator.iterate(
        vector,
        (accessor, currentRow) -> {
          final Time resultWithoutCalendar = accessor.getTime(null);
          final Time result = accessor.getTime(calendar);

          long offset = timeZone.getOffset(resultWithoutCalendar.getTime());

          assertThat(resultWithoutCalendar.getTime() - result.getTime(), is(offset));
          assertThat(accessor.wasNull(), is(false));
        });
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetTimeReturnNull(Supplier<BaseFixedWidthVector> vectorSupplier) {
    setup(vectorSupplier);
    vector.setNull(0);
    ArrowFlightJdbcTimeVectorAccessor accessor = accessorSupplier.supply(vector, () -> 0);
    assertThat(accessor.getTime(null), CoreMatchers.equalTo(null));
    assertThat(accessor.wasNull(), is(true));
  }

  private Timestamp getTimestampForVector(int currentRow) {
    Object object = vector.getObject(currentRow);

    Timestamp expectedTimestamp = null;
    if (object instanceof LocalDateTime) {
      expectedTimestamp = Timestamp.valueOf((LocalDateTime) object);
    } else if (object instanceof Number) {
      long value = ((Number) object).longValue();
      TimeUnit timeUnit = getTimeUnitForVector(vector);
      long millis = timeUnit.toMillis(value);
      expectedTimestamp = new Timestamp(millis);
    }
    return expectedTimestamp;
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetObjectClass(Supplier<BaseFixedWidthVector> vectorSupplier)
      throws Exception {
    setup(vectorSupplier);
    accessorIterator.assertAccessorGetter(
        vector, ArrowFlightJdbcTimeVectorAccessor::getObjectClass, equalTo(Time.class));
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetStringBeConsistentWithVarCharAccessorWithoutCalendar(
      Supplier<BaseFixedWidthVector> vectorSupplier) throws Exception {
    setup(vectorSupplier);
    assertGetStringIsConsistentWithVarCharAccessor(null);
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetStringBeConsistentWithVarCharAccessorWithCalendar(
      Supplier<BaseFixedWidthVector> vectorSupplier) throws Exception {
    setup(vectorSupplier);
    Calendar calendar = Calendar.getInstance(TimeZone.getTimeZone(AMERICA_VANCOUVER));
    assertGetStringIsConsistentWithVarCharAccessor(calendar);
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testValidateGetStringTimeZoneConsistency(
      Supplier<BaseFixedWidthVector> vectorSupplier) throws Exception {
    setup(vectorSupplier);
    accessorIterator.iterate(
        vector,
        (accessor, currentRow) -> {
          final TimeZone defaultTz = TimeZone.getDefault();
          try {
            // Wall-clock time in the default time zone, as no calendar is provided
            final String string = accessor.getString();

            // Validate with UTC
            Time time = accessor.getTime(null);
            TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
            assertThat(time.toString(), is(string));

            // Validate with different TZ
            TimeZone.setDefault(TimeZone.getTimeZone(AMERICA_VANCOUVER));
            assertThat(time.toString(), not(string));

            assertThat(accessor.wasNull(), is(false));
          } finally {
            // Set default Tz back
            TimeZone.setDefault(defaultTz);
          }
        });
  }

  @Test
  public void testGetTimeWithCalendarInNonUtcDefaultZone() throws Exception {
    // 12:34:56.789 = 45_296_789 ms of the day
    final int millisOfDay = (int) (LocalTime.parse("12:34:56.789").toNanoOfDay() / 1_000_000);
    try (TimeMilliVector milliVector =
        new TimeMilliVector("", rootAllocatorTestExtension.getRootAllocator())) {
      milliVector.setSafe(0, millisOfDay);
      milliVector.setValueCount(1);
      this.vector = milliVector;

      final TimeZone defaultTz = TimeZone.getDefault();
      try {
        TimeZone.setDefault(TimeZone.getTimeZone("Europe/Berlin")); // UTC+1 on 1970-01-01
        ArrowFlightJdbcTimeVectorAccessor accessor = accessorSupplier.supply(vector, () -> 0);
        Calendar vancouver = Calendar.getInstance(TimeZone.getTimeZone(AMERICA_VANCOUVER)); // UTC-8

        // JDBC: the calendar's zone gives the wall-clock time its instant.
        // 12:34:56.789 in Vancouver = 20:34:56.789 UTC = 74_096_789 epoch ms.
        // The old code also added the default zone's offset and gave 77_696_789 (21:34:56.789
        // UTC).
        assertThat(accessor.getTime(vancouver).getTime(), is(74_096_789L));
        assertThat(accessor.getTimestamp(vancouver).getTime(), is(74_096_789L));

        // With no calendar, the default zone is used: 12:34:56.789 in Berlin = 11:34:56.789 UTC.
        // The old code returned the raw 45_296_789, which prints as 13:34:56.789 in Berlin.
        assertThat(accessor.getTime(null).getTime(), is(41_696_789L));
        assertThat(accessor.getTime(null).toString(), is("12:34:56.789"));
      } finally {
        TimeZone.setDefault(defaultTz);
      }
    }
  }

  @Test
  public void testGetTimeWithCalendarInCustomTimeZone() throws Exception {
    // 12:34:56.789 = 45_296_789 ms of the day
    final int millisOfDay = (int) (LocalTime.parse("12:34:56.789").toNanoOfDay() / 1_000_000);
    try (TimeMilliVector milliVector =
        new TimeMilliVector("", rootAllocatorTestExtension.getRootAllocator())) {
      milliVector.setSafe(0, millisOfDay);
      milliVector.setValueCount(1);
      this.vector = milliVector;
      ArrowFlightJdbcTimeVectorAccessor accessor = accessorSupplier.supply(vector, () -> 0);

      // 12:34:56.789 at UTC+1 = 11:34:56.789 UTC = 41_696_789 epoch ms.
      // java.time has no zone for this ID.
      Calendar customId = Calendar.getInstance(new SimpleTimeZone(3_600_000, "MyCustomZone"));
      assertThat(accessor.getTime(customId).getTime(), is(41_696_789L));
      assertThat(accessor.getTimestamp(customId).getTime(), is(41_696_789L));

      // A known ID with other rules: java.time would use the real UTC and drop the offset.
      Calendar customRules = Calendar.getInstance(new SimpleTimeZone(3_600_000, "UTC"));
      assertThat(accessor.getTime(customRules).getTime(), is(41_696_789L));

      // The same zones as the JVM default, with no calendar.
      final TimeZone defaultTz = TimeZone.getDefault();
      try {
        TimeZone.setDefault(new SimpleTimeZone(3_600_000, "MyCustomZone"));
        assertThat(accessor.getTime(null).getTime(), is(41_696_789L));
        assertThat(accessor.getTime(null).toString(), is("12:34:56.789"));
        assertThat(accessor.getString(), is("12:34:56.789"));

        TimeZone.setDefault(new SimpleTimeZone(3_600_000, "UTC"));
        assertThat(accessor.getTime(null).getTime(), is(41_696_789L));
        assertThat(accessor.getTime(null).toString(), is("12:34:56.789"));
      } finally {
        TimeZone.setDefault(defaultTz);
      }
    }
  }

  @Test
  public void testGetTimeInTimeZoneWithSubSecondOffset() throws Exception {
    // 12:34:56.123456789 = 45_296_123 ms of the day, plus 456_789 ns
    final LocalTime value = LocalTime.parse("12:34:56.123456789");
    try (TimeNanoVector nanoVector =
        new TimeNanoVector("", rootAllocatorTestExtension.getRootAllocator())) {
      nanoVector.setSafe(0, value.toNanoOfDay());
      nanoVector.setValueCount(1);
      this.vector = nanoVector;
      ArrowFlightJdbcTimeVectorAccessor accessor = accessorSupplier.supply(vector, () -> 0);

      final TimeZone defaultTz = TimeZone.getDefault();
      try {
        for (int offset : new int[] {3_600_500, -3_600_500}) {
          // The offset is not a whole number of seconds, so the milliseconds of the epoch value
          // (.623) differ from those of the wall-clock time (.123).
          final TimeZone zone = new SimpleTimeZone(offset, "SubSecondOffset");
          final long expectedMillis = 45_296_123L - offset;
          final int expectedNanos =
              (int) Math.floorMod(expectedMillis, 1000L) * 1_000_000 + 456_789;

          TimeZone.setDefault(defaultTz);
          final Calendar calendar = Calendar.getInstance(zone);
          assertThat(accessor.getTime(calendar).getTime(), is(expectedMillis));
          assertThat(accessor.getTimestamp(calendar).getTime(), is(expectedMillis));
          assertThat(accessor.getTimestamp(calendar).getNanos(), is(expectedNanos));

          TimeZone.setDefault(zone);
          assertThat(accessor.getString(), is("12:34:56.123456789"));
          assertThat(accessor.getObject(LocalTime.class), is(value));
          final Time time = accessor.getTime(null);
          assertThat(time.getTime(), is(expectedMillis));
          assertThat(time.toString(), is("12:34:56.123456789"));
          assertThat(time.toLocalTime(), is(value));
          assertThat(accessor.getTimestamp(null).getTime(), is(expectedMillis));
          assertThat(accessor.getTimestamp(null).getNanos(), is(expectedNanos));
        }
      } finally {
        TimeZone.setDefault(defaultTz);
      }
    }
  }

  @Test
  public void testShouldKeepMicrosecondsInAnyDefaultTimeZone() throws Exception {
    try (TimeMicroVector microVector =
        new TimeMicroVector("", rootAllocatorTestExtension.getRootAllocator())) {
      microVector.setSafe(0, LocalTime.parse("12:34:56.123456").toNanoOfDay() / 1_000);
      microVector.setSafe(1, LocalTime.parse("23:59:59.999999").toNanoOfDay() / 1_000);
      microVector.setValueCount(2);
      this.vector = microVector;

      assertWallClockTime(0, "12:34:56.123456");
      assertWallClockTime(1, "23:59:59.999999");
    }
  }

  @Test
  public void testShouldKeepNanosecondsInAnyDefaultTimeZone() throws Exception {
    try (TimeNanoVector nanoVector =
        new TimeNanoVector("", rootAllocatorTestExtension.getRootAllocator())) {
      nanoVector.setSafe(0, LocalTime.parse("12:34:56.123456789").toNanoOfDay());
      nanoVector.setSafe(1, LocalTime.parse("00:00:00.000000001").toNanoOfDay());
      nanoVector.setValueCount(2);
      this.vector = nanoVector;

      assertWallClockTime(0, "12:34:56.123456789");
      assertWallClockTime(1, "00:00:00.000000001");
    }
  }

  @ParameterizedTest
  @MethodSource("data")
  public void testShouldGetObjectWithLocalTimeClassReturnNull(
      Supplier<BaseFixedWidthVector> vectorSupplier) throws Exception {
    setup(vectorSupplier);
    vector.setNull(0);
    ArrowFlightJdbcTimeVectorAccessor accessor = accessorSupplier.supply(vector, () -> 0);
    assertThat(accessor.getObject(LocalTime.class), CoreMatchers.equalTo(null));
    assertThat(accessor.wasNull(), is(true));
  }

  private void assertWallClockTime(int row, String expected) throws Exception {
    final LocalTime expectedLocalTime = LocalTime.parse(expected);
    final TimeZone defaultTz = TimeZone.getDefault();
    try {
      for (String zone : new String[] {"UTC", "Europe/Berlin", AMERICA_VANCOUVER, "Asia/Kolkata"}) {
        TimeZone.setDefault(TimeZone.getTimeZone(zone));
        ArrowFlightJdbcTimeVectorAccessor accessor = accessorSupplier.supply(vector, () -> row);

        assertThat(zone, accessor.getString(), is(expected));
        assertThat(zone, accessor.getObject(LocalTime.class), is(expectedLocalTime));
        assertThat(zone, accessor.getObject().toString(), is(expected));

        final Time time = accessor.getTime(null);
        assertThat(zone, time.toString(), is(expected));
        assertThat(zone, time.toLocalTime(), is(expectedLocalTime));
        // java.sql.Time itself is limited to milliseconds
        assertThat(
            zone,
            new Time(time.getTime()).toLocalTime(),
            is(expectedLocalTime.truncatedTo(ChronoUnit.SECONDS)));
        assertThat(
            zone,
            Math.floorMod(time.getTime(), 1000L),
            is((long) expectedLocalTime.get(ChronoField.MILLI_OF_SECOND)));

        assertThat(
            zone,
            accessor.getTimestamp(null).toLocalDateTime().toLocalTime(),
            is(expectedLocalTime));
        assertThat(accessor.wasNull(), is(false));
      }
    } finally {
      TimeZone.setDefault(defaultTz);
    }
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

            Time timeFromVarChar = varCharVectorAccessor.getTime(calendar);
            Time time = accessor.getTime(calendar);

            assertThat(time, is(timeFromVarChar));
            assertThat(accessor.wasNull(), is(false));
          });
    }
  }
}
