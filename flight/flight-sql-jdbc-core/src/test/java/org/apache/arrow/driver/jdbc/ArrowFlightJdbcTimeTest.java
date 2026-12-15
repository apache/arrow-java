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
package org.apache.arrow.driver.jdbc;

import static org.hamcrest.CoreMatchers.endsWith;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.LocalTime;
import java.util.Locale;
import java.util.SimpleTimeZone;
import java.util.TimeZone;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

public class ArrowFlightJdbcTimeTest {

  final int hour = 5;
  final int minute = 6;
  final int second = 7;

  @Test
  public void testPrintingMillisNoLeadingZeroes() {
    // testing the regular case where the precision of the millisecond is 3
    LocalTime dateTime =
        LocalTime.of(hour, minute, second, (int) TimeUnit.MILLISECONDS.toNanos(999));
    ArrowFlightJdbcTime time = new ArrowFlightJdbcTime(dateTime);
    assertThat(time.toString(), endsWith(".999"));
    assertThat(time.getHours(), is(hour));
    assertThat(time.getMinutes(), is(minute));
    assertThat(time.getSeconds(), is(second));
  }

  @Test
  public void testPrintingMillisOneLeadingZeroes() {
    // test case where one leading zero needs to be added
    LocalTime dateTime =
        LocalTime.of(hour, minute, second, (int) TimeUnit.MILLISECONDS.toNanos(99));
    ArrowFlightJdbcTime time = new ArrowFlightJdbcTime(dateTime);
    assertThat(time.toString(), endsWith(".099"));
    assertThat(time.getHours(), is(hour));
    assertThat(time.getMinutes(), is(minute));
    assertThat(time.getSeconds(), is(second));
  }

  @Test
  public void testPrintingMillisTwoLeadingZeroes() {
    // test case where two leading zeroes needs to be added
    LocalTime dateTime = LocalTime.of(hour, minute, second, (int) TimeUnit.MILLISECONDS.toNanos(1));
    ArrowFlightJdbcTime time = new ArrowFlightJdbcTime(dateTime);
    assertThat(time.toString(), endsWith(".001"));
    assertThat(time.getHours(), is(hour));
    assertThat(time.getMinutes(), is(minute));
    assertThat(time.getSeconds(), is(second));
  }

  @Test
  public void testPrintingMicros() {
    LocalTime localTime = LocalTime.of(hour, minute, second, 123_456_000);
    ArrowFlightJdbcTime time = new ArrowFlightJdbcTime(localTime);
    assertThat(time.toString(), is("05:06:07.123456"));
    assertThat(time.toLocalTime(), is(localTime));
  }

  @Test
  public void testPrintingNanos() {
    LocalTime localTime = LocalTime.of(hour, minute, second, 1);
    ArrowFlightJdbcTime time = new ArrowFlightJdbcTime(localTime);
    assertThat(time.toString(), is("05:06:07.000000001"));
    assertThat(time.toLocalTime(), is(localTime));
  }

  @Test
  public void testPrintingFractionIgnoresDefaultLocale() {
    final Locale defaultLocale = Locale.getDefault();
    try {
      Locale.setDefault(Locale.forLanguageTag("ar-EG"));
      ArrowFlightJdbcTime time =
          new ArrowFlightJdbcTime(LocalTime.of(hour, minute, second, 123_456_000));
      assertThat(time.toString(), is("05:06:07.123456"));
    } finally {
      Locale.setDefault(defaultLocale);
    }
  }

  @Test
  public void testPrintingWholeSeconds() {
    ArrowFlightJdbcTime time = new ArrowFlightJdbcTime(LocalTime.of(hour, minute, second));
    assertThat(time.toString(), is("05:06:07"));
  }

  @Test
  public void testMillisAndNanosConstructor() {
    long millis = new ArrowFlightJdbcTime(LocalTime.of(hour, minute, second)).getTime() + 123;
    ArrowFlightJdbcTime time = new ArrowFlightJdbcTime(millis, 456_789);
    assertThat(time.getTime(), is(millis));
    assertThat(time.toString(), is("05:06:07.123456789"));
    assertThat(new ArrowFlightJdbcTime(millis).toString(), is("05:06:07.123"));
    assertThrows(IllegalArgumentException.class, () -> new ArrowFlightJdbcTime(millis, -1));
    assertThrows(IllegalArgumentException.class, () -> new ArrowFlightJdbcTime(millis, 1_000_000));
  }

  @Test
  public void testFractionBeforeTheEpoch() {
    // before the epoch, the millisecond part is still counted from the start of the second
    ArrowFlightJdbcTime beforeEpoch = new ArrowFlightJdbcTime(-1L, 1);
    assertThat(beforeEpoch.getTime(), is(-1L));
    assertThat(beforeEpoch.toLocalTime().getNano(), is(999_000_001));
  }

  @Test
  public void testFractionInDefaultTimeZoneWithSubSecondOffset() {
    final TimeZone defaultTz = TimeZone.getDefault();
    try {
      // The offset is not a whole number of seconds, so the milliseconds of the epoch value (.623)
      // differ from those of the wall-clock time (.123).
      TimeZone.setDefault(new SimpleTimeZone(3_600_500, "SubSecondOffset"));
      LocalTime localTime = LocalTime.of(hour, minute, second, 123_456_789);
      ArrowFlightJdbcTime time = new ArrowFlightJdbcTime(localTime);
      assertThat(Math.floorMod(time.getTime(), 1000L), is(623L));
      assertThat(time.toString(), is("05:06:07.123456789"));
      assertThat(time.toLocalTime(), is(localTime));
    } finally {
      TimeZone.setDefault(defaultTz);
    }
  }

  @Test
  public void testSetTimeClearsFractionOfMillisecond() {
    ArrowFlightJdbcTime time =
        new ArrowFlightJdbcTime(LocalTime.of(hour, minute, second, 123_456_789));
    time.setTime(time.getTime() + 500);
    assertThat(time.toString(), is("05:06:07.623"));
    assertThat(time.toLocalTime(), is(LocalTime.of(hour, minute, second, 623_000_000)));
  }

  @Test
  public void testAllViewsOfTheFractionAgree() {
    LocalTime localTime = LocalTime.of(hour, minute, second, 123_456_789);
    ArrowFlightJdbcTime time = new ArrowFlightJdbcTime(localTime);
    assertThat(Math.floorMod(time.getTime(), 1000L), is(123L));
    assertThat(time.toString(), is("05:06:07.123456789"));
    assertThat(time.toLocalTime(), is(localTime));
  }

  @Test
  public void testEquality() {
    // tests #equals and #hashCode for coverage checks
    LocalTime dateTime = LocalTime.of(hour, minute, second, (int) TimeUnit.MILLISECONDS.toNanos(1));
    ArrowFlightJdbcTime time1 = new ArrowFlightJdbcTime(dateTime);
    ArrowFlightJdbcTime time2 = new ArrowFlightJdbcTime(dateTime);
    assertThat(time1, is(time2));
    assertThat(time1.hashCode(), is(time2.hashCode()));
  }
}
