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

import java.sql.Time;
import java.time.LocalTime;
import java.util.Locale;
import java.util.TimeZone;
import org.apache.arrow.util.VisibleForTesting;

/**
 * Wrapper class for Time objects to include the fraction of the second in ISO 8601 format in
 * this#toString.
 */
public class ArrowFlightJdbcTime extends Time {
  private static final int NANOS_PER_MILLI = 1_000_000;

  // Part of the fraction of the second below the millisecond, in nanoseconds. java.sql.Time itself
  // holds the milliseconds.
  private int nanosOfMillisecond;

  /**
   * Constructs this object based on epoch millis.
   *
   * @param milliseconds milliseconds representing Time.
   */
  public ArrowFlightJdbcTime(final long milliseconds) {
    this(milliseconds, 0);
  }

  /**
   * Constructs this object based on epoch millis and the part of the fraction of the second that
   * does not fit in milliseconds.
   *
   * @param milliseconds milliseconds representing Time.
   * @param nanosOfMillisecond fraction of the millisecond in nanoseconds, from 0 to 999999.
   * @throws IllegalArgumentException if {@code nanosOfMillisecond} is out of range.
   */
  public ArrowFlightJdbcTime(final long milliseconds, final int nanosOfMillisecond) {
    super(milliseconds);
    if (nanosOfMillisecond < 0 || nanosOfMillisecond >= NANOS_PER_MILLI) {
      throw new IllegalArgumentException(
          "nanosOfMillisecond must be between 0 and 999999: " + nanosOfMillisecond);
    }
    this.nanosOfMillisecond = nanosOfMillisecond;
  }

  @VisibleForTesting
  ArrowFlightJdbcTime(final LocalTime time) {
    // Time#valueOf(LocalTime) drops the fraction of the second, so the milliseconds are added back
    this(
        Time.valueOf(time).getTime() + time.getNano() / NANOS_PER_MILLI,
        time.getNano() % NANOS_PER_MILLI);
  }

  /**
   * Sets the time in milliseconds. Like {@link java.sql.Timestamp#setTime(long)}, this clears the
   * part of the fraction of the second below the millisecond.
   */
  @Override
  public void setTime(final long time) {
    super.setTime(time);
    nanosOfMillisecond = 0;
  }

  /** Returns the time with the full fraction of the second, not only whole seconds. */
  @Override
  public LocalTime toLocalTime() {
    // Like the hours, minutes and seconds of java.sql.Time, the milliseconds are those of the
    // wall-clock time in the default time zone. They differ from the milliseconds of getTime() when
    // the offset of that zone is not a whole number of seconds.
    final long milliseconds = getTime();
    final int millisOfSecond =
        (int) Math.floorMod(milliseconds + TimeZone.getDefault().getOffset(milliseconds), 1000L);
    return super.toLocalTime().withNano(millisOfSecond * NANOS_PER_MILLI + nanosOfMillisecond);
  }

  /**
   * Formats the time as {@code hh:mm:ss}, followed by 3, 6 or 9 fractional digits if the fraction
   * of the second is not zero.
   */
  @Override
  public String toString() {
    final StringBuilder time = new StringBuilder().append(super.toString());
    final int nanos = toLocalTime().getNano();

    if (nanos > 0) {
      final int digits = nanos % 1_000_000 == 0 ? 3 : nanos % 1_000 == 0 ? 6 : 9;
      time.append('.').append(String.format(Locale.ROOT, "%09d", nanos), 0, digits);
    }

    return time.toString();
  }

  // Spotbugs requires these methods to be overridden. Like java.sql.Time, equality is based on the
  // millisecond value only, so that this class stays interchangeable with java.sql.Time.
  @Override
  public boolean equals(Object obj) {
    return super.equals(obj);
  }

  @Override
  public int hashCode() {
    return super.hashCode();
  }
}
