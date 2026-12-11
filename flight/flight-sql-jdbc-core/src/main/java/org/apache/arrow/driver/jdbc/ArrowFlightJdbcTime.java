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
import java.util.concurrent.TimeUnit;
import org.apache.arrow.util.VisibleForTesting;

/**
 * Wrapper class for Time objects to include the milliseconds part in ISO 8601 format in
 * this#toString.
 */
public class ArrowFlightJdbcTime extends Time {
  private static final int NANOS_PER_SECOND = 1_000_000_000;
  private static final int NANOS_PER_MILLI = 1_000_000;

  // Fraction of the second in nanoseconds. java.sql.Time itself only holds milliseconds.
  private final int nanos;

  /**
   * Constructs this object based on epoch millis.
   *
   * @param milliseconds milliseconds representing Time.
   */
  public ArrowFlightJdbcTime(final long milliseconds) {
    this(milliseconds, (int) TimeUnit.MILLISECONDS.toNanos(Math.floorMod(milliseconds, 1000L)));
  }

  /**
   * Constructs this object based on epoch millis and the full fraction of the second.
   *
   * @param milliseconds milliseconds representing Time.
   * @param nanos fraction of the second in nanoseconds, including the millisecond part. Its
   *     millisecond part must be the same as the one of {@code milliseconds}.
   * @throws IllegalArgumentException if {@code nanos} is out of range, or if its millisecond part
   *     differs from the one of {@code milliseconds}.
   */
  public ArrowFlightJdbcTime(final long milliseconds, final int nanos) {
    super(milliseconds);
    if (nanos < 0 || nanos >= NANOS_PER_SECOND) {
      throw new IllegalArgumentException("nanos must be between 0 and 999999999: " + nanos);
    }
    if (Math.floorMod(milliseconds, 1000L) != nanos / NANOS_PER_MILLI) {
      throw new IllegalArgumentException(
          "nanos ("
              + nanos
              + ") must have the same millisecond part as milliseconds ("
              + milliseconds
              + ")");
    }
    this.nanos = nanos;
  }

  @VisibleForTesting
  ArrowFlightJdbcTime(final LocalTime time) {
    // Time#valueOf(LocalTime) drops the fraction of the second, so the milliseconds are added back
    this(Time.valueOf(time).getTime() + time.getNano() / NANOS_PER_MILLI, time.getNano());
  }

  /** Returns the time with the full fraction of the second, not only whole seconds. */
  @Override
  public LocalTime toLocalTime() {
    return super.toLocalTime().withNano(nanos);
  }

  /**
   * Formats the time as {@code hh:mm:ss}, followed by 3, 6 or 9 fractional digits if the fraction
   * of the second is not zero.
   */
  @Override
  public String toString() {
    final StringBuilder time = new StringBuilder().append(super.toString());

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
