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

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.TimeStampVector;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.calcite.avatica.AvaticaParameter;
import org.apache.calcite.avatica.ColumnMetaData;
import org.apache.calcite.avatica.remote.TypedValue;

/** AvaticaParameterConverter for Timestamp Arrow types. */
public class TimestampAvaticaParameterConverter extends BaseAvaticaParameterConverter {

  private static final long MILLIS_PER_SECOND = 1_000L;
  private static final long MICROS_PER_SECOND = 1_000_000L;
  private static final long NANOS_PER_SECOND = 1_000_000_000L;

  public TimestampAvaticaParameterConverter(ArrowType.Timestamp type) {}

  @Override
  public boolean bindParameter(FieldVector vector, TypedValue typedValue, int index) {
    if (!(vector instanceof TimeStampVector)) {
      return false;
    }
    if (typedValue.type == ColumnMetaData.Rep.LONG) {
      // setLong / setObject(Long): the value is already in the unit of the vector
      ((TimeStampVector) vector).setSafe(index, (long) typedValue.toLocal());
      return true;
    }
    final ArrowType.Timestamp type = (ArrowType.Timestamp) vector.getField().getType();
    // The Arrow format treats an empty time zone like an unset one
    final String timeZone =
        type.getTimezone() == null || type.getTimezone().isEmpty() ? null : type.getTimezone();
    final Instant instant = toInstant(typedValue.toLocal(), timeZone);
    ((TimeStampVector) vector).setSafe(index, toVectorValue(instant, type));
    return true;
  }

  /**
   * Converts the parameter value to the instant to store in the vector. For a vector without a time
   * zone ({@code vectorTimeZone} is null), this is the wall-clock time of the value as if it was in
   * UTC.
   */
  private static Instant toInstant(Object value, String vectorTimeZone) {
    if (value instanceof LocalDateTime) {
      final LocalDateTime localDateTime = (LocalDateTime) value;
      return vectorTimeZone == null
          ? localDateTime.toInstant(ZoneOffset.UTC)
          : localDateTime.atZone(toZoneId(vectorTimeZone)).toInstant();
    } else if (value instanceof Instant
        || value instanceof OffsetDateTime
        || value instanceof ZonedDateTime) {
      if (vectorTimeZone == null) {
        throw new UnsupportedOperationException(
            String.format(
                "Can't bind %s to a timestamp parameter without a time zone; use LocalDateTime.",
                value.getClass().getSimpleName()));
      }
      if (value instanceof Instant) {
        return (Instant) value;
      }
      return value instanceof OffsetDateTime
          ? ((OffsetDateTime) value).toInstant()
          : ((ZonedDateTime) value).toInstant();
    }
    // Avatica passes java.sql.Timestamp and java.util.Date as milliseconds since the epoch,
    // already adjusted by the offset of the connection calendar.
    return Instant.ofEpochMilli((long) value);
  }

  /**
   * Parses the time zone of a timestamp vector, which is either the name of a time zone, such as
   * {@code America/New_York}, or an offset from UTC, such as {@code +03:00}.
   */
  private static ZoneId toZoneId(String vectorTimeZone) {
    // TimeZone.getTimeZone is not used here, because it turns offsets such as "+03:00" and unknown
    // names into GMT instead of failing
    return ZoneId.of(vectorTimeZone, ZoneId.SHORT_IDS);
  }

  private static long toVectorValue(Instant instant, ArrowType.Timestamp type) {
    final long seconds = instant.getEpochSecond();
    final long nanos = instant.getNano();
    switch (type.getUnit()) {
      case SECOND:
        return seconds;
      case MILLISECOND:
        return toUnit(seconds, nanos, MILLIS_PER_SECOND);
      case MICROSECOND:
        return toUnit(seconds, nanos, MICROS_PER_SECOND);
      case NANOSECOND:
        return toUnit(seconds, nanos, NANOS_PER_SECOND);
      default:
        throw new UnsupportedOperationException("Invalid Arrow time unit");
    }
  }

  private static long toUnit(long seconds, long nanos, long unitsPerSecond) {
    // Fails with ArithmeticException instead of binding a wrong value if it does not fit in a long
    final long fraction = nanos / (NANOS_PER_SECOND / unitsPerSecond);
    if (seconds < 0 && fraction > 0) {
      // Count back from the next second, so that a result close to Long.MIN_VALUE does not overflow
      // in the multiplication before the fraction is added
      return Math.addExact(
          Math.multiplyExact(seconds + 1, unitsPerSecond), fraction - unitsPerSecond);
    }
    return Math.addExact(Math.multiplyExact(seconds, unitsPerSecond), fraction);
  }

  @Override
  public AvaticaParameter createParameter(Field field) {
    return createParameter(field, false);
  }
}
