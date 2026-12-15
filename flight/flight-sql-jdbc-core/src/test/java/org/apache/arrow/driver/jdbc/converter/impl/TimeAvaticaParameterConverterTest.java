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

import java.sql.Time;
import java.time.LocalTime;
import java.util.Calendar;
import java.util.TimeZone;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.TimeMicroVector;
import org.apache.arrow.vector.TimeMilliVector;
import org.apache.arrow.vector.TimeNanoVector;
import org.apache.arrow.vector.TimeSecVector;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.calcite.avatica.ColumnMetaData;
import org.apache.calcite.avatica.remote.TypedValue;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests for {@link TimeAvaticaParameterConverter}. */
public class TimeAvaticaParameterConverterTest {

  private static final LocalTime LOCAL_TIME = LocalTime.parse("12:34:56.123456789");
  private static final long NANO_OF_DAY = LOCAL_TIME.toNanoOfDay();

  private final TimeAvaticaParameterConverter converter =
      new TimeAvaticaParameterConverter(new ArrowType.Time(TimeUnit.MICROSECOND, 64));

  private BufferAllocator allocator;

  @BeforeEach
  public void setUp() {
    allocator = new RootAllocator();
  }

  @AfterEach
  public void tearDown() {
    allocator.close();
  }

  /** The value Avatica creates for {@code PreparedStatement.setObject(i, LocalTime)}. */
  private static TypedValue localTimeValue() {
    return TypedValue.ofJdbc(LOCAL_TIME, Calendar.getInstance());
  }

  /** The value Avatica creates for {@code PreparedStatement.setTime(i, Time)}. */
  private static TypedValue sqlTimeValue() {
    Calendar utc = Calendar.getInstance(TimeZone.getTimeZone("UTC"));
    long millisOfDay = NANO_OF_DAY / 1_000_000;
    return TypedValue.ofJdbc(ColumnMetaData.Rep.JAVA_SQL_TIME, new Time(millisOfDay), utc);
  }

  @Test
  public void testBindLocalTime() {
    try (TimeSecVector sec = new TimeSecVector("", allocator);
        TimeMilliVector milli = new TimeMilliVector("", allocator);
        TimeMicroVector micro = new TimeMicroVector("", allocator);
        TimeNanoVector nano = new TimeNanoVector("", allocator)) {
      assertTrue(converter.bindParameter(sec, localTimeValue(), 0));
      assertTrue(converter.bindParameter(milli, localTimeValue(), 0));
      assertTrue(converter.bindParameter(micro, localTimeValue(), 0));
      assertTrue(converter.bindParameter(nano, localTimeValue(), 0));

      assertEquals(NANO_OF_DAY / 1_000_000_000, sec.get(0));
      assertEquals(NANO_OF_DAY / 1_000_000, milli.get(0));
      assertEquals(NANO_OF_DAY / 1_000, micro.get(0));
      assertEquals(NANO_OF_DAY, nano.get(0));
    }
  }

  @Test
  public void testBindSqlTimeConvertsToVectorUnit() {
    long millisOfDay = NANO_OF_DAY / 1_000_000;
    try (TimeSecVector sec = new TimeSecVector("", allocator);
        TimeMilliVector milli = new TimeMilliVector("", allocator);
        TimeMicroVector micro = new TimeMicroVector("", allocator);
        TimeNanoVector nano = new TimeNanoVector("", allocator)) {
      assertTrue(converter.bindParameter(sec, sqlTimeValue(), 0));
      assertTrue(converter.bindParameter(milli, sqlTimeValue(), 0));
      assertTrue(converter.bindParameter(micro, sqlTimeValue(), 0));
      assertTrue(converter.bindParameter(nano, sqlTimeValue(), 0));

      assertEquals(millisOfDay / 1_000, sec.get(0));
      assertEquals(millisOfDay, milli.get(0));
      assertEquals(millisOfDay * 1_000, micro.get(0));
      assertEquals(millisOfDay * 1_000_000, nano.get(0));
    }
  }

  @Test
  public void testBindUnsupportedValue() {
    try (TimeMicroVector micro = new TimeMicroVector("", allocator)) {
      assertThrows(
          ClassCastException.class,
          () ->
              converter.bindParameter(
                  micro, TypedValue.ofLocal(ColumnMetaData.Rep.STRING, "12:34:56"), 0));
    }
  }
}
