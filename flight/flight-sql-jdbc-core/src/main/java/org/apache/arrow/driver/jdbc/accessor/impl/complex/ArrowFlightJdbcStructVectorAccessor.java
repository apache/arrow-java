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
package org.apache.arrow.driver.jdbc.accessor.impl.complex;

import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Struct;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TimeZone;
import java.util.function.IntSupplier;
import org.apache.arrow.driver.jdbc.accessor.ArrowFlightJdbcAccessor;
import org.apache.arrow.driver.jdbc.accessor.ArrowFlightJdbcAccessorFactory;
import org.apache.arrow.driver.jdbc.utils.SqlTypes;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.calcite.avatica.util.StructImpl;

/** Accessor for the Arrow type {@link StructVector}. */
public class ArrowFlightJdbcStructVectorAccessor extends ArrowFlightJdbcAccessor {

  private final StructVector vector;
  private final IntSupplier currentRowSupplier;
  private final Calendar calendar;
  private List<AttributeReader> attributeReaders;

  public ArrowFlightJdbcStructVectorAccessor(
      StructVector vector,
      IntSupplier currentRowSupplier,
      ArrowFlightJdbcAccessorFactory.WasNullConsumer setCursorWasNull) {
    this(vector, currentRowSupplier, setCursorWasNull, null);
  }

  /**
   * Creates an accessor whose {@link Struct} attributes use the standard JDBC mapping.
   *
   * @param calendar the calendar for date and time attributes, or null to use the default time
   *     zone.
   */
  public ArrowFlightJdbcStructVectorAccessor(
      StructVector vector,
      IntSupplier currentRowSupplier,
      ArrowFlightJdbcAccessorFactory.WasNullConsumer setCursorWasNull,
      Calendar calendar) {
    super(currentRowSupplier, setCursorWasNull);
    this.vector = vector;
    this.currentRowSupplier = currentRowSupplier;
    this.calendar =
        calendar != null ? calendar : Calendar.getInstance(TimeZone.getDefault(), Locale.ROOT);
  }

  @Override
  public Class<?> getObjectClass() {
    return Map.class;
  }

  @Override
  public Object getObject() {
    Map<String, ?> object = vector.getObject(getCurrentRow());
    this.wasNull = object == null;
    this.wasNullConsumer.setWasNull(this.wasNull);

    return object;
  }

  @Override
  public <T> T getObject(Class<T> type) throws SQLException {
    if (type == Struct.class) {
      return type.cast(getStruct());
    }
    return super.getObject(type);
  }

  /**
   * Returns the current row as a {@link Struct}. Each attribute is read as a top-level column of
   * its type would be read by {@link java.sql.ResultSet#getObject(int)}, except that nested structs
   * are {@link Struct} objects.
   */
  @Override
  public Struct getStruct() throws SQLException {
    int currentRow = getCurrentRow();

    this.wasNull = vector.isNull(currentRow);
    this.wasNullConsumer.setWasNull(this.wasNull);
    if (this.wasNull) {
      return null;
    }

    if (attributeReaders == null) {
      attributeReaders = createAttributeReaders();
    }
    List<Object> attributes = new ArrayList<>(attributeReaders.size());
    for (AttributeReader reader : attributeReaders) {
      attributes.add(reader.read());
    }

    return new StructImpl(attributes) {
      @Override
      public Object[] getAttributes(Map<String, Class<?>> map) throws SQLException {
        if (map != null && !map.isEmpty()) {
          throw new SQLFeatureNotSupportedException("Custom type maps are not supported");
        }
        return getAttributes();
      }
    };
  }

  private List<AttributeReader> createAttributeReaders() {
    List<AttributeReader> readers = new ArrayList<>();
    for (FieldVector child : vector.getChildrenFromFields()) {
      readers.add(createAttributeReader(child));
    }
    return readers;
  }

  private AttributeReader createAttributeReader(FieldVector child) {
    final int sqlType;
    final ArrowFlightJdbcAccessor accessor;
    try {
      sqlType = SqlTypes.getSqlTypeIdFromArrowType(child.getField().getType());
      // The cursor's wasNull belongs to the struct, so attributes must not update it.
      accessor =
          ArrowFlightJdbcAccessorFactory.createAccessor(
              child, currentRowSupplier, (boolean wasNull) -> {}, calendar);
    } catch (IllegalArgumentException | UnsupportedOperationException e) {
      // The driver has no JDBC mapping for this type, so return the Arrow value.
      return () -> child.getObject(getCurrentRow());
    }
    return () -> accessor.getJdbcObject(sqlType, calendar);
  }

  /** Reads one attribute of the current row. */
  @FunctionalInterface
  private interface AttributeReader {
    Object read() throws SQLException;
  }
}
