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
package org.apache.arrow.driver.jdbc.accessor.impl.numeric;

import static org.apache.arrow.driver.jdbc.accessor.impl.numeric.ArrowFlightJdbcNumericGetter.Getter;
import static org.apache.arrow.driver.jdbc.accessor.impl.numeric.ArrowFlightJdbcNumericGetter.createGetter;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.sql.SQLDataException;
import java.sql.SQLException;
import java.util.Calendar;
import java.util.function.IntSupplier;
import org.apache.arrow.driver.jdbc.accessor.ArrowFlightJdbcAccessor;
import org.apache.arrow.driver.jdbc.accessor.ArrowFlightJdbcAccessorFactory;
import org.apache.arrow.driver.jdbc.accessor.impl.numeric.ArrowFlightJdbcNumericGetter.NumericHolder;
import org.apache.arrow.vector.BaseIntVector;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.UInt1Vector;
import org.apache.arrow.vector.UInt2Vector;
import org.apache.arrow.vector.UInt4Vector;
import org.apache.arrow.vector.UInt8Vector;
import org.apache.arrow.vector.types.Types.MinorType;

/**
 * Accessor for the arrow types: TinyIntVector, SmallIntVector, IntVector, BigIntVector,
 * UInt1Vector, UInt2Vector, UInt4Vector and UInt8Vector.
 */
public class ArrowFlightJdbcBaseIntVectorAccessor extends ArrowFlightJdbcAccessor {

  /** SQLState for a value that doesn't fit the requested type. */
  private static final String NUMERIC_VALUE_OUT_OF_RANGE = "22003";

  private final MinorType type;
  private final boolean isUnsigned;
  private final Getter getter;
  private final NumericHolder holder;

  public ArrowFlightJdbcBaseIntVectorAccessor(
      UInt1Vector vector,
      IntSupplier currentRowSupplier,
      ArrowFlightJdbcAccessorFactory.WasNullConsumer setCursorWasNull) {
    this(vector, currentRowSupplier, true, setCursorWasNull);
  }

  public ArrowFlightJdbcBaseIntVectorAccessor(
      UInt2Vector vector,
      IntSupplier currentRowSupplier,
      ArrowFlightJdbcAccessorFactory.WasNullConsumer setCursorWasNull) {
    this(vector, currentRowSupplier, true, setCursorWasNull);
  }

  public ArrowFlightJdbcBaseIntVectorAccessor(
      UInt4Vector vector,
      IntSupplier currentRowSupplier,
      ArrowFlightJdbcAccessorFactory.WasNullConsumer setCursorWasNull) {
    this(vector, currentRowSupplier, true, setCursorWasNull);
  }

  public ArrowFlightJdbcBaseIntVectorAccessor(
      UInt8Vector vector,
      IntSupplier currentRowSupplier,
      ArrowFlightJdbcAccessorFactory.WasNullConsumer setCursorWasNull) {
    this(vector, currentRowSupplier, true, setCursorWasNull);
  }

  public ArrowFlightJdbcBaseIntVectorAccessor(
      TinyIntVector vector,
      IntSupplier currentRowSupplier,
      ArrowFlightJdbcAccessorFactory.WasNullConsumer setCursorWasNull) {
    this(vector, currentRowSupplier, false, setCursorWasNull);
  }

  public ArrowFlightJdbcBaseIntVectorAccessor(
      SmallIntVector vector,
      IntSupplier currentRowSupplier,
      ArrowFlightJdbcAccessorFactory.WasNullConsumer setCursorWasNull) {
    this(vector, currentRowSupplier, false, setCursorWasNull);
  }

  public ArrowFlightJdbcBaseIntVectorAccessor(
      IntVector vector,
      IntSupplier currentRowSupplier,
      ArrowFlightJdbcAccessorFactory.WasNullConsumer setCursorWasNull) {
    this(vector, currentRowSupplier, false, setCursorWasNull);
  }

  public ArrowFlightJdbcBaseIntVectorAccessor(
      BigIntVector vector,
      IntSupplier currentRowSupplier,
      ArrowFlightJdbcAccessorFactory.WasNullConsumer setCursorWasNull) {
    this(vector, currentRowSupplier, false, setCursorWasNull);
  }

  private ArrowFlightJdbcBaseIntVectorAccessor(
      BaseIntVector vector,
      IntSupplier currentRowSupplier,
      boolean isUnsigned,
      ArrowFlightJdbcAccessorFactory.WasNullConsumer setCursorWasNull) {
    super(currentRowSupplier, setCursorWasNull);
    this.type = vector.getMinorType();
    this.holder = new NumericHolder();
    this.getter = createGetter(vector);
    this.isUnsigned = isUnsigned;
  }

  /**
   * Reads the value at the current row and records whether it is null. Unsigned values are
   * zero-extended, so only a UInt64 above {@link Long#MAX_VALUE} comes back negative.
   */
  private long getRawValue() {
    getter.get(getCurrentRow(), holder);

    this.wasNull = holder.isSet == 0;
    this.wasNullConsumer.setWasNull(this.wasNull);
    if (this.wasNull) {
      return 0;
    }

    return holder.value;
  }

  /**
   * Reads the value at the current row, throwing if it is outside {@code [min, max]}.
   *
   * @throws SQLDataException with SQLState 22003 if the value doesn't fit the target type.
   */
  private long getValueInRange(long min, long max, String targetType) throws SQLDataException {
    final long value = getRawValue();
    if (exceedsLongRange(value) || value < min || value > max) {
      throw new SQLDataException(
          String.format(
              "Value %s of %s column is out of range for %s",
              isUnsigned ? Long.toUnsignedString(value) : Long.toString(value), type, targetType),
          NUMERIC_VALUE_OUT_OF_RANGE);
    }
    return value;
  }

  @Override
  public long getLong() throws SQLException {
    return getValueInRange(Long.MIN_VALUE, Long.MAX_VALUE, "long");
  }

  @Override
  public Class<?> getObjectClass() {
    return Long.class;
  }

  /** Returns a class wide enough for unsigned values instead of the same-width signed one. */
  @Override
  public Object getJdbcObject(int sqlType, Calendar calendar) throws SQLException {
    return getObject();
  }

  @Override
  public String getString() {
    final long number = getRawValue();

    if (this.wasNull) {
      return null;
    } else {
      return isUnsigned ? Long.toUnsignedString(number) : Long.toString(number);
    }
  }

  @Override
  public byte getByte() throws SQLException {
    return (byte) getValueInRange(Byte.MIN_VALUE, Byte.MAX_VALUE, "byte");
  }

  @Override
  public short getShort() throws SQLException {
    return (short) getValueInRange(Short.MIN_VALUE, Short.MAX_VALUE, "short");
  }

  @Override
  public int getInt() throws SQLException {
    return (int) getValueInRange(Integer.MIN_VALUE, Integer.MAX_VALUE, "int");
  }

  @Override
  public float getFloat() {
    final long value = getRawValue();
    return exceedsLongRange(value)
        ? new BigDecimal(Long.toUnsignedString(value)).floatValue()
        : (float) value;
  }

  @Override
  public double getDouble() {
    final long value = getRawValue();
    return exceedsLongRange(value)
        ? new BigDecimal(Long.toUnsignedString(value)).doubleValue()
        : (double) value;
  }

  @Override
  public BigDecimal getBigDecimal() {
    final long value = getRawValue();
    if (this.wasNull) {
      return null;
    }
    return exceedsLongRange(value)
        ? new BigDecimal(Long.toUnsignedString(value))
        : BigDecimal.valueOf(value);
  }

  @Override
  public BigDecimal getBigDecimal(int scale) {
    final BigDecimal value = getBigDecimal();
    return value == null ? null : value.setScale(scale, RoundingMode.HALF_UP);
  }

  /**
   * Whether {@code value} is a UInt64 above {@link Long#MAX_VALUE}. Narrower unsigned values are
   * zero-extended by the getter, so only UInt64 can have a negative {@code long} representation.
   */
  private boolean exceedsLongRange(long value) {
    return isUnsigned && value < 0;
  }

  /**
   * Returns the value as a {@link Byte}, {@link Short}, {@link Integer} or {@link Long} for the
   * signed types. Unsigned types use the next wider class that holds every value: {@link Integer}
   * for UInt8 and UInt16, {@link Long} for UInt32 and UInt64.
   *
   * @throws SQLDataException with SQLState 22003 for a UInt64 above {@link Long#MAX_VALUE}; use
   *     {@code getObject(BigInteger.class)}, {@link #getBigDecimal()} or {@link #getString()}.
   */
  @Override
  public Number getObject() throws SQLException {
    final Number number;
    switch (type) {
      case TINYINT:
        number = getByte();
        break;
      case SMALLINT:
        number = getShort();
        break;
      case INT:
      case UINT1:
      case UINT2:
        number = getInt();
        break;
      case BIGINT:
      case UINT4:
      case UINT8:
        number = getLong();
        break;
      default:
        throw new IllegalStateException("No valid MinorType was provided.");
    }
    return wasNull ? null : number;
  }

  @Override
  public <T> T getObject(final Class<T> type) throws SQLException {
    if (type == BigInteger.class) {
      final BigDecimal value = getBigDecimal();
      return value == null ? null : type.cast(value.toBigInteger());
    }
    return super.getObject(type);
  }

  @Override
  public boolean getBoolean() {
    final long value = getRawValue();

    return value != 0;
  }
}
