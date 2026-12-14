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
package org.apache.arrow.vector;

import static org.apache.arrow.vector.NullCheckingForGet.NULL_CHECKING_ENABLED;

import java.math.BigDecimal;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.util.Preconditions;
import org.apache.arrow.vector.complex.impl.Decimal32ReaderImpl;
import org.apache.arrow.vector.complex.reader.FieldReader;
import org.apache.arrow.vector.holders.Decimal32Holder;
import org.apache.arrow.vector.holders.NullableDecimal32Holder;
import org.apache.arrow.vector.types.Types.MinorType;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.util.DecimalUtility;
import org.apache.arrow.vector.util.TransferPair;
import org.apache.arrow.vector.validate.ValidateUtil;

/** A nullable decimal vector storing up to nine digits in a signed four-byte integer. */
public final class Decimal32Vector extends BaseFixedWidthVector
    implements ValueIterableVector<BigDecimal> {
  public static final int MAX_PRECISION = 9;
  public static final byte TYPE_WIDTH = Integer.BYTES;

  private final ArrowType.Decimal type;

  /** Creates a nullable vector with the given precision and scale. */
  public Decimal32Vector(String name, BufferAllocator allocator, int precision, int scale) {
    this(Field.nullable(name, new ArrowType.Decimal(precision, scale, Integer.SIZE)), allocator);
  }

  /** Creates a vector with the given field type. */
  public Decimal32Vector(String name, FieldType fieldType, BufferAllocator allocator) {
    this(new Field(name, fieldType, null), allocator);
  }

  /** Creates a vector for the given field. */
  public Decimal32Vector(Field field, BufferAllocator allocator) {
    super(field, allocator, TYPE_WIDTH);
    type = (ArrowType.Decimal) field.getType();
  }

  @Override
  protected FieldReader getReaderImpl() {
    return new Decimal32ReaderImpl(this);
  }

  @Override
  public MinorType getMinorType() {
    return MinorType.DECIMAL32;
  }

  /** Returns the maximum number of decimal digits. */
  public int getPrecision() {
    return type.getPrecision();
  }

  /** Returns the scale shared by all values in this vector. */
  public int getScale() {
    return type.getScale();
  }

  /** Returns a view of the four native-endian bytes at the given index. */
  public ArrowBuf get(int index) {
    if (NULL_CHECKING_ENABLED && isNull(index)) {
      throw new IllegalStateException("Value at index is null");
    }
    return valueBuffer.slice((long) index * TYPE_WIDTH, TYPE_WIDTH);
  }

  /** Points the holder at the value, or clears its validity flag for a null. */
  public void get(int index, NullableDecimal32Holder holder) {
    holder.isSet = isSet(index);
    if (holder.isSet != 0) {
      holder.buffer = valueBuffer;
      holder.start = (long) index * TYPE_WIDTH;
      holder.precision = getPrecision();
      holder.scale = getScale();
    }
  }

  @Override
  public BigDecimal getObject(int index) {
    return isNull(index) ? null : getObjectNotNull(index);
  }

  /** Reads the value without checking the validity bit. */
  public BigDecimal getObjectNotNull(int index) {
    return BigDecimal.valueOf(valueBuffer.getInt((long) index * TYPE_WIDTH), getScale());
  }

  /** Stores a decimal after checking its precision and scale. */
  public void set(int index, BigDecimal value) {
    DecimalUtility.checkPrecisionAndScale(value, getPrecision(), getScale());
    set(index, value.unscaledValue().intValueExact());
  }

  /** Stores an unscaled value, checking the storage width. Use validateFull to check precision. */
  public void set(int index, long value) {
    Preconditions.checkArgument(
        value == (int) value, "Decimal value does not fit in 32 bits: %s", value);
    valueBuffer.setInt((long) index * TYPE_WIDTH, (int) value);
    BitVectorHelper.setBit(validityBuffer, index);
  }

  /** Stores a signed big-endian integer of up to four bytes. An empty array represents zero. */
  public void setBigEndian(int index, byte[] value) {
    Preconditions.checkArgument(
        value.length <= TYPE_WIDTH,
        "Invalid decimal value length. Valid length in [0 - 4], got %s",
        value.length);
    // Widen the first byte with its sign and append the remaining bytes unsigned.
    int unscaled = value.length == 0 ? 0 : value[0];
    for (int i = 1; i < value.length; i++) {
      unscaled = (unscaled << 8) | (value[i] & 0xff);
    }
    set(index, unscaled);
  }

  /** Copies the first four native-endian bytes from the buffer. */
  public void set(int index, ArrowBuf buffer) {
    set(index, 0, buffer);
  }

  /** Copies four native-endian bytes from the given byte offset. */
  public void set(int index, long start, ArrowBuf buffer) {
    set(index, buffer.getInt(start));
  }

  /** Copies the value at the given byte offset, or sets null when isSet is zero. */
  public void set(int index, int isSet, long start, ArrowBuf buffer) {
    if (isSet > 0) {
      set(index, start, buffer);
    } else {
      BitVectorHelper.unsetBit(validityBuffer, index);
    }
  }

  /** Copies the holder's unscaled value. */
  public void set(int index, Decimal32Holder holder) {
    set(index, holder.start, holder.buffer);
  }

  /** Copies the holder's unscaled value or null. */
  public void set(int index, NullableDecimal32Holder holder) {
    Preconditions.checkArgument(holder.isSet >= 0);
    set(index, holder.isSet, holder.start, holder.buffer);
  }

  /** Like {@link #set(int, BigDecimal)}, growing the vector if needed. */
  public void setSafe(int index, BigDecimal value) {
    handleSafe(index);
    set(index, value);
  }

  /** Like {@link #set(int, long)}, growing the vector if needed. */
  public void setSafe(int index, long value) {
    handleSafe(index);
    set(index, value);
  }

  /** Like {@link #setBigEndian(int, byte[])}, growing the vector if needed. */
  public void setBigEndianSafe(int index, byte[] value) {
    handleSafe(index);
    setBigEndian(index, value);
  }

  /** Like {@link #set(int, ArrowBuf)}, growing the vector if needed. */
  public void setSafe(int index, ArrowBuf buffer) {
    setSafe(index, 0, buffer);
  }

  /** Like {@link #set(int, long, ArrowBuf)}, growing the vector if needed. */
  public void setSafe(int index, long start, ArrowBuf buffer) {
    handleSafe(index);
    set(index, start, buffer);
  }

  /** Like {@link #set(int, int, long, ArrowBuf)}, growing the vector if needed. */
  public void setSafe(int index, int isSet, long start, ArrowBuf buffer) {
    handleSafe(index);
    set(index, isSet, start, buffer);
  }

  /** Like {@link #set(int, Decimal32Holder)}, growing the vector if needed. */
  public void setSafe(int index, Decimal32Holder holder) {
    handleSafe(index);
    set(index, holder);
  }

  /** Like {@link #set(int, NullableDecimal32Holder)}, growing the vector if needed. */
  public void setSafe(int index, NullableDecimal32Holder holder) {
    handleSafe(index);
    set(index, holder);
  }

  @Override
  public void validateScalars() {
    for (int i = 0; i < getValueCount(); i++) {
      BigDecimal value = getObject(i);
      if (value != null) {
        ValidateUtil.validateOrThrow(
            value.precision() <= getPrecision(),
            "Value at index %s exceeds decimal precision %s.",
            i,
            getPrecision());
      }
    }
  }

  @Override
  public TransferPair getTransferPair(String ref, BufferAllocator allocator) {
    return makeTransferPair(new Decimal32Vector(ref, field.getFieldType(), allocator));
  }

  @Override
  public TransferPair getTransferPair(Field field, BufferAllocator allocator) {
    return makeTransferPair(new Decimal32Vector(field, allocator));
  }

  @Override
  public TransferPair makeTransferPair(ValueVector target) {
    Decimal32Vector to = (Decimal32Vector) target;
    return new TransferPair() {
      @Override
      public Decimal32Vector getTo() {
        return to;
      }

      @Override
      public void transfer() {
        transferTo(to);
      }

      @Override
      public void splitAndTransfer(int startIndex, int length) {
        splitAndTransferTo(startIndex, length, to);
      }

      @Override
      public void copyValueSafe(int fromIndex, int toIndex) {
        to.copyFromSafe(fromIndex, toIndex, Decimal32Vector.this);
      }
    };
  }
}
