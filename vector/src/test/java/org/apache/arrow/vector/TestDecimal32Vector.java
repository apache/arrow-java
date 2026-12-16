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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.math.BigDecimal;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.complex.UnionVector;
import org.apache.arrow.vector.complex.impl.Decimal32HolderReaderImpl;
import org.apache.arrow.vector.complex.impl.NullableDecimal32HolderReaderImpl;
import org.apache.arrow.vector.holders.Decimal32Holder;
import org.apache.arrow.vector.holders.NullableDecimal32Holder;
import org.apache.arrow.vector.types.Types.MinorType;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.util.TransferPair;
import org.apache.arrow.vector.validate.ValidateUtil.ValidateException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

public class TestDecimal32Vector {
  private final BufferAllocator allocator = new DirtyRootAllocator(Long.MAX_VALUE, (byte) 100);

  @AfterEach
  public void close() {
    allocator.close();
  }

  @Test
  public void testRoundTrip() {
    try (Decimal32Vector vector =
        TestUtils.newVector(
            Decimal32Vector.class, "decimal", new ArrowType.Decimal(9, 2, 32), allocator)) {
      vector.allocateNew(1);
      int index = 1;
      for (int unscaled : new int[] {0, -1, 128, -129, 234234, -234234, 999999999, -999999999}) {
        BigDecimal value = BigDecimal.valueOf(unscaled, 2);
        vector.setSafe(index, value);
        vector.setSafe(index + 1, unscaled);
        vector.setBigEndianSafe(index + 2, value.unscaledValue().toByteArray());
        for (int i = index; i < index + 3; i++) {
          assertEquals(value, vector.getObject(i));
          assertEquals(unscaled, vector.get(i).getInt(0));
        }
        index += 3;
      }
      vector.setBigEndianSafe(index, new byte[0]);
      vector.setValueCount(index + 1);
      assertNull(vector.getObject(0));
      assertEquals(new BigDecimal("0.00"), vector.getObject(index));
      vector.validateFull();
    }
  }

  @Test
  public void testInvalidWrites() {
    try (Decimal32Vector vector = new Decimal32Vector("decimal", allocator, 4, 2)) {
      vector.allocateNew();
      assertThrows(
          UnsupportedOperationException.class, () -> vector.set(0, new BigDecimal("1.234")));
      assertThrows(
          UnsupportedOperationException.class, () -> vector.set(0, new BigDecimal("100.00")));
      assertThrows(IllegalArgumentException.class, () -> vector.setBigEndian(0, new byte[5]));
      assertThrows(IllegalArgumentException.class, () -> vector.set(0, 1L + Integer.MAX_VALUE));
      assertThrows(
          IndexOutOfBoundsException.class, () -> vector.set(0, vector.getDataBuffer().slice(0, 3)));
      assertNull(vector.getObject(0));

      vector.set(0, 9999);
      assertThrows(IllegalArgumentException.class, () -> vector.set(0, Integer.MIN_VALUE - 1L));
      assertEquals(new BigDecimal("99.99"), vector.getObject(0));
      vector.set(0, 10000);
      vector.setValueCount(1);
      assertThrows(ValidateException.class, vector::validateFull);
    }
  }

  @Test
  public void testHolders() {
    try (Decimal32Vector vector = new Decimal32Vector("decimal", allocator, 9, 2)) {
      BigDecimal value = new BigDecimal("-1234567.89");
      vector.setSafe(1, value);
      vector.setValueCount(2);
      NullableDecimal32Holder nullable = new NullableDecimal32Holder();
      vector.get(1, nullable);
      assertEquals(value, new NullableDecimal32HolderReaderImpl(nullable).readBigDecimal());

      Decimal32Holder holder = new Decimal32Holder();
      holder.buffer = nullable.buffer;
      holder.start = nullable.start;
      holder.precision = nullable.precision;
      holder.scale = nullable.scale;
      assertEquals(value, new Decimal32HolderReaderImpl(holder).readBigDecimal());
      vector.get(0, nullable);
      vector.getMinorType().getNewFieldWriter(vector).write(holder);
      assertEquals(value, vector.getObject(0));
      vector.set(0, nullable);
      assertNull(vector.getObject(0));
    }
  }

  @Test
  public void testTransfer() {
    try (Decimal32Vector from = new Decimal32Vector("decimal", allocator, 9, 2)) {
      from.setSafe(1, -123);
      from.setValueCount(2);
      TransferPair split = from.getTransferPair("copy", allocator);
      TransferPair transfer = from.getTransferPair(from.getField(), allocator);
      try (ValueVector copy = split.getTo();
          ValueVector target = transfer.getTo()) {
        assertSame(from.getField().getFieldType(), copy.getField().getFieldType());
        assertSame(from.getField(), target.getField());
        split.splitAndTransfer(1, 1);
        transfer.transfer();
        assertEquals(new BigDecimal("-1.23"), copy.getObject(0));
        assertNull(target.getObject(0));
        assertEquals(copy.getObject(0), target.getObject(1));
      }
    }
  }

  @Test
  public void testUnionReader() {
    try (UnionVector union = UnionVector.empty("union", allocator)) {
      union.allocateNew();
      BigDecimal value = new BigDecimal("123.45");
      union.getWriter().writeDecimal32(value);
      union.setValueCount(1);
      assertEquals(MinorType.DECIMAL32, union.getReader().getMinorType());
      assertEquals(value, union.getReader().readBigDecimal());
    }
  }
}
