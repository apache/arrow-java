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
package org.apache.arrow.vector.util;

import static org.apache.arrow.vector.util.Validator.equalEnough;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.memory.util.Float16;
import org.apache.arrow.vector.Float2Vector;
import org.junit.jupiter.api.Test;

public class TestValidator {

  @Test
  public void testFloatComp() {
    assertTrue(equalEnough(912.4140000000002F, 912.414F));
    assertTrue(equalEnough(912.4140000000002D, 912.414D));
    assertTrue(equalEnough(912.414F, 912.4140000000002F));
    assertTrue(equalEnough(912.414D, 912.4140000000002D));
    assertFalse(equalEnough(912.414D, 912.4140001D));
    assertFalse(equalEnough(null, 912.414D));
    assertTrue(equalEnough((Float) null, null));
    assertTrue(equalEnough((Double) null, null));
    assertFalse(equalEnough(912.414D, null));
    assertFalse(equalEnough(Double.MAX_VALUE, Double.MIN_VALUE));
    assertFalse(equalEnough(Double.MIN_VALUE, Double.MAX_VALUE));
    assertTrue(equalEnough(Double.MAX_VALUE, Double.MAX_VALUE));
    assertTrue(equalEnough(Double.MIN_VALUE, Double.MIN_VALUE));
    assertTrue(equalEnough(Double.NEGATIVE_INFINITY, Double.NEGATIVE_INFINITY));
    assertFalse(equalEnough(Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY));
    assertTrue(equalEnough(Double.NaN, Double.NaN));
    assertFalse(equalEnough(1.0, Double.NaN));
    assertFalse(equalEnough(Float.MAX_VALUE, Float.MIN_VALUE));
    assertFalse(equalEnough(Float.MIN_VALUE, Float.MAX_VALUE));
    assertTrue(equalEnough(Float.MAX_VALUE, Float.MAX_VALUE));
    assertTrue(equalEnough(Float.MIN_VALUE, Float.MIN_VALUE));
    assertTrue(equalEnough(Float.NEGATIVE_INFINITY, Float.NEGATIVE_INFINITY));
    assertFalse(equalEnough(Float.NEGATIVE_INFINITY, Float.POSITIVE_INFINITY));
    assertTrue(equalEnough(Float.NaN, Float.NaN));
    assertFalse(equalEnough(1.0F, Float.NaN));
  }

  @Test
  public void testFloat2Comp() {
    short posZero = (short) 0x0000;
    short negZero = (short) 0x8000;
    short minSubnormal = (short) 0x0001;
    short negMinSubnormal = (short) 0x8001;
    short one = Float16.toFloat16(1.0f);
    short oneNextUlp = (short) 0x3c01;
    short maxFinite = (short) 0x7bff;
    short maxFinitePrevUlp = (short) 0x7bfe;
    short posInf = Float16.POSITIVE_INFINITY;
    short negInf = (short) 0xfc00;
    short signalingNaN = (short) 0x7c01;
    short negNaN = (short) 0xffff;

    assertTrue(equalEnough((Short) null, null));
    assertFalse(equalEnough(null, one));
    assertFalse(equalEnough(one, null));
    assertTrue(equalEnough(one, one));
    assertTrue(equalEnough(posZero, negZero));
    assertTrue(equalEnough(maxFinite, maxFinite));
    assertTrue(equalEnough(minSubnormal, minSubnormal));
    assertTrue(equalEnough(posInf, posInf));
    assertTrue(equalEnough(negInf, negInf));
    assertFalse(equalEnough(negInf, posInf));
    assertTrue(equalEnough(Float16.NaN, Float16.NaN));
    assertTrue(equalEnough(Float16.NaN, signalingNaN));
    assertTrue(equalEnough(signalingNaN, negNaN));
    assertFalse(equalEnough(one, Float16.NaN));
    assertFalse(equalEnough(Float16.NaN, one));
    assertFalse(equalEnough(one, oneNextUlp));
    assertFalse(equalEnough(maxFinite, maxFinitePrevUlp));
    assertFalse(equalEnough(posZero, minSubnormal));
    assertFalse(equalEnough(minSubnormal, negMinSubnormal));

    try (BufferAllocator allocator = new RootAllocator();
        Float2Vector left = new Float2Vector("f16", allocator);
        Float2Vector right = new Float2Vector("f16", allocator)) {
      left.allocateNew(7);
      right.allocateNew(7);

      left.setNull(0);
      right.setNull(0);
      left.set(1, posZero);
      right.set(1, negZero);
      left.set(2, minSubnormal);
      right.set(2, minSubnormal);
      left.set(3, Float16.toFloat16(-32.875f));
      right.set(3, Float16.toFloat16(-32.875f));
      left.set(4, posInf);
      right.set(4, posInf);
      left.set(5, negInf);
      right.set(5, negInf);
      left.set(6, signalingNaN);
      right.set(6, Float16.NaN);
      left.setValueCount(7);
      right.setValueCount(7);

      Validator.compareFieldVectors(left, right);

      right.set(3, Float16.toFloat16(32.875f));
      IllegalArgumentException ex =
          assertThrows(
              IllegalArgumentException.class, () -> Validator.compareFieldVectors(left, right));
      assertTrue(ex.getMessage().contains("Different values in column"), ex.getMessage());
    }
  }
}
