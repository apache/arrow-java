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
package org.apache.arrow.vector.compare;

import static org.apache.arrow.vector.testing.ValueVectorDataPopulator.setVector;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.Charset;
import java.util.Arrays;
import java.util.List;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.memory.util.Float16;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.Float2Vector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.LargeVarCharVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.ViewVarCharVector;
import org.apache.arrow.vector.ZeroVector;
import org.apache.arrow.vector.compare.util.ValueEpsilonEqualizers;
import org.apache.arrow.vector.complex.DenseUnionVector;
import org.apache.arrow.vector.complex.FixedSizeListVector;
import org.apache.arrow.vector.complex.LargeListViewVector;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.ListViewVector;
import org.apache.arrow.vector.complex.RunEndEncodedVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.complex.UnionVector;
import org.apache.arrow.vector.complex.impl.NullableStructWriter;
import org.apache.arrow.vector.complex.impl.UnionFixedSizeListWriter;
import org.apache.arrow.vector.complex.impl.UnionLargeListViewWriter;
import org.apache.arrow.vector.complex.impl.UnionListViewWriter;
import org.apache.arrow.vector.complex.impl.UnionListWriter;
import org.apache.arrow.vector.holders.NullableBigIntHolder;
import org.apache.arrow.vector.holders.NullableFloat4Holder;
import org.apache.arrow.vector.holders.NullableFloat8Holder;
import org.apache.arrow.vector.holders.NullableIntHolder;
import org.apache.arrow.vector.holders.NullableUInt4Holder;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.Types;
import org.apache.arrow.vector.types.Types.MinorType;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.ArrowType.RunEndEncoded;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

public class TestRangeEqualsVisitor {

  private BufferAllocator allocator;

  @BeforeEach
  public void init() {
    allocator = new RootAllocator(Long.MAX_VALUE);
  }

  private static final Charset utf8Charset = Charset.forName("UTF-8");
  private static final byte[] STR1 = "AAAAA1".getBytes(utf8Charset);
  private static final byte[] STR2 = "BBBBBBBBB2".getBytes(utf8Charset);
  private static final byte[] STR3 = "CCCC3".getBytes(utf8Charset);
  private static final byte[] STR4 = "12345678901234A".getBytes(utf8Charset);
  private static final byte[] STR5 = "A2345678901234ABC".getBytes(utf8Charset);
  private static final byte[] STR6 = "AB45678901234ABCD".getBytes(utf8Charset);

  @AfterEach
  public void terminate() throws Exception {
    allocator.close();
  }

  @Test
  public void testIntVectorEqualsWithNull() {
    try (final IntVector vector1 = new IntVector("int", allocator);
        final IntVector vector2 = new IntVector("int", allocator)) {

      setVector(vector1, 1, 2);
      setVector(vector2, 1, null);

      assertFalse(VectorEqualsVisitor.vectorEquals(vector1, vector2));
    }
  }

  @Test
  public void testEqualsWithTypeChange() {
    try (final IntVector vector1 = new IntVector("vector", allocator);
        final IntVector vector2 = new IntVector("vector", allocator);
        final BigIntVector vector3 = new BigIntVector("vector", allocator)) {

      setVector(vector1, 1, 2);
      setVector(vector2, 1, 2);

      RangeEqualsVisitor visitor = new RangeEqualsVisitor(vector1, vector2);
      Range range = new Range(0, 0, 2);
      assertTrue(vector1.accept(visitor, range));
      // visitor left vector changed, will reset and check type again
      assertFalse(vector3.accept(visitor, range));
    }
  }

  @Test
  public void testBaseFixedWidthVectorRangeEqual() {
    try (final IntVector vector1 = new IntVector("int", allocator);
        final IntVector vector2 = new IntVector("int", allocator)) {

      setVector(vector1, 1, 2, 3, 4, 5);
      setVector(vector2, 11, 2, 3, 4, 55);

      RangeEqualsVisitor visitor = new RangeEqualsVisitor(vector1, vector2);
      assertTrue(visitor.rangeEquals(new Range(1, 1, 3)));
    }
  }

  @Test
  public void testBaseVariableVectorRangeEquals() {
    try (final VarCharVector vector1 = new VarCharVector("varchar", allocator);
        final VarCharVector vector2 = new VarCharVector("varchar", allocator)) {

      setVector(vector1, STR1, STR2, STR3, STR2, STR1);
      setVector(vector2, STR1, STR2, STR3, STR2, STR1);

      RangeEqualsVisitor visitor = new RangeEqualsVisitor(vector1, vector2);
      assertTrue(visitor.rangeEquals(new Range(1, 1, 3)));
    }
  }

  @Test
  public void testBaseVariableViewVectorRangeEquals() {
    try (final ViewVarCharVector vector1 = new ViewVarCharVector("varchar", allocator);
        final ViewVarCharVector vector2 = new ViewVarCharVector("varchar", allocator)) {

      setVector(vector1, STR1, STR2, STR4, STR3, STR2, STR5, STR1, STR6, STR1, STR2, STR4);
      setVector(vector2, STR1, STR2, STR4, STR3, STR2, STR5, STR1, STR6, STR1, STR2, STR4);

      RangeEqualsVisitor visitor = new RangeEqualsVisitor(vector1, vector2);
      // inclusion of long string in the middle
      assertTrue(visitor.rangeEquals(new Range(1, 1, 3)));
      assertFalse(visitor.rangeEquals(new Range(0, 1, 4)));
      // inclusion of long string at the start
      assertTrue(visitor.rangeEquals(new Range(2, 2, 4)));
      assertFalse(visitor.rangeEquals(new Range(2, 5, 4)));
      // inclusion of long string at the end
      assertTrue(visitor.rangeEquals(new Range(4, 4, 4)));
      // unequal range
      assertTrue(visitor.rangeEquals(new Range(8, 0, 3)));
      assertFalse(visitor.rangeEquals(new Range(4, 5, 3)));

      // checking the same ranges when nulls are set

      vector1.setNull(1);
      vector2.setNull(1);

      vector1.setNull(3);
      vector2.setNull(3);

      vector1.setNull(5);
      vector2.setNull(5);

      vector1.setNull(9);
      vector2.setNull(9);

      // inclusion of long string in the middle
      assertTrue(visitor.rangeEquals(new Range(1, 1, 3)));
      assertFalse(visitor.rangeEquals(new Range(0, 1, 4)));
      // inclusion of long string at the start
      assertTrue(visitor.rangeEquals(new Range(2, 2, 4)));
      assertFalse(visitor.rangeEquals(new Range(2, 5, 4)));
      // inclusion of long string at the end
      assertTrue(visitor.rangeEquals(new Range(4, 4, 4)));
      // unequal range
      assertTrue(visitor.rangeEquals(new Range(8, 0, 3)));
      assertFalse(visitor.rangeEquals(new Range(4, 5, 3)));
    }
  }

  @Test
  public void testListVectorWithDifferentChild() {
    try (final ListVector vector1 = ListVector.empty("list", allocator);
        final ListVector vector2 = ListVector.empty("list", allocator); ) {

      vector1.allocateNew();
      vector1.initializeChildrenFromFields(
          Arrays.asList(Field.nullable("child", new ArrowType.Int(32, true))));

      vector2.allocateNew();
      vector2.initializeChildrenFromFields(
          Arrays.asList(Field.nullable("child", new ArrowType.Int(64, true))));

      RangeEqualsVisitor visitor = new RangeEqualsVisitor(vector1, vector2);
      assertFalse(visitor.rangeEquals(new Range(0, 0, 0)));
    }
  }

  @Test
  public void testListViewVectorWithDifferentChild() {
    try (final ListViewVector vector1 = ListViewVector.empty("listview", allocator);
        final ListViewVector vector2 = ListViewVector.empty("listview", allocator); ) {

      vector1.allocateNew();
      vector1.initializeChildrenFromFields(
          Arrays.asList(Field.nullable("child", new ArrowType.Int(32, true))));

      vector2.allocateNew();
      vector2.initializeChildrenFromFields(
          Arrays.asList(Field.nullable("child", new ArrowType.Int(64, true))));

      RangeEqualsVisitor visitor = new RangeEqualsVisitor(vector1, vector2);
      assertFalse(visitor.rangeEquals(new Range(0, 0, 0)));
    }
  }

  @Test
  public void testLargeListViewVectorWithDifferentChild() {
    try (final LargeListViewVector vector1 = LargeListViewVector.empty("largelistview", allocator);
        final LargeListViewVector vector2 =
            LargeListViewVector.empty("largelistview", allocator); ) {

      vector1.allocateNew();
      vector1.initializeChildrenFromFields(
          Arrays.asList(Field.nullable("child", new ArrowType.Int(32, true))));

      vector2.allocateNew();
      vector2.initializeChildrenFromFields(
          Arrays.asList(Field.nullable("child", new ArrowType.Int(64, true))));

      RangeEqualsVisitor visitor = new RangeEqualsVisitor(vector1, vector2);
      assertFalse(visitor.rangeEquals(new Range(0, 0, 0)));
    }
  }

  @Test
  public void testListVectorRangeEquals() {
    try (final ListVector vector1 = ListVector.empty("list", allocator);
        final ListVector vector2 = ListVector.empty("list", allocator); ) {

      UnionListWriter writer1 = vector1.getWriter();
      writer1.allocate();

      // set some values
      writeListVector(writer1, new int[] {1, 2});
      writeListVector(writer1, new int[] {3, 4});
      writeListVector(writer1, new int[] {5, 6});
      writeListVector(writer1, new int[] {7, 8});
      writeListVector(writer1, new int[] {9, 10});
      writer1.setValueCount(5);

      UnionListWriter writer2 = vector2.getWriter();
      writer2.allocate();

      // set some values
      writeListVector(writer2, new int[] {0, 0});
      writeListVector(writer2, new int[] {3, 4});
      writeListVector(writer2, new int[] {5, 6});
      writeListVector(writer2, new int[] {7, 8});
      writeListVector(writer2, new int[] {0, 0});
      writer2.setValueCount(5);

      RangeEqualsVisitor visitor = new RangeEqualsVisitor(vector1, vector2);
      assertTrue(visitor.rangeEquals(new Range(1, 1, 3)));
    }
  }

  @Test
  public void testListViewVectorRangeEquals() {
    try (final ListViewVector vector1 = ListViewVector.empty("listview", allocator);
        final ListViewVector vector2 = ListViewVector.empty("listview", allocator); ) {

      UnionListViewWriter writer1 = vector1.getWriter();
      writer1.allocate();

      // set some values
      writeListViewVector(writer1, new int[] {1, 2});
      writeListViewVector(writer1, new int[] {3, 4});
      writeListViewVector(writer1, new int[] {5, 6});
      writeListViewVector(writer1, new int[] {7, 8});
      writeListViewVector(writer1, new int[] {9, 10});
      writer1.setValueCount(5);

      UnionListViewWriter writer2 = vector2.getWriter();
      writer2.allocate();

      // set some values
      writeListViewVector(writer2, new int[] {0, 0});
      writeListViewVector(writer2, new int[] {3, 4});
      writeListViewVector(writer2, new int[] {5, 6});
      writeListViewVector(writer2, new int[] {7, 8});
      writeListViewVector(writer2, new int[] {0, 0});
      writer2.setValueCount(5);

      RangeEqualsVisitor visitor = new RangeEqualsVisitor(vector1, vector2);
      assertTrue(visitor.rangeEquals(new Range(1, 1, 3)));
    }
  }

  @Test
  public void testLargeListViewVectorRangeEquals() {
    try (final LargeListViewVector vector1 = LargeListViewVector.empty("largelistview", allocator);
        final LargeListViewVector vector2 =
            LargeListViewVector.empty("largelistview", allocator); ) {

      UnionLargeListViewWriter writer1 = vector1.getWriter();
      writer1.allocate();

      // set some values
      writeLargeListViewVector(writer1, new int[] {1, 2});
      writeLargeListViewVector(writer1, new int[] {3, 4});
      writeLargeListViewVector(writer1, new int[] {5, 6});
      writeLargeListViewVector(writer1, new int[] {7, 8});
      writeLargeListViewVector(writer1, new int[] {9, 10});
      writer1.setValueCount(5);

      UnionLargeListViewWriter writer2 = vector2.getWriter();
      writer2.allocate();

      // set some values
      writeLargeListViewVector(writer2, new int[] {0, 0});
      writeLargeListViewVector(writer2, new int[] {3, 4});
      writeLargeListViewVector(writer2, new int[] {5, 6});
      writeLargeListViewVector(writer2, new int[] {7, 8});
      writeLargeListViewVector(writer2, new int[] {0, 0});
      writer2.setValueCount(5);

      RangeEqualsVisitor visitor = new RangeEqualsVisitor(vector1, vector2);
      assertTrue(visitor.rangeEquals(new Range(1, 1, 3)));
    }
  }

  @Test
  public void testBitVectorRangeEquals() {
    try (final BitVector vector1 = new BitVector("v1", allocator);
        final BitVector vector2 = new BitVector("v2", allocator); ) {

      boolean[] v1 = new boolean[] {true, false, true, true, true};
      boolean[] v2 = new boolean[] {false, true, true, true, false};
      vector1.setValueCount(5);
      for (int i = 0; i < 5; i++) {
        vector1.set(i, v1[i] ? 1 : 0);
      }
      vector2.setValueCount(5);
      for (int i = 0; i < 5; i++) {
        vector2.set(i, v2[i] ? 1 : 0);
      }

      RangeEqualsVisitor visitor = new RangeEqualsVisitor(vector1, vector2);
      assertTrue(visitor.compareBaseFixedWidthVectors(new Range(1, 0, 4)));
      assertFalse(visitor.compareBaseFixedWidthVectors(new Range(0, 0, 5)));
    }
  }

  @Test
  public void testFixedSizeListVectorRangeEquals() {
    try (final FixedSizeListVector vector1 = FixedSizeListVector.empty("list", 2, allocator);
        final FixedSizeListVector vector2 = FixedSizeListVector.empty("list", 2, allocator); ) {

      UnionFixedSizeListWriter writer1 = vector1.getWriter();
      writer1.allocate();

      // set some values
      writeFixedSizeListVector(writer1, new int[] {1, 2});
      writeFixedSizeListVector(writer1, new int[] {3, 4});
      writeFixedSizeListVector(writer1, new int[] {5, 6});
      writeFixedSizeListVector(writer1, new int[] {7, 8});
      writeFixedSizeListVector(writer1, new int[] {9, 10});
      writer1.setValueCount(5);

      UnionFixedSizeListWriter writer2 = vector2.getWriter();
      writer2.allocate();

      // set some values
      writeFixedSizeListVector(writer2, new int[] {0, 0});
      writeFixedSizeListVector(writer2, new int[] {3, 4});
      writeFixedSizeListVector(writer2, new int[] {5, 6});
      writeFixedSizeListVector(writer2, new int[] {7, 8});
      writeFixedSizeListVector(writer2, new int[] {0, 0});
      writer2.setValueCount(5);

      RangeEqualsVisitor visitor = new RangeEqualsVisitor(vector1, vector2);
      assertTrue(visitor.rangeEquals(new Range(1, 1, 3)));
      assertFalse(visitor.rangeEquals(new Range(0, 0, 5)));
    }
  }

  @Test
  public void testLargeVariableWidthVectorRangeEquals() {
    try (final LargeVarCharVector vector1 = new LargeVarCharVector("vector1", allocator);
        final LargeVarCharVector vector2 = new LargeVarCharVector("vector2", allocator)) {
      setVector(vector1, "aaa", "bbb", "ccc", null, "ddd");
      setVector(vector2, "ccc", "aaa", "bbb", null, "ddd");

      RangeEqualsVisitor visitor =
          new RangeEqualsVisitor(
              vector1,
              vector2,
              (v1, v2) ->
                  new TypeEqualsVisitor(v2, /*check name*/ false, /*check metadata*/ false)
                      .equals(v1));

      assertFalse(
          visitor.rangeEquals(new Range(/*left start*/ 0, /*right start*/ 0, /*length*/ 1)));
      assertTrue(visitor.rangeEquals(new Range(/*left start*/ 0, /*right start*/ 1, /*length*/ 1)));
      assertFalse(
          visitor.rangeEquals(new Range(/*left start*/ 0, /*right start*/ 0, /*length*/ 3)));
      assertTrue(visitor.rangeEquals(new Range(/*left start*/ 0, /*right start*/ 1, /*length*/ 2)));
      assertTrue(visitor.rangeEquals(new Range(/*left start*/ 3, /*right start*/ 3, /*length*/ 1)));
      assertTrue(visitor.rangeEquals(new Range(/*left start*/ 3, /*right start*/ 3, /*length*/ 2)));
      assertFalse(
          visitor.rangeEquals(new Range(/*left start*/ 2, /*right start*/ 2, /*length*/ 2)));
    }
  }

  @Test
  public void testStructVectorRangeEquals() {
    try (final StructVector vector1 = StructVector.empty("struct", allocator);
        final StructVector vector2 = StructVector.empty("struct", allocator); ) {
      vector1.addOrGet("f0", FieldType.nullable(new ArrowType.Int(32, true)), IntVector.class);
      vector1.addOrGet("f1", FieldType.nullable(new ArrowType.Int(64, true)), BigIntVector.class);
      vector2.addOrGet("f0", FieldType.nullable(new ArrowType.Int(32, true)), IntVector.class);
      vector2.addOrGet("f1", FieldType.nullable(new ArrowType.Int(64, true)), BigIntVector.class);

      NullableStructWriter writer1 = vector1.getWriter();
      writer1.allocate();

      writeStructVector(writer1, 0, 0L);
      writeStructVector(writer1, 1, 10L);
      writeStructVector(writer1, 2, 20L);
      writeStructVector(writer1, 3, 30L);
      writeStructVector(writer1, 4, 40L);
      writeStructVector(writer1, 5, 50L);
      writer1.setValueCount(6);

      NullableStructWriter writer2 = vector2.getWriter();
      writer2.allocate();

      writeStructVector(writer2, 0, 0L);
      writeStructVector(writer2, 2, 20L);
      writeStructVector(writer2, 3, 30L);
      writeStructVector(writer2, 4, 40L);
      writeStructVector(writer2, 0, 0L);
      writer2.setValueCount(5);

      RangeEqualsVisitor visitor = new RangeEqualsVisitor(vector1, vector2);
      assertTrue(visitor.rangeEquals(new Range(2, 1, 3)));

      // different nullability but same values
      vector1.setNull(3);
      assertFalse(visitor.rangeEquals(new Range(2, 1, 3)));
      // both null and same values
      vector2.setNull(2);
      assertTrue(visitor.rangeEquals(new Range(2, 1, 3)));
      // both not null but different values
      assertFalse(visitor.rangeEquals(new Range(2, 1, 4)));
      // both null but different values
      vector1.setNull(5);
      vector2.setNull(4);
      assertTrue(visitor.rangeEquals(new Range(2, 1, 4)));
    }
  }

  @Test
  public void testUnionVectorRangeEquals() {
    try (final UnionVector vector1 =
            new UnionVector("union", allocator, /* field type */ null, /* call-back */ null);
        final UnionVector vector2 =
            new UnionVector("union", allocator, /* field type */ null, /* call-back */ null); ) {

      final NullableUInt4Holder uInt4Holder = new NullableUInt4Holder();
      uInt4Holder.value = 10;
      uInt4Holder.isSet = 1;

      final NullableIntHolder intHolder = new NullableIntHolder();
      uInt4Holder.value = 20;
      uInt4Holder.isSet = 1;

      vector1.setType(0, Types.MinorType.UINT4);
      vector1.setSafe(0, uInt4Holder);

      vector1.setType(1, Types.MinorType.INT);
      vector1.setSafe(1, intHolder);

      vector1.setType(2, Types.MinorType.INT);
      vector1.setSafe(2, intHolder);
      vector1.setValueCount(3);

      vector2.setType(0, Types.MinorType.UINT4);
      vector2.setSafe(0, uInt4Holder);

      vector2.setType(1, Types.MinorType.INT);
      vector2.setSafe(1, intHolder);

      vector2.setType(2, Types.MinorType.INT);
      vector2.setSafe(2, intHolder);
      vector2.setValueCount(3);

      RangeEqualsVisitor visitor = new RangeEqualsVisitor(vector1, vector2);
      assertTrue(visitor.rangeEquals(new Range(1, 1, 2)));
    }
  }

  /**
   * Test comparing two union vectors. The two vectors are different in total, but have a range with
   * equal values.
   */
  @Test
  public void testUnionVectorSubRangeEquals() {
    try (final UnionVector vector1 = new UnionVector("union", allocator, null, null);
        final UnionVector vector2 = new UnionVector("union", allocator, null, null); ) {

      final NullableUInt4Holder uInt4Holder = new NullableUInt4Holder();
      uInt4Holder.value = 10;
      uInt4Holder.isSet = 1;

      final NullableIntHolder intHolder = new NullableIntHolder();
      intHolder.value = 20;
      intHolder.isSet = 1;

      vector1.setType(0, Types.MinorType.UINT4);
      vector1.setSafe(0, uInt4Holder);

      vector1.setType(1, Types.MinorType.INT);
      vector1.setSafe(1, intHolder);

      vector1.setType(2, Types.MinorType.INT);
      vector1.setSafe(2, intHolder);

      vector1.setType(3, Types.MinorType.INT);
      vector1.setSafe(3, intHolder);

      vector1.setValueCount(4);

      vector2.setType(0, Types.MinorType.UINT4);
      vector2.setSafe(0, uInt4Holder);

      vector2.setType(1, Types.MinorType.INT);
      vector2.setSafe(1, intHolder);

      vector2.setType(2, Types.MinorType.INT);
      vector2.setSafe(2, intHolder);

      vector2.setType(3, Types.MinorType.UINT4);
      vector2.setSafe(3, uInt4Holder);

      vector2.setValueCount(4);

      RangeEqualsVisitor visitor = new RangeEqualsVisitor(vector1, vector2);
      assertFalse(visitor.rangeEquals(new Range(0, 0, 4)));
      assertTrue(visitor.rangeEquals(new Range(1, 1, 2)));
    }
  }

  @Test
  public void testDenseUnionVectorEquals() {
    final NullableIntHolder intHolder = new NullableIntHolder();
    intHolder.isSet = 1;
    intHolder.value = 100;

    final NullableBigIntHolder bigIntHolder = new NullableBigIntHolder();
    bigIntHolder.isSet = 1;
    bigIntHolder.value = 200L;

    final NullableFloat4Holder float4Holder = new NullableFloat4Holder();
    float4Holder.isSet = 1;
    float4Holder.value = 400F;

    final NullableFloat8Holder float8Holder = new NullableFloat8Holder();
    float8Holder.isSet = 1;
    float8Holder.value = 800D;

    try (DenseUnionVector vector1 = new DenseUnionVector("vector1", allocator, null, null);
        DenseUnionVector vector2 = new DenseUnionVector("vector2", allocator, null, null)) {
      vector1.allocateNew();
      vector2.allocateNew();

      // populate vector1: {100, 200L, null, 400F, 800D}
      byte intTypeId =
          vector1.registerNewTypeId(Field.nullable("int", Types.MinorType.INT.getType()));
      byte longTypeId =
          vector1.registerNewTypeId(Field.nullable("long", Types.MinorType.BIGINT.getType()));
      byte floatTypeId =
          vector1.registerNewTypeId(Field.nullable("float", Types.MinorType.FLOAT4.getType()));
      byte doubleTypeId =
          vector1.registerNewTypeId(Field.nullable("double", Types.MinorType.FLOAT8.getType()));

      vector1.setTypeId(0, intTypeId);
      vector1.setSafe(0, intHolder);

      vector1.setTypeId(1, longTypeId);
      vector1.setSafe(1, bigIntHolder);

      vector1.setTypeId(3, floatTypeId);
      vector1.setSafe(3, float4Holder);

      vector1.setTypeId(4, doubleTypeId);
      vector1.setSafe(4, float8Holder);

      vector1.setValueCount(5);

      // populate vector2: {400F, null, 200L, null, 400F, 800D, 100}
      intTypeId = vector2.registerNewTypeId(Field.nullable("int", Types.MinorType.INT.getType()));
      longTypeId =
          vector2.registerNewTypeId(Field.nullable("long", Types.MinorType.BIGINT.getType()));
      floatTypeId =
          vector2.registerNewTypeId(Field.nullable("float", Types.MinorType.FLOAT4.getType()));
      doubleTypeId =
          vector2.registerNewTypeId(Field.nullable("double", Types.MinorType.FLOAT8.getType()));

      vector2.setTypeId(0, floatTypeId);
      vector2.setSafe(0, float4Holder);

      vector2.setTypeId(2, longTypeId);
      vector2.setSafe(2, bigIntHolder);

      vector2.setTypeId(4, floatTypeId);
      vector2.setSafe(4, float4Holder);

      vector2.setTypeId(5, doubleTypeId);
      vector2.setSafe(5, float8Holder);

      vector2.setTypeId(6, intTypeId);
      vector2.setSafe(6, intHolder);

      vector2.setValueCount(7);

      // compare ranges
      TypeEqualsVisitor typeVisitor =
          new TypeEqualsVisitor(vector2, /* check name */ false, /* check meta data */ true);
      RangeEqualsVisitor equalsVisitor =
          new RangeEqualsVisitor(vector1, vector2, (left, right) -> typeVisitor.equals(left));

      // different ranges {100, 200L} != {400F, null}
      assertFalse(equalsVisitor.rangeEquals(new Range(0, 0, 2)));

      // different ranges without null {100, 200L} != {400F, null}
      assertFalse(equalsVisitor.rangeEquals(new Range(3, 5, 2)));

      // equal ranges {200L, null, 400F, 800D}
      assertTrue(equalsVisitor.rangeEquals(new Range(1, 2, 4)));

      // equal ranges without null {400F, 800D}
      assertTrue(equalsVisitor.rangeEquals(new Range(3, 4, 2)));

      // equal ranges with only null {null}
      assertTrue(equalsVisitor.rangeEquals(new Range(2, 3, 1)));

      // equal ranges with single element {100}
      assertTrue(equalsVisitor.rangeEquals(new Range(0, 6, 1)));

      // different ranges with single element {100} != {200L}
      assertFalse(equalsVisitor.rangeEquals(new Range(0, 2, 1)));
    }
  }

  @Disabled
  @Test
  public void testEqualsWithOutTypeCheck() {
    try (final IntVector intVector = new IntVector("int", allocator);
        final ZeroVector zeroVector = new ZeroVector("zero")) {

      assertTrue(VectorEqualsVisitor.vectorEquals(intVector, zeroVector, null));
      assertTrue(VectorEqualsVisitor.vectorEquals(zeroVector, intVector, null));
    }
  }

  @Test
  public void testFloat2ApproxEquals() {
    try (final Float2Vector vector1 = new Float2Vector("float2", allocator);
        final Float2Vector vector2 = new Float2Vector("float2", allocator);
        final Float2Vector vector3 = new Float2Vector("float2", allocator);
        final Float2Vector offsetVector = new Float2Vector("float2", allocator);
        final Float4Vector float4Vector = new Float4Vector("float2", allocator)) {

      // 1 ULP in float16: 2^-10 (~0.000977) at 1.0, 2^-9 (~0.001953) at 2.0.
      vector1.allocateNew(3);
      vector1.set(0, Float16.toFloat16(1.0f));
      vector1.set(1, Float16.toFloat16(2.0f));
      vector1.setNull(2);
      vector1.setValueCount(3);

      vector2.allocateNew(3);
      vector2.set(0, (short) (Float16.toFloat16(1.0f) + 1));
      vector2.set(1, (short) (Float16.toFloat16(2.0f) + 1));
      vector2.setNull(2);
      vector2.setValueCount(3);

      offsetVector.allocateNew(4);
      offsetVector.set(0, Float16.toFloat16(9.0f));
      offsetVector.set(1, (short) (Float16.toFloat16(1.0f) + 1));
      offsetVector.set(2, (short) (Float16.toFloat16(2.0f) + 1));
      offsetVector.setNull(3);
      offsetVector.setValueCount(4);

      setVector(vector3, 1.5f, 2.5f, null);
      setVector(float4Vector, 1.0f, 2.0f, null);

      Range range = new Range(0, 0, vector1.getValueCount());

      assertTrue(new RangeEqualsVisitor(vector1, vector1).rangeEquals(range));
      assertFalse(new RangeEqualsVisitor(vector1, vector2).rangeEquals(range));

      assertTrue(new ApproxEqualsVisitor(vector1, vector2, 0.002f, 0.002).rangeEquals(range));
      assertTrue(
          new ApproxEqualsVisitor(vector1, vector2, 1.0f / 512, 1.0 / 512).rangeEquals(range));
      assertFalse(new ApproxEqualsVisitor(vector1, vector2, 0.001f, 0.002).rangeEquals(range));
      assertFalse(new ApproxEqualsVisitor(vector1, vector3, 0.002f, 0.002).rangeEquals(range));

      assertTrue(
          new ApproxEqualsVisitor(vector1, offsetVector, 0.002f, 0.002)
              .rangeEquals(new Range(0, 1, 3)));
      assertTrue(
          new ApproxEqualsVisitor(offsetVector, vector1, 0.002f, 0.002)
              .rangeEquals(new Range(1, 0, 3)));
      assertFalse(
          new ApproxEqualsVisitor(vector1, offsetVector, 0.002f, 0.002)
              .rangeEquals(new Range(1, 0, 2)));

      assertTrue(
          new ApproxEqualsVisitor(vector1, vector2, 0.002f, 1.0E-6f, 1.0E-6).rangeEquals(range));
      assertFalse(
          new ApproxEqualsVisitor(vector1, vector2, 0.001f, 0.01f, 0.01).rangeEquals(range));

      assertFalse(new ApproxEqualsVisitor(vector1, float4Vector, 1.0f, 1.0).rangeEquals(range));
    }
  }

  @Test
  public void testFloat2ApproxEqualsEqualizerConstructorDefaults() {
    try (final Float2Vector left = new Float2Vector("float2", allocator);
        final Float2Vector right = new Float2Vector("float2", allocator)) {

      // Row 0: 1.0 vs 1.0 + 2^-10 (~9.77e-4, within 0.01f but exceeding DEFAULT_FLOAT_EPSILON).
      // Row 1: 0.0 vs 2^-24 (~5.96e-8, within DEFAULT_FLOAT_EPSILON).
      left.allocateNew(2);
      left.set(0, Float16.toFloat16(1.0f));
      left.set(1, (short) 0x0000);
      left.setValueCount(2);

      right.allocateNew(2);
      right.set(0, (short) (Float16.toFloat16(1.0f) + 1));
      right.set(1, (short) 0x0001);
      right.setValueCount(2);

      Range oneUlpRange = new Range(0, 0, 1);
      Range subnormalRange = new Range(1, 1, 1);

      assertTrue(new ApproxEqualsVisitor(left, right, 0.01f, 0.01).rangeEquals(oneUlpRange));
      assertFalse(
          new ApproxEqualsVisitor(
                  left,
                  right,
                  new ValueEpsilonEqualizers.Float4EpsilonEqualizer(0.01f),
                  new ValueEpsilonEqualizers.Float8EpsilonEqualizer(0.01))
              .rangeEquals(oneUlpRange));
      assertFalse(
          new ApproxEqualsVisitor(
                  left,
                  right,
                  new ValueEpsilonEqualizers.Float4EpsilonEqualizer(0.01f),
                  new ValueEpsilonEqualizers.Float8EpsilonEqualizer(0.01),
                  RangeEqualsVisitor.DEFAULT_TYPE_COMPARATOR)
              .rangeEquals(oneUlpRange));
      assertTrue(
          new ApproxEqualsVisitor(
                  left,
                  right,
                  new ValueEpsilonEqualizers.Float2EpsilonEqualizer(0.01f),
                  new ValueEpsilonEqualizers.Float4EpsilonEqualizer(0.01f),
                  new ValueEpsilonEqualizers.Float8EpsilonEqualizer(0.01))
              .rangeEquals(oneUlpRange));

      assertTrue(
          new ApproxEqualsVisitor(
                  left,
                  right,
                  new ValueEpsilonEqualizers.Float4EpsilonEqualizer(0.0f),
                  new ValueEpsilonEqualizers.Float8EpsilonEqualizer(0.0))
              .rangeEquals(subnormalRange));
      assertTrue(
          new ApproxEqualsVisitor(
                  left,
                  right,
                  new ValueEpsilonEqualizers.Float4EpsilonEqualizer(0.0f),
                  new ValueEpsilonEqualizers.Float8EpsilonEqualizer(0.0),
                  RangeEqualsVisitor.DEFAULT_TYPE_COMPARATOR)
              .rangeEquals(subnormalRange));
    }
  }

  @Test
  public void testFloat2ApproxEqualsSpecialValues() {
    final short posZero = 0x0000;
    final short negZero = (short) 0x8000;
    final short minSubnormal = 0x0001; // 2^-24 (~5.96e-8)
    final short negMinSubnormal = (short) 0x8001; // -2^-24
    final short largerSubnormal = 0x0020; // 32 * 2^-24 (~1.91e-6)
    final short maxFinite = 0x7bff; // 65504.0
    final short posInf = Float16.POSITIVE_INFINITY;
    final short negInf = (short) 0xfc00;
    final short qNaN = Float16.NaN;
    final short sNaN = 0x7c01;
    final short negNaN = (short) 0xfe00;

    try (final Float2Vector left = new Float2Vector("float2", allocator);
        final Float2Vector right = new Float2Vector("float2", allocator)) {

      left.allocateNew(7);
      left.set(0, posZero);
      left.set(1, qNaN);
      left.set(2, sNaN);
      left.set(3, posInf);
      left.set(4, negInf);
      left.set(5, posZero);
      left.setNull(6);
      left.setValueCount(7);

      right.allocateNew(7);
      right.set(0, negZero);
      right.set(1, sNaN);
      right.set(2, negNaN);
      right.set(3, posInf);
      right.set(4, negInf);
      right.set(5, minSubnormal);
      right.setNull(6);
      right.setValueCount(7);

      Range fullRange = new Range(0, 0, left.getValueCount());
      assertFalse(new RangeEqualsVisitor(left, right).rangeEquals(fullRange));
      assertTrue(new ApproxEqualsVisitor(left, right).rangeEquals(fullRange));
      assertTrue(new ApproxEqualsVisitor(left, right, 0.0f, 0.0).rangeEquals(new Range(0, 0, 1)));
      assertTrue(
          new ApproxEqualsVisitor(
                  left,
                  right,
                  new ValueEpsilonEqualizers.Float4EpsilonEqualizer(1.0E-6f),
                  new ValueEpsilonEqualizers.Float8EpsilonEqualizer(1.0E-6))
              .rangeEquals(fullRange));

      right.set(5, largerSubnormal);
      assertFalse(new ApproxEqualsVisitor(left, right).rangeEquals(new Range(5, 5, 1)));

      left.clear();
      right.clear();
      left.allocateNew(6);
      right.allocateNew(6);

      left.set(0, qNaN);
      right.set(0, Float16.toFloat16(1.0f));
      left.set(1, Float16.toFloat16(1.0f));
      right.set(1, qNaN);
      left.set(2, posInf);
      right.set(2, negInf);
      left.set(3, posInf);
      right.set(3, maxFinite);
      left.setNull(4);
      right.set(4, posZero);
      left.set(5, posZero);
      right.setNull(5);
      left.setValueCount(6);
      right.setValueCount(6);

      for (int i = 0; i < 6; i++) {
        assertFalse(new ApproxEqualsVisitor(left, right).rangeEquals(new Range(i, i, 1)));
      }

      // 65504.0 - (-2^-24) exceeds 65504.0 but would round to 65504.0f in float arithmetic.
      left.set(0, maxFinite);
      right.set(0, negMinSubnormal);
      assertFalse(
          new ApproxEqualsVisitor(left, right, 65504.0f, 65504.0).rangeEquals(new Range(0, 0, 1)));

      VectorValueEqualizer<Float2Vector> float2Eq =
          new ValueEpsilonEqualizers.Float2EpsilonEqualizer(1.0E-6f).clone();
      left.set(0, posZero);
      right.set(0, minSubnormal);
      assertTrue(float2Eq.valuesEqual(left, 0, right, 0));
      right.set(0, largerSubnormal);
      assertFalse(float2Eq.valuesEqual(left, 0, right, 0));
    }
  }

  @Test
  public void testNestedFloat2ApproxEquals() {
    try (final StructVector right = StructVector.empty("struct", allocator);
        final StructVector left1 = StructVector.empty("struct", allocator);
        final StructVector left2 = StructVector.empty("struct_other_name", allocator)) {

      FieldType float2Type =
          FieldType.nullable(new ArrowType.FloatingPoint(FloatingPointPrecision.HALF));
      FieldType float4Type =
          FieldType.nullable(new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE));

      Float2Vector rightF2 = right.addOrGet("f0", float2Type, Float2Vector.class);
      Float4Vector rightF4 = right.addOrGet("f1", float4Type, Float4Vector.class);
      Float2Vector left1F2 = left1.addOrGet("f0", float2Type, Float2Vector.class);
      Float4Vector left1F4 = left1.addOrGet("f1", float4Type, Float4Vector.class);
      Float2Vector left2F2 = left2.addOrGet("f0", float2Type, Float2Vector.class);
      Float4Vector left2F4 = left2.addOrGet("f1", float4Type, Float4Vector.class);

      right.allocateNew();
      left1.allocateNew();
      left2.allocateNew();

      rightF2.setSafe(0, Float16.toFloat16(1.0f));
      rightF2.setSafe(1, Float16.toFloat16(2.0f));
      rightF4.setSafe(0, 1.0f);
      rightF4.setSafe(1, 2.0f);
      right.setIndexDefined(0);
      right.setIndexDefined(1);
      right.setValueCount(2);

      left1F2.setSafe(0, (short) (Float16.toFloat16(1.0f) + 1));
      left1F2.setSafe(1, (short) (Float16.toFloat16(2.0f) + 1));
      left1F4.setSafe(0, 1.0f + 5.0E-7f);
      left1F4.setSafe(1, 2.0f - 5.0E-7f);
      left1.setIndexDefined(0);
      left1.setIndexDefined(1);
      left1.setValueCount(2);

      left2F2.setSafe(0, (short) (Float16.toFloat16(1.0f) + 1));
      left2F2.setSafe(1, (short) (Float16.toFloat16(2.0f) + 1));
      left2F4.setSafe(0, 1.0f + 5.0E-7f);
      left2F4.setSafe(1, 2.0f - 5.0E-7f);
      left2.setIndexDefined(0);
      left2.setIndexDefined(1);
      left2.setValueCount(2);

      Range range = new Range(0, 0, 2);

      assertTrue(new ApproxEqualsVisitor(left1, right, 0.002f, 1.0E-6f, 1.0E-6).rangeEquals(range));
      assertFalse(
          new ApproxEqualsVisitor(left1, right, 0.001f, 1.0E-6f, 1.0E-6).rangeEquals(range));
      assertFalse(
          new ApproxEqualsVisitor(left1, right, 0.002f, 1.0E-7f, 1.0E-6).rangeEquals(range));

      assertFalse(
          new ApproxEqualsVisitor(left2, right, 0.002f, 1.0E-6f, 1.0E-6).rangeEquals(range));
      assertTrue(
          new ApproxEqualsVisitor(
                  left2,
                  right,
                  new ValueEpsilonEqualizers.Float2EpsilonEqualizer(0.002f),
                  new ValueEpsilonEqualizers.Float4EpsilonEqualizer(1.0E-6f),
                  new ValueEpsilonEqualizers.Float8EpsilonEqualizer(1.0E-6),
                  (v1, v2) ->
                      new TypeEqualsVisitor(v2, /* check name */ false, /* check meta */ true)
                          .equals(v1))
              .rangeEquals(range));
    }
  }

  @Test
  public void testFloat4ApproxEquals() {
    try (final Float4Vector vector1 = new Float4Vector("float", allocator);
        final Float4Vector vector2 = new Float4Vector("float", allocator);
        final Float4Vector vector3 = new Float4Vector("float", allocator)) {

      final float epsilon = 1.0E-6f;
      setVector(vector1, 1.1f, 2.2f);
      setVector(vector2, 1.1f + epsilon / 2, 2.2f + epsilon / 2);
      setVector(vector3, 1.1f + epsilon * 2, 2.2f + epsilon * 2);

      Range range = new Range(0, 0, vector1.getValueCount());

      ApproxEqualsVisitor visitor12 = new ApproxEqualsVisitor(vector1, vector2, epsilon, epsilon);
      assertTrue(visitor12.rangeEquals(range));

      ApproxEqualsVisitor visitor13 = new ApproxEqualsVisitor(vector1, vector3, epsilon, epsilon);
      assertFalse(visitor13.rangeEquals(range));
    }
  }

  @Test
  public void testFloat8ApproxEquals() {
    try (final Float8Vector vector1 = new Float8Vector("float", allocator);
        final Float8Vector vector2 = new Float8Vector("float", allocator);
        final Float8Vector vector3 = new Float8Vector("float", allocator)) {

      final float epsilon = 1.0E-6f;
      setVector(vector1, 1.1, 2.2);
      setVector(vector2, 1.1 + epsilon / 2, 2.2 + epsilon / 2);
      setVector(vector3, 1.1 + epsilon * 2, 2.2 + epsilon * 2);

      Range range = new Range(0, 0, vector1.getValueCount());
      assertTrue(new ApproxEqualsVisitor(vector1, vector2, epsilon, epsilon).rangeEquals(range));
      assertFalse(new ApproxEqualsVisitor(vector1, vector3, epsilon, epsilon).rangeEquals(range));
    }
  }

  @Test
  public void testStructVectorApproxEquals() {
    try (final StructVector right = StructVector.empty("struct", allocator);
        final StructVector left1 = StructVector.empty("struct", allocator);
        final StructVector left2 = StructVector.empty("struct", allocator)) {
      right.addOrGet(
          "f0",
          FieldType.nullable(new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE)),
          Float4Vector.class);
      right.addOrGet(
          "f1",
          FieldType.nullable(new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)),
          Float8Vector.class);
      left1.addOrGet(
          "f0",
          FieldType.nullable(new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE)),
          Float4Vector.class);
      left1.addOrGet(
          "f1",
          FieldType.nullable(new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)),
          Float8Vector.class);
      left2.addOrGet(
          "f0",
          FieldType.nullable(new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE)),
          Float4Vector.class);
      left2.addOrGet(
          "f1",
          FieldType.nullable(new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)),
          Float8Vector.class);

      final float epsilon = 1.0E-6f;

      NullableStructWriter rightWriter = right.getWriter();
      rightWriter.allocate();
      writeStructVector(rightWriter, 1.1f, 2.2);
      writeStructVector(rightWriter, 2.02f, 4.04);
      rightWriter.setValueCount(2);

      NullableStructWriter leftWriter1 = left1.getWriter();
      leftWriter1.allocate();
      writeStructVector(leftWriter1, 1.1f + epsilon / 2, 2.2 + epsilon / 2);
      writeStructVector(leftWriter1, 2.02f - epsilon / 2, 4.04 - epsilon / 2);
      leftWriter1.setValueCount(2);

      NullableStructWriter leftWriter2 = left2.getWriter();
      leftWriter2.allocate();
      writeStructVector(leftWriter2, 1.1f + epsilon * 2, 2.2 + epsilon * 2);
      writeStructVector(leftWriter2, 2.02f - epsilon * 2, 4.04 - epsilon * 2);
      leftWriter2.setValueCount(2);

      Range range = new Range(0, 0, right.getValueCount());
      assertTrue(new ApproxEqualsVisitor(left1, right, epsilon, epsilon).rangeEquals(range));
      assertFalse(new ApproxEqualsVisitor(left2, right, epsilon, epsilon).rangeEquals(range));
    }
  }

  @Test
  public void testUnionVectorApproxEquals() {
    try (final UnionVector right =
            new UnionVector("union", allocator, /* field type */ null, /* call-back */ null);
        final UnionVector left1 =
            new UnionVector("union", allocator, /* field type */ null, /* call-back */ null);
        final UnionVector left2 =
            new UnionVector("union", allocator, /* field type */ null, /* call-back */ null); ) {

      final NullableFloat4Holder float4Holder = new NullableFloat4Holder();
      float4Holder.value = 1.01f;
      float4Holder.isSet = 1;

      final NullableFloat8Holder float8Holder = new NullableFloat8Holder();
      float8Holder.value = 2.02f;
      float8Holder.isSet = 1;

      final float epsilon = 1.0E-6f;

      right.setType(0, Types.MinorType.FLOAT4);
      right.setSafe(0, float4Holder);
      right.setType(1, Types.MinorType.FLOAT8);
      right.setSafe(1, float8Holder);
      right.setValueCount(2);

      float4Holder.value += epsilon / 2;
      float8Holder.value += epsilon / 2;

      left1.setType(0, Types.MinorType.FLOAT4);
      left1.setSafe(0, float4Holder);
      left1.setType(1, Types.MinorType.FLOAT8);
      left1.setSafe(1, float8Holder);
      left1.setValueCount(2);

      float4Holder.value += epsilon * 2;
      float8Holder.value += epsilon * 2;

      left2.setType(0, Types.MinorType.FLOAT4);
      left2.setSafe(0, float4Holder);
      left2.setType(1, Types.MinorType.FLOAT8);
      left2.setSafe(1, float8Holder);
      left2.setValueCount(2);

      Range range = new Range(0, 0, right.getValueCount());
      assertTrue(new ApproxEqualsVisitor(left1, right, epsilon, epsilon).rangeEquals(range));
      assertFalse(new ApproxEqualsVisitor(left2, right, epsilon, epsilon).rangeEquals(range));
    }
  }

  @Test
  public void testDenseUnionVectorApproxEquals() {
    final NullableFloat4Holder float4Holder = new NullableFloat4Holder();
    float4Holder.isSet = 1;

    final NullableFloat8Holder float8Holder = new NullableFloat8Holder();
    float8Holder.isSet = 1;

    final float floatEpsilon = 0.02F;
    final double doubleEpsilon = 0.02;

    try (final DenseUnionVector vector1 = new DenseUnionVector("vector1", allocator, null, null);
        final DenseUnionVector vector2 = new DenseUnionVector("vector2", allocator, null, null);
        final DenseUnionVector vector3 = new DenseUnionVector("vector2", allocator, null, null)) {

      vector1.allocateNew();
      vector2.allocateNew();
      vector3.allocateNew();

      // populate vector1: {1.0f, 2.0D}
      byte floatTypeId =
          vector1.registerNewTypeId(Field.nullable("float", Types.MinorType.FLOAT4.getType()));
      byte doubleTypeId =
          vector1.registerNewTypeId(Field.nullable("double", Types.MinorType.FLOAT8.getType()));

      float4Holder.value = 1.0f;
      vector1.setTypeId(0, floatTypeId);
      vector1.setSafe(0, float4Holder);
      float8Holder.value = 2.0D;
      vector1.setTypeId(1, doubleTypeId);
      vector1.setSafe(1, float8Holder);
      vector1.setValueCount(2);

      // populate vector2: {1.01f, 2.01D}
      floatTypeId =
          vector2.registerNewTypeId(Field.nullable("float", Types.MinorType.FLOAT4.getType()));
      doubleTypeId =
          vector2.registerNewTypeId(Field.nullable("double", Types.MinorType.FLOAT8.getType()));

      float4Holder.value = 1.01f;
      vector2.setTypeId(0, floatTypeId);
      vector2.setSafe(0, float4Holder);
      float8Holder.value = 2.01D;
      vector2.setTypeId(1, doubleTypeId);
      vector2.setSafe(1, float8Holder);
      vector2.setValueCount(2);

      // populate vector3: {1.05f, 2.05D}
      floatTypeId =
          vector3.registerNewTypeId(Field.nullable("float", Types.MinorType.FLOAT4.getType()));
      doubleTypeId =
          vector3.registerNewTypeId(Field.nullable("double", Types.MinorType.FLOAT8.getType()));

      float4Holder.value = 1.05f;
      vector3.setTypeId(0, floatTypeId);
      vector3.setSafe(0, float4Holder);
      float8Holder.value = 2.05D;
      vector3.setTypeId(1, doubleTypeId);
      vector3.setSafe(1, float8Holder);
      vector3.setValueCount(2);

      // verify comparison results
      Range range = new Range(0, 0, 2);

      // compare vector1 and vector2
      ApproxEqualsVisitor approxEqualsVisitor =
          new ApproxEqualsVisitor(
              vector1,
              vector2,
              new ValueEpsilonEqualizers.Float4EpsilonEqualizer(floatEpsilon),
              new ValueEpsilonEqualizers.Float8EpsilonEqualizer(doubleEpsilon),
              (v1, v2) ->
                  new TypeEqualsVisitor(v2, /* check name */ false, /* check meta */ true)
                      .equals(v1));
      assertTrue(approxEqualsVisitor.rangeEquals(range));

      // compare vector1 and vector3
      approxEqualsVisitor =
          new ApproxEqualsVisitor(
              vector1,
              vector3,
              new ValueEpsilonEqualizers.Float4EpsilonEqualizer(floatEpsilon),
              new ValueEpsilonEqualizers.Float8EpsilonEqualizer(doubleEpsilon),
              (v1, v2) ->
                  new TypeEqualsVisitor(v2, /* check name */ false, /* check meta */ true)
                      .equals(v1));
      assertFalse(approxEqualsVisitor.rangeEquals(range));
    }
  }

  @Test
  public void testListVectorApproxEquals() {
    try (final ListVector right = ListVector.empty("list", allocator);
        final ListVector left1 = ListVector.empty("list", allocator);
        final ListVector left2 = ListVector.empty("list", allocator); ) {

      final float epsilon = 1.0E-6f;

      UnionListWriter rightWriter = right.getWriter();
      rightWriter.allocate();
      writeListVector(rightWriter, new double[] {1, 2});
      writeListVector(rightWriter, new double[] {1.01, 2.02});
      rightWriter.setValueCount(2);

      UnionListWriter leftWriter1 = left1.getWriter();
      leftWriter1.allocate();
      writeListVector(leftWriter1, new double[] {1, 2});
      writeListVector(leftWriter1, new double[] {1.01 + epsilon / 2, 2.02 - epsilon / 2});
      leftWriter1.setValueCount(2);

      UnionListWriter leftWriter2 = left2.getWriter();
      leftWriter2.allocate();
      writeListVector(leftWriter2, new double[] {1, 2});
      writeListVector(leftWriter2, new double[] {1.01 + epsilon * 2, 2.02 - epsilon * 2});
      leftWriter2.setValueCount(2);

      Range range = new Range(0, 0, right.getValueCount());
      assertTrue(new ApproxEqualsVisitor(left1, right, epsilon, epsilon).rangeEquals(range));
      assertFalse(new ApproxEqualsVisitor(left2, right, epsilon, epsilon).rangeEquals(range));
    }
  }

  @Test
  public void testListViewVectorApproxEquals() {
    try (final ListViewVector right = ListViewVector.empty("listview", allocator);
        final ListViewVector left1 = ListViewVector.empty("listview", allocator);
        final ListViewVector left2 = ListViewVector.empty("listview", allocator); ) {

      final float epsilon = 1.0E-6f;

      UnionListViewWriter rightWriter = right.getWriter();
      rightWriter.allocate();
      writeListViewVector(rightWriter, new double[] {1, 2});
      writeListViewVector(rightWriter, new double[] {1.01, 2.02});
      rightWriter.setValueCount(2);

      UnionListViewWriter leftWriter1 = left1.getWriter();
      leftWriter1.allocate();
      writeListViewVector(leftWriter1, new double[] {1, 2});
      writeListViewVector(leftWriter1, new double[] {1.01 + epsilon / 2, 2.02 - epsilon / 2});
      leftWriter1.setValueCount(2);

      UnionListViewWriter leftWriter2 = left2.getWriter();
      leftWriter2.allocate();
      writeListViewVector(leftWriter2, new double[] {1, 2});
      writeListViewVector(leftWriter2, new double[] {1.01 + epsilon * 2, 2.02 - epsilon * 2});
      leftWriter2.setValueCount(2);

      Range range = new Range(0, 0, right.getValueCount());
      assertTrue(new ApproxEqualsVisitor(left1, right, epsilon, epsilon).rangeEquals(range));
      assertFalse(new ApproxEqualsVisitor(left2, right, epsilon, epsilon).rangeEquals(range));
    }
  }

  @Test
  public void testLargeListViewVectorApproxEquals() {
    try (final LargeListViewVector right = LargeListViewVector.empty("largelistview", allocator);
        final LargeListViewVector left1 = LargeListViewVector.empty("largelistview", allocator);
        final LargeListViewVector left2 = LargeListViewVector.empty("largelistview", allocator); ) {

      final float epsilon = 1.0E-6f;

      UnionLargeListViewWriter rightWriter = right.getWriter();
      rightWriter.allocate();
      writeLargeListViewVector(rightWriter, new double[] {1, 2});
      writeLargeListViewVector(rightWriter, new double[] {1.01, 2.02});
      rightWriter.setValueCount(2);

      UnionLargeListViewWriter leftWriter1 = left1.getWriter();
      leftWriter1.allocate();
      writeLargeListViewVector(leftWriter1, new double[] {1, 2});
      writeLargeListViewVector(leftWriter1, new double[] {1.01 + epsilon / 2, 2.02 - epsilon / 2});
      leftWriter1.setValueCount(2);

      UnionLargeListViewWriter leftWriter2 = left2.getWriter();
      leftWriter2.allocate();
      writeLargeListViewVector(leftWriter2, new double[] {1, 2});
      writeLargeListViewVector(leftWriter2, new double[] {1.01 + epsilon * 2, 2.02 - epsilon * 2});
      leftWriter2.setValueCount(2);

      Range range = new Range(0, 0, right.getValueCount());
      assertTrue(new ApproxEqualsVisitor(left1, right, epsilon, epsilon).rangeEquals(range));
      assertFalse(new ApproxEqualsVisitor(left2, right, epsilon, epsilon).rangeEquals(range));
    }
  }

  @Test
  public void testRunEndEncodedFloat8ApproxEquals() {
    try (final Float8Vector vector1 = new Float8Vector("float", allocator);
        final Float8Vector vector2 = new Float8Vector("float", allocator);
        final Float8Vector vector3 = new Float8Vector("float", allocator);
        final IntVector reeVector = new IntVector("ree", allocator)) {

      final float epsilon = 1.0E-6f;
      setVector(vector1, 1.1, 2.2);
      setVector(vector2, 1.1 + epsilon / 2, 2.2 + epsilon / 2);
      setVector(vector3, 1.1 + epsilon * 2, 2.2 + epsilon * 2);
      setVector(reeVector, 1, 3);

      ArrowType type = MinorType.FLOAT8.getType();
      final FieldType valueType = FieldType.notNullable(type);
      final FieldType runEndType = FieldType.notNullable(MinorType.INT.getType());

      final Field valueField = new Field("value", valueType, null);
      final Field runEndField = new Field("ree", runEndType, null);

      Field field =
          new Field(
              "ree_float",
              FieldType.notNullable(RunEndEncoded.INSTANCE),
              List.of(runEndField, valueField));

      try (final RunEndEncodedVector encodedVector1 =
              new RunEndEncodedVector(field, allocator, reeVector, vector1, null);
          final RunEndEncodedVector encodedVector2 =
              new RunEndEncodedVector(field, allocator, reeVector, vector2, null);
          final RunEndEncodedVector encodedVector3 =
              new RunEndEncodedVector(field, allocator, reeVector, vector3, null)) {

        encodedVector1.setValueCount(3);
        encodedVector2.setValueCount(3);
        encodedVector3.setValueCount(3);

        Range range = new Range(0, 0, encodedVector1.getValueCount());
        assertTrue(
            new ApproxEqualsVisitor(encodedVector1, encodedVector2, epsilon, epsilon)
                .rangeEquals(range));
        assertFalse(
            new ApproxEqualsVisitor(encodedVector1, encodedVector3, epsilon, epsilon)
                .rangeEquals(range));
      }
    }
  }

  private void writeStructVector(NullableStructWriter writer, int value1, long value2) {
    writer.start();
    writer.integer("f0").writeInt(value1);
    writer.bigInt("f1").writeBigInt(value2);
    writer.end();
  }

  private void writeStructVector(NullableStructWriter writer, float value1, double value2) {
    writer.start();
    writer.float4("f0").writeFloat4(value1);
    writer.float8("f1").writeFloat8(value2);
    writer.end();
  }

  private void writeListVector(UnionListWriter writer, int[] values) {
    writer.startList();
    for (int v : values) {
      writer.integer().writeInt(v);
    }
    writer.endList();
  }

  private void writeListViewVector(UnionListViewWriter writer, int[] values) {
    writer.startListView();
    for (int v : values) {
      writer.integer().writeInt(v);
    }
    writer.endListView();
  }

  private void writeLargeListViewVector(UnionLargeListViewWriter writer, int[] values) {
    writer.startListView();
    for (int v : values) {
      writer.integer().writeInt(v);
    }
    writer.endListView();
  }

  private void writeFixedSizeListVector(UnionFixedSizeListWriter writer, int[] values) {
    writer.startList();
    for (int v : values) {
      writer.integer().writeInt(v);
    }
    writer.endList();
  }

  private void writeListVector(UnionListWriter writer, double[] values) {
    writer.startList();
    for (double v : values) {
      writer.float8().writeFloat8(v);
    }
    writer.endList();
  }

  private void writeListViewVector(UnionListViewWriter writer, double[] values) {
    writer.startListView();
    for (double v : values) {
      writer.float8().writeFloat8(v);
    }
    writer.endListView();
  }

  private void writeLargeListViewVector(UnionLargeListViewWriter writer, double[] values) {
    writer.startListView();
    for (double v : values) {
      writer.float8().writeFloat8(v);
    }
    writer.endListView();
  }
}
