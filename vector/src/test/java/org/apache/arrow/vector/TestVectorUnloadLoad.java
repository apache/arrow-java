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

import static java.util.Arrays.asList;
import static org.apache.arrow.vector.BitVectorHelper.getValidityBufferSizeFromCount;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.Consumer;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.complex.LargeListVector;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.NonNullableStructVector;
import org.apache.arrow.vector.complex.impl.ComplexWriterImpl;
import org.apache.arrow.vector.complex.reader.FieldReader;
import org.apache.arrow.vector.complex.writer.BaseWriter.ComplexWriter;
import org.apache.arrow.vector.complex.writer.BaseWriter.ListWriter;
import org.apache.arrow.vector.complex.writer.BaseWriter.StructWriter;
import org.apache.arrow.vector.complex.writer.BigIntWriter;
import org.apache.arrow.vector.complex.writer.IntWriter;
import org.apache.arrow.vector.ipc.message.ArrowFieldNode;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.types.UnionMode;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

public class TestVectorUnloadLoad {

  private BufferAllocator allocator;

  @BeforeEach
  public void init() {
    allocator = new RootAllocator(Long.MAX_VALUE);
  }

  @AfterEach
  public void terminate() throws Exception {
    allocator.close();
  }

  @Test
  public void testNullCodec() {
    final Schema schema = new Schema(Collections.emptyList());
    try (final VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
      root.setRowCount(1);
      final VectorUnloader unloader =
          new VectorUnloader(root, /*includeNulls*/ true, /*codec*/ null, /*alignBuffers*/ true);
      unloader.getRecordBatch().close();
    }
  }

  @Test
  public void testUnloadLoad() throws IOException {
    int count = 10000;
    Schema schema;

    try (BufferAllocator originalVectorsAllocator =
            allocator.newChildAllocator("original vectors", 0, Integer.MAX_VALUE);
        NonNullableStructVector parent =
            NonNullableStructVector.empty("parent", originalVectorsAllocator)) {

      // write some data
      ComplexWriter writer = new ComplexWriterImpl("root", parent);
      StructWriter rootWriter = writer.rootAsStruct();
      IntWriter intWriter = rootWriter.integer("int");
      BigIntWriter bigIntWriter = rootWriter.bigInt("bigInt");
      for (int i = 0; i < count; i++) {
        intWriter.setPosition(i);
        intWriter.writeInt(i);
        bigIntWriter.setPosition(i);
        bigIntWriter.writeBigInt(i);
      }
      writer.setValueCount(count);

      // unload it
      FieldVector root = parent.getChild("root");
      schema = new Schema(root.getField().getChildren());
      VectorUnloader vectorUnloader = newVectorUnloader(root);
      try (ArrowRecordBatch recordBatch = vectorUnloader.getRecordBatch();
          BufferAllocator finalVectorsAllocator =
              allocator.newChildAllocator("final vectors", 0, Integer.MAX_VALUE);
          VectorSchemaRoot newRoot = VectorSchemaRoot.create(schema, finalVectorsAllocator); ) {

        // load it
        VectorLoader vectorLoader = new VectorLoader(newRoot);

        vectorLoader.load(recordBatch);

        FieldReader intReader = newRoot.getVector("int").getReader();
        FieldReader bigIntReader = newRoot.getVector("bigInt").getReader();
        for (int i = 0; i < count; i++) {
          intReader.setPosition(i);
          assertEquals(i, intReader.readInteger().intValue());
          bigIntReader.setPosition(i);
          assertEquals(i, bigIntReader.readLong().longValue());
        }
      }
    }
  }

  @Test
  public void testUnloadLoadAddPadding() throws IOException {
    int count = 10000;
    Schema schema;
    try (BufferAllocator originalVectorsAllocator =
            allocator.newChildAllocator("original vectors", 0, Integer.MAX_VALUE);
        NonNullableStructVector parent =
            NonNullableStructVector.empty("parent", originalVectorsAllocator)) {

      // write some data
      ComplexWriter writer = new ComplexWriterImpl("root", parent);
      StructWriter rootWriter = writer.rootAsStruct();
      ListWriter list = rootWriter.list("list");
      IntWriter intWriter = list.integer();
      for (int i = 0; i < count; i++) {
        list.setPosition(i);
        list.startList();
        for (int j = 0; j < i % 4 + 1; j++) {
          intWriter.writeInt(i);
        }
        list.endList();
      }
      writer.setValueCount(count);

      // unload it
      FieldVector root = parent.getChild("root");
      schema = new Schema(root.getField().getChildren());
      VectorUnloader vectorUnloader = newVectorUnloader(root);
      try (ArrowRecordBatch recordBatch = vectorUnloader.getRecordBatch();
          BufferAllocator finalVectorsAllocator =
              allocator.newChildAllocator("final vectors", 0, Integer.MAX_VALUE);
          VectorSchemaRoot newRoot = VectorSchemaRoot.create(schema, finalVectorsAllocator); ) {
        List<ArrowBuf> oldBuffers = recordBatch.getBuffers();
        List<ArrowBuf> newBuffers = new ArrayList<>();
        for (ArrowBuf oldBuffer : oldBuffers) {
          long l = oldBuffer.readableBytes();
          if (l % 64 != 0) {
            // pad
            l = l + 64 - l % 64;
          }
          ArrowBuf newBuffer = allocator.buffer(l);
          for (long i = oldBuffer.readerIndex(); i < oldBuffer.writerIndex(); i++) {
            newBuffer.setByte(i - oldBuffer.readerIndex(), oldBuffer.getByte(i));
          }
          newBuffer.readerIndex(0);
          newBuffer.writerIndex(l);
          newBuffers.add(newBuffer);
        }

        try (ArrowRecordBatch newBatch =
            new ArrowRecordBatch(recordBatch.getLength(), recordBatch.getNodes(), newBuffers); ) {
          // load it
          VectorLoader vectorLoader = new VectorLoader(newRoot);

          vectorLoader.load(newBatch);

          FieldReader reader = newRoot.getVector("list").getReader();
          for (int i = 0; i < count; i++) {
            reader.setPosition(i);
            List<Integer> expected = new ArrayList<>();
            for (int j = 0; j < i % 4 + 1; j++) {
              expected.add(i);
            }
            assertEquals(expected, reader.readObject());
          }
        }

        for (ArrowBuf newBuf : newBuffers) {
          newBuf.getReferenceManager().release();
        }
      }
    }
  }

  /**
   * The validity buffer can be empty if: - all values are defined. - all values are null.
   *
   * @throws IOException on error
   */
  @Test
  public void testLoadValidityBuffer() throws IOException {
    Schema schema =
        new Schema(
            asList(
                new Field(
                    "intDefined",
                    FieldType.nullable(new ArrowType.Int(32, true)),
                    Collections.<Field>emptyList()),
                new Field(
                    "intNull",
                    FieldType.nullable(new ArrowType.Int(32, true)),
                    Collections.<Field>emptyList())));
    int count = 10;
    ArrowBuf[] values = new ArrowBuf[4];
    for (int i = 0; i < 4; i += 2) {
      ArrowBuf buf1 = allocator.buffer(getValidityBufferSizeFromCount(count));
      ArrowBuf buf2 = allocator.buffer(count * 4); // integers
      buf1.setZero(0, buf1.capacity());
      buf2.setZero(0, buf2.capacity());
      values[i] = buf1;
      values[i + 1] = buf2;
      for (int j = 0; j < count; j++) {
        if (i == 2) {
          BitVectorHelper.unsetBit(buf1, j);
        } else {
          BitVectorHelper.setBit(buf1, j);
        }

        buf2.setInt(j * 4, j);
      }
      buf1.writerIndex((int) Math.ceil(count / 8));
      buf2.writerIndex(count * 4);
    }

    /*
     * values[0] - validity buffer for first vector
     * values[1] - data buffer for first vector
     * values[2] - validity buffer for second vector
     * values[3] - data buffer for second vector
     */

    try (ArrowRecordBatch recordBatch =
            new ArrowRecordBatch(
                count,
                asList(new ArrowFieldNode(count, 0), new ArrowFieldNode(count, count)),
                asList(values[0], values[1], values[2], values[3]));
        BufferAllocator finalVectorsAllocator =
            allocator.newChildAllocator("final vectors", 0, Integer.MAX_VALUE);
        VectorSchemaRoot newRoot = VectorSchemaRoot.create(schema, finalVectorsAllocator); ) {

      // load it
      VectorLoader vectorLoader = new VectorLoader(newRoot);

      vectorLoader.load(recordBatch);

      IntVector intDefinedVector = (IntVector) newRoot.getVector("intDefined");
      IntVector intNullVector = (IntVector) newRoot.getVector("intNull");
      for (int i = 0; i < count; i++) {
        assertFalse(intDefinedVector.isNull(i), "#" + i);
        assertEquals(i, intDefinedVector.get(i), "#" + i);
        assertTrue(intNullVector.isNull(i), "#" + i);
      }
      intDefinedVector.setSafe(count + 10, 1234);
      assertTrue(intDefinedVector.isNull(count + 1));
      // empty slots should still default to unset
      intDefinedVector.setSafe(count + 1, 789);
      assertFalse(intDefinedVector.isNull(count + 1));
      assertEquals(789, intDefinedVector.get(count + 1));
      assertTrue(intDefinedVector.isNull(count));
      assertTrue(intDefinedVector.isNull(count + 2));
      assertTrue(intDefinedVector.isNull(count + 3));
      assertTrue(intDefinedVector.isNull(count + 4));
      assertTrue(intDefinedVector.isNull(count + 5));
      assertTrue(intDefinedVector.isNull(count + 6));
      assertTrue(intDefinedVector.isNull(count + 7));
      assertTrue(intDefinedVector.isNull(count + 8));
      assertTrue(intDefinedVector.isNull(count + 9));
      assertFalse(intDefinedVector.isNull(count + 10));
      assertEquals(1234, intDefinedVector.get(count + 10));
    } finally {
      for (ArrowBuf arrowBuf : values) {
        arrowBuf.getReferenceManager().release();
      }
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {-1, 5, 1 << 27})
  public void testLoadListWithInvalidLastOffset(int lastOffset) {
    try (ListVector list = ListVector.empty("list", allocator)) {
      list.addOrGetVector(FieldType.nullable(new ArrowType.Int(32, true)));
      IntVector values = (IntVector) list.getDataVector();
      for (int i = 0; i < 4; i++) {
        values.setSafe(i, i);
      }
      list.startNewValue(0);
      list.endValue(0, 1);
      list.startNewValue(1);
      list.endValue(1, 3);
      list.setValueCount(2);

      assertLoadFails(list, offsets -> offsets.setInt(2 * ListVector.OFFSET_WIDTH, lastOffset));
    }
  }

  @ParameterizedTest
  @ValueSource(longs = {-1, 5, 1 << 27, 1L << 32})
  public void testLoadLargeListWithInvalidLastOffset(long lastOffset) {
    try (LargeListVector list = LargeListVector.empty("list", allocator)) {
      list.addOrGetVector(FieldType.nullable(new ArrowType.Int(32, true)));
      IntVector values = (IntVector) list.getDataVector();
      for (int i = 0; i < 4; i++) {
        values.setSafe(i, i);
      }
      list.startNewValue(0);
      list.endValue(0, 1);
      list.startNewValue(1);
      list.endValue(1, 3);
      list.setValueCount(2);

      assertLoadFails(
          list, offsets -> offsets.setLong(2 * LargeListVector.OFFSET_WIDTH, lastOffset));
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {-1, 1, 1 << 27})
  public void testLoadEmptyListWithInvalidOffset(int offset) {
    assertEmptyListLoadFails(
        new ArrowType.List(), ListVector.OFFSET_WIDTH, offsets -> offsets.setInt(0, offset));
  }

  @ParameterizedTest
  @ValueSource(longs = {-1, 1, 1 << 27, 1L << 32})
  public void testLoadEmptyLargeListWithInvalidOffset(long offset) {
    assertEmptyListLoadFails(
        new ArrowType.LargeList(),
        LargeListVector.OFFSET_WIDTH,
        offsets -> offsets.setLong(0, offset));
  }

  /** Loads a batch of 3 rows whose list node has length 0, first without offsets. */
  private void assertEmptyListLoadFails(
      ArrowType listType, long offsetWidth, Consumer<ArrowBuf> setOffset) {
    Field item = Field.nullable("item", new ArrowType.Int(32, true));
    Field list = new Field("list", FieldType.nullable(listType), Collections.singletonList(item));
    Schema schema = new Schema(Collections.singletonList(list));
    List<ArrowFieldNode> nodes = asList(new ArrowFieldNode(0, 0), new ArrowFieldNode(0, 0));
    try (BufferAllocator loadAllocator = allocator.newChildAllocator("load", 0, 1 << 20);
        ArrowBuf empty = allocator.getEmpty();
        ArrowBuf offsets = allocator.buffer(offsetWidth);
        VectorSchemaRoot target = VectorSchemaRoot.create(schema, loadAllocator)) {
      try (ArrowRecordBatch batch =
          new ArrowRecordBatch(3, nodes, asList(empty, empty, empty, empty))) {
        new VectorLoader(target).load(batch);
        assertEquals(3, target.getRowCount());
        assertEquals(
            0,
            ((FieldVector) target.getVector("list"))
                .getChildrenFromFields()
                .get(0)
                .getValueCount());
      }

      setOffset.accept(offsets);
      offsets.writerIndex(offsetWidth);
      try (ArrowRecordBatch batch =
          new ArrowRecordBatch(3, nodes, asList(empty, offsets, empty, empty))) {
        IllegalArgumentException e =
            assertThrows(
                IllegalArgumentException.class, () -> new VectorLoader(target).load(batch));
        assertTrue(e.getMessage().contains("last offset"), e.getMessage());
      }
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 11})
  public void testLoadListWithShortOffsetBuffer(int size) {
    assertShortOffsetBufferFails(new ArrowType.List(), size);
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 23})
  public void testLoadLargeListWithShortOffsetBuffer(int size) {
    assertShortOffsetBufferFails(new ArrowType.LargeList(), size);
  }

  /** Loads 2 lists with an offset buffer that is too small for 3 offsets. */
  private void assertShortOffsetBufferFails(ArrowType listType, int size) {
    Field item = Field.nullable("item", new ArrowType.Int(32, true));
    Field list = new Field("list", FieldType.nullable(listType), Collections.singletonList(item));
    List<ArrowFieldNode> nodes = asList(new ArrowFieldNode(2, 0), new ArrowFieldNode(0, 0));
    try (BufferAllocator loadAllocator = allocator.newChildAllocator("load", 0, 1 << 20);
        ArrowBuf empty = allocator.getEmpty();
        ArrowBuf buffer = allocator.buffer(32);
        VectorSchemaRoot target =
            VectorSchemaRoot.create(new Schema(Collections.singletonList(list)), loadAllocator)) {
      buffer.setZero(0, buffer.capacity());
      ArrowBuf offsets = buffer.slice(0, size);
      offsets.writerIndex(size);
      try (ArrowRecordBatch batch =
          new ArrowRecordBatch(2, nodes, asList(empty, offsets, empty, empty))) {
        IllegalArgumentException e =
            assertThrows(
                IllegalArgumentException.class, () -> new VectorLoader(target).load(batch));
        assertTrue(e.getMessage().contains("must hold 3 offsets"), e.getMessage());
      }
    }
  }

  /**
   * Types whose vectors would grow to the child length of {@link
   * #testLoadListWithWrongChildLength}.
   */
  private static List<Field> childFields() {
    Field value = Field.nullable("value", new ArrowType.Int(32, true));
    int[] typeIds = {0};
    return asList(
        value,
        Field.nullable("bool", new ArrowType.Bool()),
        Field.nullable("fixed", new ArrowType.FixedSizeBinary(3)),
        Field.nullable("string", new ArrowType.Utf8()),
        Field.nullable("largeString", new ArrowType.LargeUtf8()),
        Field.nullable("view", new ArrowType.Utf8View()),
        nested("list", new ArrowType.List(), value),
        nested("largeList", new ArrowType.LargeList(), value),
        nested("listView", new ArrowType.ListView(), value),
        nested("largeListView", new ArrowType.LargeListView(), value),
        nested("fixedSizeList", new ArrowType.FixedSizeList(2), value),
        nested("struct", new ArrowType.Struct(), value),
        nested("sparse", new ArrowType.Union(UnionMode.Sparse, typeIds), value),
        nested("dense", new ArrowType.Union(UnionMode.Dense, typeIds), value),
        nested(
            "nestedStruct",
            new ArrowType.Struct(),
            nested("inner", new ArrowType.FixedSizeList(2), value)));
  }

  private static Field nested(String name, ArrowType type, Field child) {
    return new Field(name, FieldType.nullable(type), Collections.singletonList(child));
  }

  /** Raises the last offset together with the lengths of the child nodes. */
  @ParameterizedTest
  @MethodSource("childFields")
  public void testLoadListWithWrongChildLength(Field child) {
    int length = 1 << 20;
    Schema schema =
        new Schema(Collections.singletonList(nested("list", new ArrowType.List(), child)));
    try (BufferAllocator loadAllocator = allocator.newChildAllocator("load", 0, 1 << 20);
        VectorSchemaRoot source = VectorSchemaRoot.create(schema, allocator);
        VectorSchemaRoot target = VectorSchemaRoot.create(schema, loadAllocator)) {
      // One list of two child values, all null
      ListVector list = (ListVector) source.getVector("list");
      list.allocateNew();
      list.startNewValue(0);
      list.getDataVector().setValueCount(2);
      list.endValue(0, 2);
      source.setRowCount(1);
      try (ArrowRecordBatch batch = new VectorUnloader(source).getRecordBatch()) {
        new VectorLoader(target).load(batch);
        assertEquals(2, ((ListVector) target.getVector("list")).getDataVector().getValueCount());

        batch.getBuffers().get(1).setInt(ListVector.OFFSET_WIDTH, length);
        List<ArrowFieldNode> nodes = new ArrayList<>(batch.getNodes());
        for (int i = 1; i < nodes.size(); i++) {
          nodes.set(i, new ArrowFieldNode(length, 0));
        }
        try (ArrowRecordBatch changed =
            new ArrowRecordBatch(
                1,
                nodes,
                batch.getBuffers(),
                batch.getBodyCompression(),
                batch.getVariadicBufferCounts(),
                false)) {
          IllegalArgumentException e =
              assertThrows(
                  IllegalArgumentException.class, () -> new VectorLoader(target).load(changed));
          assertTrue(e.getMessage().contains("must"), e.getMessage());
        }
      }
    }
  }

  /** Nested types that have a validity buffer. */
  private static List<Field> nestedFieldsWithValidity() {
    Field value = Field.nullable("value", new ArrowType.Int(32, true));
    Field entries =
        new Field(
            "entries",
            FieldType.notNullable(new ArrowType.Struct()),
            asList(Field.notNullable("key", new ArrowType.Int(32, true)), value));
    return asList(
        nested("list", new ArrowType.List(), value),
        nested("largeList", new ArrowType.LargeList(), value),
        nested("map", new ArrowType.Map(false), entries),
        nested("listView", new ArrowType.ListView(), value),
        nested("largeListView", new ArrowType.LargeListView(), value),
        nested("emptyFixedSizeList", new ArrowType.FixedSizeList(0), value),
        nested("fixedSizeList", new ArrowType.FixedSizeList(2), value),
        nested("struct", new ArrowType.Struct(), value));
  }

  /** The child has room for all its values, except in its 1-byte validity buffer. */
  @ParameterizedTest
  @MethodSource("nestedFieldsWithValidity")
  public void testLoadListWithShortChildValidityBuffer(Field child) {
    int length = 1 << 16;
    Schema schema =
        new Schema(Collections.singletonList(nested("list", new ArrowType.List(), child)));
    try (BufferAllocator loadAllocator = allocator.newChildAllocator("load", 0, 1 << 21);
        VectorSchemaRoot source = VectorSchemaRoot.create(schema, allocator);
        VectorSchemaRoot target = VectorSchemaRoot.create(schema, loadAllocator)) {
      // One list of null values
      ListVector list = (ListVector) source.getVector("list");
      list.allocateNew();
      list.startNewValue(0);
      list.getDataVector().setValueCount(length);
      list.endValue(0, length);
      source.setRowCount(1);
      try (ArrowRecordBatch batch = new VectorUnloader(source).getRecordBatch()) {
        new VectorLoader(target).load(batch);
        assertEquals(
            length, ((ListVector) target.getVector("list")).getDataVector().getValueCount());

        List<ArrowBuf> buffers = new ArrayList<>(batch.getBuffers());
        ArrowBuf validity = buffers.get(2).slice(0, 1);
        validity.writerIndex(1);
        buffers.set(2, validity);
        try (ArrowRecordBatch changed = new ArrowRecordBatch(1, batch.getNodes(), buffers)) {
          IllegalArgumentException e =
              assertThrows(
                  IllegalArgumentException.class, () -> new VectorLoader(target).load(changed));
          assertTrue(e.getMessage().contains("number of values of its child, 8,"), e.getMessage());

          // A byte holds the validity of 8 values.
          batch.getBuffers().get(1).setInt(ListVector.OFFSET_WIDTH, 8);
          new VectorLoader(target).load(changed);
          assertEquals(8, ((ListVector) target.getVector("list")).getDataVector().getValueCount());
        }
      }
    }
  }

  /** Checks that a batch with changed offsets is rejected before the child vector grows. */
  private void assertLoadFails(FieldVector list, Consumer<ArrowBuf> changeOffsets) {
    Schema schema = new Schema(Collections.singletonList(list.getField()));
    try (BufferAllocator loadAllocator = allocator.newChildAllocator("load", 0, 1 << 20);
        VectorSchemaRoot source = new VectorSchemaRoot(Collections.singletonList(list));
        ArrowRecordBatch batch = new VectorUnloader(source).getRecordBatch();
        VectorSchemaRoot target = VectorSchemaRoot.create(schema, loadAllocator)) {
      new VectorLoader(target).load(batch);
      assertEquals(list.getObject(1), target.getVector("list").getObject(1));

      changeOffsets.accept(batch.getBuffers().get(1));
      IllegalArgumentException e =
          assertThrows(IllegalArgumentException.class, () -> new VectorLoader(target).load(batch));
      assertTrue(e.getMessage().contains("last offset"), e.getMessage());
    }
  }

  @Test
  public void testUnloadLoadDuplicates() throws IOException {
    int count = 10;
    Schema schema =
        new Schema(
            asList(
                new Field(
                    "duplicate",
                    FieldType.nullable(new ArrowType.Int(32, true)),
                    Collections.<Field>emptyList()),
                new Field(
                    "duplicate",
                    FieldType.nullable(new ArrowType.Int(32, true)),
                    Collections.<Field>emptyList())));

    try (BufferAllocator originalVectorsAllocator =
        allocator.newChildAllocator("original vectors", 0, Integer.MAX_VALUE); ) {
      List<FieldVector> sources = new ArrayList<>();
      for (Field field : schema.getFields()) {
        FieldVector vector = field.createVector(originalVectorsAllocator);
        vector.allocateNew();
        sources.add(vector);
        IntVector intVector = (IntVector) vector;
        for (int i = 0; i < count; i++) {
          intVector.set(i, i);
        }
        intVector.setValueCount(count);
      }

      try (VectorSchemaRoot root = new VectorSchemaRoot(schema.getFields(), sources, count)) {
        VectorUnloader vectorUnloader = new VectorUnloader(root);
        try (ArrowRecordBatch recordBatch = vectorUnloader.getRecordBatch();
            BufferAllocator finalVectorsAllocator =
                allocator.newChildAllocator("final vectors", 0, Integer.MAX_VALUE);
            VectorSchemaRoot newRoot = VectorSchemaRoot.create(schema, finalVectorsAllocator); ) {
          // load it
          VectorLoader vectorLoader = new VectorLoader(newRoot);
          vectorLoader.load(recordBatch);

          List<FieldVector> targets = newRoot.getFieldVectors();
          assertEquals(sources.size(), targets.size());
          for (int k = 0; k < sources.size(); k++) {
            IntVector src = (IntVector) sources.get(k);
            IntVector tgt = (IntVector) targets.get(k);
            assertEquals(src.getValueCount(), tgt.getValueCount());
            for (int i = 0; i < count; i++) {
              assertEquals(src.get(i), tgt.get(i));
            }
          }
        }
      }
    }
  }

  public static VectorUnloader newVectorUnloader(FieldVector root) {
    Schema schema = new Schema(root.getField().getChildren());
    int valueCount = root.getValueCount();
    List<FieldVector> fields = root.getChildrenFromFields();
    VectorSchemaRoot vsr = new VectorSchemaRoot(schema.getFields(), fields, valueCount);
    return new VectorUnloader(vsr);
  }
}
