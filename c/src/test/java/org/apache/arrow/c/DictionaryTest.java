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
package org.apache.arrow.c;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.function.Consumer;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.util.AutoCloseables;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.ValueVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ViewVarCharVector;
import org.apache.arrow.vector.compare.VectorEqualsVisitor;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.dictionary.DictionaryEncoder;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.types.Types.MinorType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class DictionaryTest {
  private RootAllocator allocator = null;

  @BeforeEach
  public void setUp() {
    allocator = new RootAllocator(Long.MAX_VALUE);
  }

  @AfterEach
  public void tearDown() {
    allocator.close();
  }

  void roundtrip(FieldVector vector, DictionaryProvider provider, Class<?> clazz) {
    // Consumer allocates empty structures
    try (ArrowSchema consumerArrowSchema = ArrowSchema.allocateNew(allocator);
        ArrowArray consumerArrowArray = ArrowArray.allocateNew(allocator)) {

      // Producer creates structures from existing memory pointers
      try (ArrowSchema arrowSchema = ArrowSchema.wrap(consumerArrowSchema.memoryAddress());
          ArrowArray arrowArray = ArrowArray.wrap(consumerArrowArray.memoryAddress())) {
        // Producer exports vector into the C Data Interface structures
        Data.exportVector(allocator, vector, provider, arrowArray, arrowSchema);
      }

      // Consumer imports vector
      try (CDataDictionaryProvider cDictionaryProvider = new CDataDictionaryProvider();
          FieldVector imported =
              Data.importVector(
                  allocator, consumerArrowArray, consumerArrowSchema, cDictionaryProvider); ) {
        assertTrue(
            clazz.isInstance(imported),
            String.format("expected %s but was %s", clazz, imported.getClass()));
        assertTrue(
            VectorEqualsVisitor.vectorEquals(vector, imported), "vectors are not equivalent");
        for (long id : cDictionaryProvider.getDictionaryIds()) {
          ValueVector exportedDictionaryVector = provider.lookup(id).getVector();
          ValueVector importedDictionaryVector = cDictionaryProvider.lookup(id).getVector();
          assertTrue(
              VectorEqualsVisitor.vectorEquals(exportedDictionaryVector, importedDictionaryVector),
              String.format("Dictionary vectors for ID %d are not equivalent", id));
        }
      }
    }
  }

  @Test
  public void testWithDictionary() throws Exception {
    try (DictionaryProvider.MapDictionaryProvider provider =
            new DictionaryProvider.MapDictionaryProvider();
        IntVector encodedVector = createEncodedVector(provider, "bb", "bb", "cc", "aa")) {
      roundtrip(encodedVector, provider, IntVector.class);
    }
  }

  @Test
  public void testImportMultipleDictionaryFieldsIntoSameProvider() throws Exception {
    try (DictionaryProvider.MapDictionaryProvider firstProvider =
            new DictionaryProvider.MapDictionaryProvider();
        DictionaryProvider.MapDictionaryProvider secondProvider =
            new DictionaryProvider.MapDictionaryProvider();
        IntVector firstVector =
            createEncodedVector(
                firstProvider, new String[] {"first-a", "first-b"}, "first-a", "first-b");
        IntVector secondVector =
            createEncodedVector(
                secondProvider, new String[] {"second-a", "second-b"}, "second-a", "second-b");
        CDataDictionaryProvider importedDictionaries = new CDataDictionaryProvider();
        FieldVector firstImported = importVector(firstVector, firstProvider, importedDictionaries);
        FieldVector secondImported =
            importVector(secondVector, secondProvider, importedDictionaries)) {
      assertEquals(0L, firstImported.getField().getFieldType().getDictionary().getId());
      assertEquals(1L, secondImported.getField().getFieldType().getDictionary().getId());

      assertEquals(2, importedDictionaries.getDictionaryIds().size());
      try (VarCharVector firstDecoded =
              (VarCharVector)
                  DictionaryEncoder.decode(firstImported, importedDictionaries.lookup(0L));
          VarCharVector secondDecoded =
              (VarCharVector)
                  DictionaryEncoder.decode(secondImported, importedDictionaries.lookup(1L))) {
        assertEquals("first-a", new String(firstDecoded.get(0), StandardCharsets.UTF_8));
        assertEquals("second-b", new String(secondDecoded.get(1), StandardCharsets.UTF_8));
      }
    }
  }

  private FieldVector importVector(
      IntVector vector, DictionaryProvider provider, CDataDictionaryProvider importedDictionaries) {
    try (ArrowSchema schema = ArrowSchema.allocateNew(allocator);
        ArrowArray array = ArrowArray.allocateNew(allocator)) {
      Data.exportVector(allocator, vector, provider, array, schema);
      return Data.importVector(allocator, array, schema, importedDictionaries);
    }
  }

  @Test
  public void testWithDictionaryAndNonZeroOffset() throws Exception {
    try (DictionaryProvider.MapDictionaryProvider provider =
            new DictionaryProvider.MapDictionaryProvider();
        IntVector encodedVector = createEncodedVector(provider, "bb", "bb", "cc", "aa");
        ArrowSchema consumerArrowSchema = ArrowSchema.allocateNew(allocator);
        ArrowArray consumerArrowArray = ArrowArray.allocateNew(allocator)) {
      Data.exportVector(
          allocator, encodedVector, provider, consumerArrowArray, consumerArrowSchema);

      // Slicing a dictionary encoded array slices the indices, not the dictionary
      ArrowArray.Snapshot snapshot = consumerArrowArray.snapshot();
      snapshot.offset = 1;
      snapshot.length = 2;
      consumerArrowArray.save(snapshot);

      try (CDataDictionaryProvider cDictionaryProvider = new CDataDictionaryProvider();
          FieldVector imported =
              Data.importVector(
                  allocator, consumerArrowArray, consumerArrowSchema, cDictionaryProvider)) {
        IntVector indices = (IntVector) imported;
        assertEquals(2, indices.getValueCount());
        assertEquals(1, indices.get(0));
        assertEquals(2, indices.get(1));

        Dictionary importedDictionary = cDictionaryProvider.lookup(0L);
        assertEquals(3, importedDictionary.getVector().getValueCount());
        try (VarCharVector decoded =
            (VarCharVector) DictionaryEncoder.decode(imported, importedDictionary)) {
          assertEquals("bb", new String(decoded.get(0), StandardCharsets.UTF_8));
          assertEquals("cc", new String(decoded.get(1), StandardCharsets.UTF_8));
        }
      }
    }
  }

  @Test
  public void testWithDictionaryAndOffsetsPastTheFirstByte() throws Exception {
    String[] values = new String[20];
    for (int i = 0; i < values.length; i++) {
      values[i] = i % 5 == 4 ? null : new String[] {"aa", "bb", "cc"}[i % 3];
    }
    try (DictionaryProvider.MapDictionaryProvider provider =
            new DictionaryProvider.MapDictionaryProvider();
        IntVector encodedVector = createEncodedVector(provider, values)) {
      for (int offset : new int[] {8, 9, 16}) {
        try (ArrowSchema consumerArrowSchema = ArrowSchema.allocateNew(allocator);
            ArrowArray consumerArrowArray = ArrowArray.allocateNew(allocator)) {
          Data.exportVector(
              allocator, encodedVector, provider, consumerArrowArray, consumerArrowSchema);
          ArrowArray.Snapshot snapshot = consumerArrowArray.snapshot();
          snapshot.offset = offset;
          snapshot.length = values.length - offset;
          consumerArrowArray.save(snapshot);

          try (CDataDictionaryProvider cDictionaryProvider = new CDataDictionaryProvider();
              FieldVector imported =
                  Data.importVector(
                      allocator, consumerArrowArray, consumerArrowSchema, cDictionaryProvider);
              VarCharVector decoded =
                  (VarCharVector)
                      DictionaryEncoder.decode(imported, cDictionaryProvider.lookup(0L))) {
            assertEquals(values.length - offset, decoded.getValueCount());
            for (int i = 0; i < decoded.getValueCount(); i++) {
              String expected = values[offset + i];
              String actual =
                  decoded.isNull(i) ? null : new String(decoded.get(i), StandardCharsets.UTF_8);
              assertEquals(expected, actual, "offset " + offset + ", index " + i);
            }
          }
        }
      }
    }
  }

  @Test
  public void testWithDictionaryValuesWithNonZeroOffset() throws Exception {
    // The indices refer to the values of the dictionary from its offset
    String[] dictionaryValues = {"aa", "é", "日本語", "😀"};
    String[] values = {"é", "😀", null, "aa", "日本語", "日本語", "é"};
    DictionaryEncoding encoding = new DictionaryEncoding(0L, false, /* indexType= */ null);
    for (int offset : new int[] {1, 9}) {
      String[] unslicedDictionaryValues = new String[offset + dictionaryValues.length];
      for (int i = 0; i < offset; i++) {
        unslicedDictionaryValues[i] = "unused " + i;
      }
      System.arraycopy(
          dictionaryValues, 0, unslicedDictionaryValues, offset, dictionaryValues.length);
      try (DictionaryProvider.MapDictionaryProvider provider =
              new DictionaryProvider.MapDictionaryProvider();
          VarCharVector dictionaryVector = newStringVector("dict", dictionaryValues);
          VarCharVector vector = newStringVector("vector", values);
          IntVector encodedVector =
              (IntVector)
                  DictionaryEncoder.encode(vector, new Dictionary(dictionaryVector, encoding));
          ArrowSchema consumerArrowSchema = ArrowSchema.allocateNew(allocator);
          ArrowArray consumerArrowArray = ArrowArray.allocateNew(allocator)) {
        provider.put(new Dictionary(newStringVector("dict", unslicedDictionaryValues), encoding));
        Data.exportVector(
            allocator, encodedVector, provider, consumerArrowArray, consumerArrowSchema);
        ArrowArray dictionary = ArrowArray.wrap(consumerArrowArray.snapshot().dictionary);
        ArrowArray.Snapshot snapshot = dictionary.snapshot();
        snapshot.offset = offset;
        snapshot.length = dictionaryValues.length;
        dictionary.save(snapshot);

        try (CDataDictionaryProvider cDictionaryProvider = new CDataDictionaryProvider();
            FieldVector imported =
                Data.importVector(
                    allocator, consumerArrowArray, consumerArrowSchema, cDictionaryProvider);
            VarCharVector decoded =
                (VarCharVector)
                    DictionaryEncoder.decode(imported, cDictionaryProvider.lookup(0L))) {
          assertEquals(values.length, decoded.getValueCount());
          for (int i = 0; i < values.length; i++) {
            String actual =
                decoded.isNull(i) ? null : new String(decoded.get(i), StandardCharsets.UTF_8);
            assertEquals(values[i], actual, "offset " + offset + ", index " + i);
          }
        }
      }
    }
  }

  /** Registers an aa/bb/cc dictionary with {@code provider} and encodes values with it. */
  private IntVector createEncodedVector(
      DictionaryProvider.MapDictionaryProvider provider, String... values) {
    return createEncodedVector(provider, new String[] {"aa", "bb", "cc"}, values);
  }

  private IntVector createEncodedVector(
      DictionaryProvider.MapDictionaryProvider provider,
      String[] dictionaryValues,
      String... values) {
    Dictionary dictionary =
        new Dictionary(
            newStringVector("dict", dictionaryValues),
            new DictionaryEncoding(0L, false, /* indexType= */ null));
    provider.put(dictionary);
    try (VarCharVector vector = newStringVector("vector", values)) {
      return (IntVector) DictionaryEncoder.encode(vector, dictionary);
    }
  }

  private VarCharVector newStringVector(String name, String... values) {
    VarCharVector vector = new VarCharVector(name, allocator);
    vector.allocateNewSafe();
    for (int i = 0; i < values.length; i++) {
      if (values[i] == null) {
        vector.setNull(i);
      } else {
        vector.setSafe(i, values[i].getBytes(StandardCharsets.UTF_8));
      }
    }
    vector.setValueCount(values.length);
    return vector;
  }

  @Test
  public void testImportRejectsInvalidLengthWithoutReplacingDictionary() throws Exception {
    assertRejectedImportKeepsDictionary(
        arrowArray -> {
          ArrowArray.Snapshot snapshot = arrowArray.snapshot();
          snapshot.length = Integer.MAX_VALUE + 1L;
          arrowArray.save(snapshot);
        });
  }

  @Test
  public void testImportRejectsInvalidDictionaryLengthWithoutReplacingDictionary()
      throws Exception {
    assertRejectedImportKeepsDictionary(
        arrowArray -> {
          ArrowArray dictionaryArray = ArrowArray.wrap(arrowArray.snapshot().dictionary);
          ArrowArray.Snapshot snapshot = dictionaryArray.snapshot();
          snapshot.length = -1;
          dictionaryArray.save(snapshot);
        });
  }

  @Test
  public void testImportRejectsMissingBufferWithoutReplacingDictionary() throws Exception {
    assertRejectedImportKeepsDictionary(
        arrowArray -> {
          ArrowArray.Snapshot snapshot = arrowArray.snapshot();
          snapshot.n_buffers = 1;
          arrowArray.save(snapshot);
        });
  }

  /**
   * Imports a dictionary encoded batch, then checks that a second batch with a different
   * dictionary, made invalid by {@code corrupt}, is rejected without replacing the first
   * dictionary.
   */
  private void assertRejectedImportKeepsDictionary(Consumer<ArrowArray> corrupt) throws Exception {
    DictionaryProvider.MapDictionaryProvider provider =
        new DictionaryProvider.MapDictionaryProvider();
    DictionaryProvider.MapDictionaryProvider otherProvider =
        new DictionaryProvider.MapDictionaryProvider();
    VarCharVector dictVector = newVarCharVector("dict", "aa", "bb", "cc");
    VarCharVector otherDictVector = newVarCharVector("dict", "xx", "yy");
    VarCharVector vector = newVarCharVector("vector", "bb", "cc");
    VarCharVector otherVector = newVarCharVector("vector", "yy", "xx");
    Dictionary dictionary = new Dictionary(dictVector, new DictionaryEncoding(0L, false, null));
    Dictionary otherDictionary =
        new Dictionary(otherDictVector, new DictionaryEncoding(0L, false, null));
    provider.put(dictionary);
    otherProvider.put(otherDictionary);
    IntVector encoded = (IntVector) DictionaryEncoder.encode(vector, dictionary);
    IntVector otherEncoded = (IntVector) DictionaryEncoder.encode(otherVector, otherDictionary);

    try (CDataDictionaryProvider cDictionaryProvider = new CDataDictionaryProvider()) {
      FieldVector imported;
      try (ArrowSchema arrowSchema = ArrowSchema.allocateNew(allocator);
          ArrowArray arrowArray = ArrowArray.allocateNew(allocator)) {
        Data.exportVector(allocator, encoded, provider, arrowArray, arrowSchema);
        imported = Data.importVector(allocator, arrowArray, arrowSchema, cDictionaryProvider);
      }

      try {
        // Import a second, invalid batch with a different dictionary into the same vector and
        // provider
        try (ArrowSchema arrowSchema = ArrowSchema.allocateNew(allocator);
            ArrowArray arrowArray = ArrowArray.allocateNew(allocator)) {
          Data.exportVector(allocator, otherEncoded, otherProvider, arrowArray, arrowSchema);
          // Only the array is imported, so release the exported schema here
          arrowSchema.release();
          corrupt.accept(arrowArray);
          assertThrows(
              IllegalArgumentException.class,
              () -> Data.importIntoVector(allocator, arrowArray, imported, cDictionaryProvider));
        }

        assertTrue(
            VectorEqualsVisitor.vectorEquals(
                dictVector, cDictionaryProvider.lookup(0L).getVector()),
            "dictionary was modified by the rejected import");
      } finally {
        imported.close();
      }
    } finally {
      AutoCloseables.close(
          (AutoCloseable) vector, otherVector, encoded, otherEncoded, dictVector, otherDictVector);
    }
  }

  private VarCharVector newVarCharVector(String name, String... values) {
    VarCharVector vector = new VarCharVector(name, allocator);
    vector.allocateNewSafe();
    for (int i = 0; i < values.length; i++) {
      vector.setSafe(i, values[i].getBytes(StandardCharsets.UTF_8));
    }
    vector.setValueCount(values.length);
    return vector;
  }

  @Test
  public void testRoundtripMultipleBatches() throws IOException {
    try (ArrowStreamReader reader = createMultiBatchReader();
        ArrowSchema consumerArrowSchema = ArrowSchema.allocateNew(allocator)) {
      // Load first batch
      reader.loadNextBatch();
      // Producer fills consumer schema structure
      Data.exportSchema(
          allocator, reader.getVectorSchemaRoot().getSchema(), reader, consumerArrowSchema);
      // Consumer loads it as an empty vector schema root
      try (CDataDictionaryProvider consumerDictionaryProvider = new CDataDictionaryProvider();
          VectorSchemaRoot consumerRoot =
              Data.importVectorSchemaRoot(
                  allocator, consumerArrowSchema, consumerDictionaryProvider)) {
        do {
          try (ArrowArray consumerArray = ArrowArray.allocateNew(allocator)) {
            // Producer exports next data
            Data.exportVectorSchemaRoot(
                allocator, reader.getVectorSchemaRoot(), reader, consumerArray);
            // Consumer loads next data
            Data.importIntoVectorSchemaRoot(
                allocator, consumerArray, consumerRoot, consumerDictionaryProvider);

            // Roundtrip validation
            assertTrue(
                consumerRoot.equals(reader.getVectorSchemaRoot()),
                "vector schema roots are not equivalent");
            for (long id : consumerDictionaryProvider.getDictionaryIds()) {
              ValueVector exportedDictionaryVector = reader.lookup(id).getVector();
              ValueVector importedDictionaryVector =
                  consumerDictionaryProvider.lookup(id).getVector();
              assertTrue(
                  VectorEqualsVisitor.vectorEquals(
                      exportedDictionaryVector, importedDictionaryVector),
                  String.format("Dictionary vectors for ID %d are not equivalent", id));
            }
          }
        } while (reader.loadNextBatch());
      }
    }
  }

  private ArrowStreamReader createMultiBatchReader() throws IOException {
    ByteArrayOutputStream os = new ByteArrayOutputStream();
    try (final VarCharVector dictVector = new VarCharVector("dict", allocator);
        IntVector vector = new IntVector("foo", allocator)) {
      // create dictionary and provider
      DictionaryProvider.MapDictionaryProvider provider =
          new DictionaryProvider.MapDictionaryProvider();
      dictVector.allocateNewSafe();
      dictVector.setSafe(0, "aa".getBytes(StandardCharsets.UTF_8));
      dictVector.setSafe(1, "bb".getBytes(StandardCharsets.UTF_8));
      dictVector.setSafe(2, "cc".getBytes(StandardCharsets.UTF_8));
      dictVector.setSafe(3, "dd".getBytes(StandardCharsets.UTF_8));
      dictVector.setSafe(4, "ee".getBytes(StandardCharsets.UTF_8));
      dictVector.setValueCount(5);
      Dictionary dictionary =
          new Dictionary(dictVector, new DictionaryEncoding(0L, false, /* indexType= */ null));
      provider.put(dictionary);

      Schema schema = new Schema(Collections.singletonList(vector.getField()));
      try (VectorSchemaRoot root =
              new VectorSchemaRoot(
                  schema, Collections.singletonList(vector), vector.getValueCount());
          ArrowStreamWriter writer =
              new ArrowStreamWriter(root, provider, Channels.newChannel(os)); ) {

        writer.start();

        // Batch 1
        vector.setNull(0);
        vector.setSafe(1, 1);
        vector.setSafe(2, 2);
        vector.setNull(3);
        vector.setSafe(4, 1);
        vector.setValueCount(5);
        root.setRowCount(5);
        writer.writeBatch();

        // Batch 2
        vector.setNull(0);
        vector.setSafe(1, 1);
        vector.setSafe(2, 2);
        vector.setValueCount(3);
        root.setRowCount(3);
        writer.writeBatch();

        // Batch 3
        vector.setSafe(0, 0);
        vector.setSafe(1, 1);
        vector.setSafe(2, 2);
        vector.setSafe(3, 3);
        vector.setSafe(4, 4);
        vector.setValueCount(5);
        root.setRowCount(5);
        writer.writeBatch();

        writer.end();
      }
    }

    ByteArrayInputStream in = new ByteArrayInputStream(os.toByteArray());
    return new ArrowStreamReader(in, allocator);
  }

  private void createStructVector(StructVector vector) {
    final ViewVarCharVector child1 =
        vector.addOrGet(
            "f0", FieldType.nullable(MinorType.VIEWVARCHAR.getType()), ViewVarCharVector.class);
    final IntVector child2 =
        vector.addOrGet("f1", FieldType.nullable(MinorType.INT.getType()), IntVector.class);

    // Write the values to child 1
    child1.allocateNew();
    child1.set(0, "01234567890".getBytes(StandardCharsets.UTF_8));
    child1.set(1, "012345678901234567".getBytes(StandardCharsets.UTF_8));
    vector.setIndexDefined(0);

    // Write the values to child 2
    child2.allocateNew();
    child2.set(0, 10);
    child2.set(1, 11);
    vector.setIndexDefined(1);

    vector.setValueCount(2);
  }

  private void createStructVectorInline(StructVector vector) {
    final ViewVarCharVector child1 =
        vector.addOrGet(
            "f0", FieldType.nullable(MinorType.VIEWVARCHAR.getType()), ViewVarCharVector.class);
    final IntVector child2 =
        vector.addOrGet("f1", FieldType.nullable(MinorType.INT.getType()), IntVector.class);

    // Write the values to child 1
    child1.allocateNew();
    child1.set(0, "012345678".getBytes(StandardCharsets.UTF_8));
    child1.set(1, "01234".getBytes(StandardCharsets.UTF_8));
    vector.setIndexDefined(0);

    // Write the values to child 2
    child2.allocateNew();
    child2.set(0, 10);
    child2.set(1, 11);
    vector.setIndexDefined(1);

    vector.setValueCount(2);
  }

  @Test
  public void testVectorLoadUnloadOnStructVector() {
    try (final StructVector structVector1 = StructVector.empty("struct", allocator)) {
      createStructVector(structVector1);
      Field field1 = structVector1.getField();
      Schema schema = new Schema(field1.getChildren());
      StructVectorUnloader vectorUnloader = new StructVectorUnloader(structVector1);

      try (ArrowRecordBatch recordBatch = vectorUnloader.getRecordBatch();
          BufferAllocator finalVectorsAllocator =
              allocator.newChildAllocator("struct", 0, Long.MAX_VALUE); ) {
        // validating recordBatch contains an output for variadicBufferCounts
        assertFalse(recordBatch.getVariadicBufferCounts().isEmpty());
        assertEquals(1, recordBatch.getVariadicBufferCounts().size());
        assertEquals(1, recordBatch.getVariadicBufferCounts().get(0));

        StructVectorLoader vectorLoader = new StructVectorLoader(schema);
        try (StructVector structVector2 = vectorLoader.load(finalVectorsAllocator, recordBatch)) {
          // Improve this after fixing https://github.com/apache/arrow/issues/41933
          // assertTrue(VectorEqualsVisitor.vectorEquals(structVector1, structVector2), "vectors are
          // not equivalent");
          assertTrue(
              VectorEqualsVisitor.vectorEquals(
                  structVector1.getChild("f0"), structVector2.getChild("f0")),
              "vectors are not equivalent");
          assertTrue(
              VectorEqualsVisitor.vectorEquals(
                  structVector1.getChild("f1"), structVector2.getChild("f1")),
              "vectors are not equivalent");
        }
      }
    }
  }

  @Test
  public void testVectorLoadUnloadOnStructVectorWithInline() {
    try (final StructVector structVector1 = StructVector.empty("struct", allocator)) {
      createStructVectorInline(structVector1);
      Field field1 = structVector1.getField();
      Schema schema = new Schema(field1.getChildren());
      StructVectorUnloader vectorUnloader = new StructVectorUnloader(structVector1);

      try (ArrowRecordBatch recordBatch = vectorUnloader.getRecordBatch();
          BufferAllocator finalVectorsAllocator =
              allocator.newChildAllocator("struct", 0, Long.MAX_VALUE); ) {
        // validating recordBatch contains an output for variadicBufferCounts
        assertFalse(recordBatch.getVariadicBufferCounts().isEmpty());
        assertEquals(1, recordBatch.getVariadicBufferCounts().size());
        assertEquals(0, recordBatch.getVariadicBufferCounts().get(0));

        StructVectorLoader vectorLoader = new StructVectorLoader(schema);
        try (StructVector structVector2 = vectorLoader.load(finalVectorsAllocator, recordBatch)) {
          // Improve this after fixing https://github.com/apache/arrow/issues/41933
          // assertTrue(VectorEqualsVisitor.vectorEquals(structVector1, structVector2), "vectors are
          // not equivalent");
          assertTrue(
              VectorEqualsVisitor.vectorEquals(
                  structVector1.getChild("f0"), structVector2.getChild("f0")),
              "vectors are not equivalent");
          assertTrue(
              VectorEqualsVisitor.vectorEquals(
                  structVector1.getChild("f1"), structVector2.getChild("f1")),
              "vectors are not equivalent");
        }
      }
    }
  }
}
