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
package org.apache.arrow.vector.ipc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.util.Float16;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float2Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.complex.impl.ComplexWriterImpl;
import org.apache.arrow.vector.complex.impl.UnionListWriter;
import org.apache.arrow.vector.complex.writer.BaseWriter;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.dictionary.DictionaryProvider.MapDictionaryProvider;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.UnionMode;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.util.Validator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TestJSONFile extends BaseFileTest {
  private static final Logger LOGGER = LoggerFactory.getLogger(TestJSONFile.class);
  private static final String NEGATIVE_BATCH_COUNT_JSON =
      "{\"schema\": {\"fields\": [{\"name\": \"i\", \"type\": {\"name\": \"int\","
          + " \"isSigned\": true, \"bitWidth\": 32}, \"nullable\": true, \"children\": []}]},"
          + " \"batches\": [{\"count\": -100, \"columns\": [{\"name\": \"i\", \"count\": 0,"
          + " \"VALIDITY\": [], \"DATA\": []}]}]}";
  private static final String INT_FIELD_JSON =
      "{\"name\": \"NAME\", \"type\": {\"name\": \"int\", \"isSigned\": true,"
          + " \"bitWidth\": 32}, \"nullable\": true, \"children\": []}";

  @TempDir Path tempDir;

  @Test
  public void testNoBatches() throws IOException {
    File file = new File("target/no_batches.json");

    try (BufferAllocator originalVectorAllocator =
            allocator.newChildAllocator("original vectors", 0, Integer.MAX_VALUE);
        StructVector parent = StructVector.empty("parent", originalVectorAllocator)) {
      BaseWriter.ComplexWriter writer = new ComplexWriterImpl("root", parent);
      BaseWriter.StructWriter rootWriter = writer.rootAsStruct();
      rootWriter.integer("int");
      rootWriter.uInt1("uint1");
      rootWriter.bigInt("bigInt");
      rootWriter.float4("float");
      JsonFileWriter jsonWriter = new JsonFileWriter(file, JsonFileWriter.config().pretty(true));
      jsonWriter.start(new VectorSchemaRoot(parent.getChild("root")).getSchema(), null);
      jsonWriter.close();
    }

    // read
    try (BufferAllocator readerAllocator =
            allocator.newChildAllocator("reader", 0, Integer.MAX_VALUE);
        JsonFileReader reader = new JsonFileReader(file, readerAllocator)) {
      Schema schema = reader.start();
      LOGGER.debug("reading schema: " + schema);
    }
  }

  @Test
  public void testWriteRead() throws IOException {
    File file = new File("target/mytest.json");
    int count = COUNT;

    // write
    try (BufferAllocator originalVectorAllocator =
            allocator.newChildAllocator("original vectors", 0, Integer.MAX_VALUE);
        StructVector parent = StructVector.empty("parent", originalVectorAllocator)) {
      writeData(count, parent);
      writeJSON(file, new VectorSchemaRoot(parent.getChild("root")), null);
    }

    // read
    try (BufferAllocator readerAllocator =
            allocator.newChildAllocator("reader", 0, Integer.MAX_VALUE);
        JsonFileReader reader = new JsonFileReader(file, readerAllocator)) {
      Schema schema = reader.start();
      LOGGER.debug("reading schema: " + schema);

      // initialize vectors
      try (VectorSchemaRoot root = reader.read(); ) {
        validateContent(count, root);
      }
    }
  }

  @Test
  public void testWriteReadComplexJSON() throws IOException {
    File file = new File("target/mytest_complex.json");
    int count = COUNT;

    // write
    try (BufferAllocator originalVectorAllocator =
            allocator.newChildAllocator("original vectors", 0, Integer.MAX_VALUE);
        StructVector parent = StructVector.empty("parent", originalVectorAllocator)) {
      writeComplexData(count, parent);
      writeJSON(file, new VectorSchemaRoot(parent.getChild("root")), null);
    }

    // read
    try (BufferAllocator readerAllocator =
            allocator.newChildAllocator("reader", 0, Integer.MAX_VALUE);
        JsonFileReader reader = new JsonFileReader(file, readerAllocator); ) {
      Schema schema = reader.start();
      LOGGER.debug("reading schema: " + schema);

      // initialize vectors
      try (VectorSchemaRoot root = reader.read(); ) {
        validateComplexContent(count, root);
      }
    }
  }

  @Test
  public void testWriteComplexJSON() throws IOException {
    File file = new File("target/mytest_write_complex.json");
    int count = COUNT;
    try (BufferAllocator vectorAllocator =
            allocator.newChildAllocator("original vectors", 0, Integer.MAX_VALUE);
        StructVector parent = StructVector.empty("parent", vectorAllocator)) {
      writeComplexData(count, parent);
      VectorSchemaRoot root = new VectorSchemaRoot(parent.getChild("root"));
      validateComplexContent(root.getRowCount(), root);
      writeJSON(file, root, null);
    }
  }

  public void writeJSON(File file, VectorSchemaRoot root, DictionaryProvider provider)
      throws IOException {
    JsonFileWriter writer = new JsonFileWriter(file, JsonFileWriter.config().pretty(true));
    writer.start(root.getSchema(), provider);
    writer.write(root);
    writer.close();
  }

  @Test
  public void testWriteReadUnionJSON() throws IOException {
    File file = new File("target/mytest_write_union.json");
    int count = COUNT;
    try (BufferAllocator vectorAllocator =
            allocator.newChildAllocator("original vectors", 0, Integer.MAX_VALUE);
        StructVector parent = StructVector.empty("parent", vectorAllocator)) {
      writeUnionData(count, parent);
      printVectors(parent.getChildrenFromFields());

      try (VectorSchemaRoot root = new VectorSchemaRoot(parent.getChild("root"))) {
        validateUnionData(count, root);
        writeJSON(file, root, null);

        // read
        try (BufferAllocator readerAllocator =
            allocator.newChildAllocator("reader", 0, Integer.MAX_VALUE)) {
          JsonFileReader reader = new JsonFileReader(file, readerAllocator);

          Schema schema = reader.start();
          LOGGER.debug("reading schema: " + schema);

          try (VectorSchemaRoot rootFromJson = reader.read(); ) {
            validateUnionData(count, rootFromJson);
            Validator.compareVectorSchemaRoot(root, rootFromJson);
          }
        }
      }
    }
  }

  @Test
  public void testWriteReadAfterSchemaSync() throws IOException {
    File file = tempDir.resolve("promoted.json").toFile();
    Field child = new Field("varchar", FieldType.nullable(new ArrowType.Utf8()), null);
    Field listField =
        new Field("list", FieldType.nullable(new ArrowType.List()), Arrays.asList(child));
    try (BufferAllocator vectorAllocator =
            allocator.newChildAllocator("original vectors", 0, Integer.MAX_VALUE);
        VectorSchemaRoot root =
            VectorSchemaRoot.create(new Schema(Arrays.asList(listField)), vectorAllocator)) {
      ListVector vector = (ListVector) root.getVector(0);
      vector.allocateNew();
      UnionListWriter writer = vector.getWriter();
      writer.startList();
      writer.writeVarChar("a");
      // A big int does not fit the varchar child, so the writer promotes it to a union
      writer.writeBigInt(1L);
      writer.endList();
      root.setRowCount(1);
      assertTrue(root.syncSchema());

      writeJSON(file, root, null);

      try (BufferAllocator readerAllocator =
              allocator.newChildAllocator("reader", 0, Integer.MAX_VALUE);
          JsonFileReader reader = new JsonFileReader(file, readerAllocator)) {
        assertEquals(root.getSchema(), reader.start());
        try (VectorSchemaRoot rootFromJson = reader.read()) {
          Validator.compareVectorSchemaRoot(root, rootFromJson);
        }
      }
    }
  }

  @Test
  public void testWriteReadDuplicateFields() throws IOException {
    File file = tempDir.resolve("duplicate-fields.json").toFile();
    Field field = new Field("x", FieldType.nullable(new ArrowType.Int(32, true)), null);
    try (BufferAllocator vectorAllocator =
            allocator.newChildAllocator("original vectors", 0, Integer.MAX_VALUE);
        VectorSchemaRoot root =
            VectorSchemaRoot.create(new Schema(Arrays.asList(field, field)), vectorAllocator)) {
      ((IntVector) root.getVector(0)).setSafe(0, 1);
      ((IntVector) root.getVector(1)).setSafe(0, 2);
      root.setRowCount(1);

      writeJSON(file, root, null);

      try (BufferAllocator readerAllocator =
              allocator.newChildAllocator("reader", 0, Integer.MAX_VALUE);
          JsonFileReader reader = new JsonFileReader(file, readerAllocator)) {
        reader.start();
        try (VectorSchemaRoot rootFromJson = reader.read()) {
          Validator.compareVectorSchemaRoot(root, rootFromJson);
        }
      }
      try (BufferAllocator readerAllocator =
              allocator.newChildAllocator("reader", 0, Integer.MAX_VALUE);
          JsonFileReader reader = new JsonFileReader(file, readerAllocator);
          VectorSchemaRoot rootFromJson =
              VectorSchemaRoot.create(reader.start(), readerAllocator)) {
        assertTrue(reader.read(rootFromJson));
        Validator.compareVectorSchemaRoot(root, rootFromJson);
      }
    }
  }

  @Test
  public void testWriteReadDateTimeJSON() throws IOException {
    File file = new File("target/mytest_datetime.json");
    int count = COUNT;

    // write
    try (BufferAllocator vectorAllocator =
            allocator.newChildAllocator("original vectors", 0, Integer.MAX_VALUE);
        StructVector parent = StructVector.empty("parent", vectorAllocator)) {

      writeDateTimeData(count, parent);

      printVectors(parent.getChildrenFromFields());

      VectorSchemaRoot root = new VectorSchemaRoot(parent.getChild("root"));
      validateDateTimeContent(count, root);

      writeJSON(file, new VectorSchemaRoot(parent.getChild("root")), null);
    }

    // read
    try (BufferAllocator readerAllocator =
            allocator.newChildAllocator("reader", 0, Integer.MAX_VALUE);
        JsonFileReader reader = new JsonFileReader(file, readerAllocator)) {
      Schema schema = reader.start();
      LOGGER.debug("reading schema: " + schema);

      // initialize vectors
      try (VectorSchemaRoot root = reader.read(); ) {
        validateDateTimeContent(count, root);
      }
    }
  }

  @Test
  public void testWriteReadDictionaryJSON() throws IOException {
    File file = new File("target/mytest_dictionary.json");

    // write
    try (BufferAllocator vectorAllocator =
        allocator.newChildAllocator("original vectors", 0, Integer.MAX_VALUE)) {
      MapDictionaryProvider provider = new MapDictionaryProvider();

      try (VectorSchemaRoot root = writeFlatDictionaryData(vectorAllocator, provider)) {
        printVectors(root.getFieldVectors());
        validateFlatDictionary(root, provider);
        writeJSON(file, root, provider);
      }

      // Need to close dictionary vectors
      for (long id : provider.getDictionaryIds()) {
        provider.lookup(id).getVector().close();
      }
    }

    // read
    try (BufferAllocator readerAllocator =
            allocator.newChildAllocator("reader", 0, Integer.MAX_VALUE);
        JsonFileReader reader = new JsonFileReader(file, readerAllocator)) {
      Schema schema = reader.start();
      LOGGER.debug("reading schema: " + schema);

      // initialize vectors
      try (VectorSchemaRoot root = reader.read(); ) {
        validateFlatDictionary(root, reader);
      }
    }
  }

  @Test
  public void testWriteReadNestedDictionaryJSON() throws IOException {
    File file = new File("target/mytest_dict_nested.json");

    // data being written:
    // [['foo', 'bar'], ['foo'], ['bar']] -> [[0, 1], [0], [1]]

    // write
    try (BufferAllocator vectorAllocator =
        allocator.newChildAllocator("original vectors", 0, Integer.MAX_VALUE)) {
      MapDictionaryProvider provider = new MapDictionaryProvider();

      try (VectorSchemaRoot root = writeNestedDictionaryData(vectorAllocator, provider)) {
        printVectors(root.getFieldVectors());
        validateNestedDictionary(root, provider);
        writeJSON(file, root, provider);
      }

      // Need to close dictionary vectors
      for (long id : provider.getDictionaryIds()) {
        provider.lookup(id).getVector().close();
      }
    }

    // read
    try (BufferAllocator readerAllocator =
            allocator.newChildAllocator("reader", 0, Integer.MAX_VALUE);
        JsonFileReader reader = new JsonFileReader(file, readerAllocator)) {
      Schema schema = reader.start();
      LOGGER.debug("reading schema: " + schema);

      // initialize vectors
      try (VectorSchemaRoot root = reader.read(); ) {
        validateNestedDictionary(root, reader);
      }
    }
  }

  @Test
  public void testWriteReadDecimalJSON() throws IOException {
    File file = new File("target/mytest_decimal.json");

    // write
    try (BufferAllocator vectorAllocator =
            allocator.newChildAllocator("original vectors", 0, Integer.MAX_VALUE);
        VectorSchemaRoot root = writeDecimalData(vectorAllocator)) {
      printVectors(root.getFieldVectors());
      validateDecimalData(root);
      writeJSON(file, root, null);
    }

    // read
    try (BufferAllocator readerAllocator =
            allocator.newChildAllocator("reader", 0, Integer.MAX_VALUE);
        JsonFileReader reader = new JsonFileReader(file, readerAllocator)) {
      Schema schema = reader.start();
      LOGGER.debug("reading schema: " + schema);

      // initialize vectors
      try (VectorSchemaRoot root = reader.read(); ) {
        validateDecimalData(root);
      }
    }
  }

  @Test
  public void testSetStructLength() throws IOException {
    URL resource = getClass().getResource("/integration_json_struct.json");
    assertNotNull(resource);
    File file = new File(resource.getFile());
    try (BufferAllocator readerAllocator =
            allocator.newChildAllocator("reader", 0, Integer.MAX_VALUE);
        JsonFileReader reader = new JsonFileReader(file, readerAllocator)) {
      Schema schema = reader.start();
      LOGGER.debug("reading schema: " + schema);

      // initialize vectors
      try (VectorSchemaRoot root = reader.read(); ) {
        FieldVector vector = root.getVector("struct_nullable");
        assertEquals(7, vector.getValueCount());
      }
    }
  }

  @Test
  public void testWriteReadVarBinJSON() throws IOException {
    File file = new File("target/mytest_varbin.json");
    int count = COUNT;

    // write
    try (BufferAllocator vectorAllocator =
            allocator.newChildAllocator("original vectors", 0, Integer.MAX_VALUE);
        StructVector parent = StructVector.empty("parent", vectorAllocator)) {
      writeVarBinaryData(count, parent);
      VectorSchemaRoot root = new VectorSchemaRoot(parent.getChild("root"));
      validateVarBinary(count, root);
      writeJSON(file, new VectorSchemaRoot(parent.getChild("root")), null);
    }

    // read
    try (BufferAllocator readerAllocator =
            allocator.newChildAllocator("reader", 0, Integer.MAX_VALUE);
        JsonFileReader reader = new JsonFileReader(file, readerAllocator)) {
      Schema schema = reader.start();
      LOGGER.debug("reading schema: " + schema);

      // initialize vectors
      try (VectorSchemaRoot root = reader.read(); ) {
        validateVarBinary(count, root);
      }
    }
  }

  @Test
  public void testWriteReadMapJSON() throws IOException {
    File file = new File("target/mytest_map.json");

    // write
    try (BufferAllocator vectorAllocator =
            allocator.newChildAllocator("original vectors", 0, Integer.MAX_VALUE);
        VectorSchemaRoot root = writeMapData(vectorAllocator)) {
      printVectors(root.getFieldVectors());
      validateMapData(root);
      writeJSON(file, root, null);
    }

    // read
    try (BufferAllocator readerAllocator =
            allocator.newChildAllocator("reader", 0, Integer.MAX_VALUE);
        JsonFileReader reader = new JsonFileReader(file, readerAllocator)) {
      Schema schema = reader.start();
      LOGGER.debug("reading schema: " + schema);

      // initialize vectors
      try (VectorSchemaRoot root = reader.read(); ) {
        validateMapData(root);
      }
    }
  }

  @Test
  public void testWriteReadNullJSON() throws IOException {
    File file = new File("target/mytest_null.json");
    int valueCount = 10;

    // write
    try (BufferAllocator vectorAllocator =
            allocator.newChildAllocator("original vectors", 0, Integer.MAX_VALUE);
        VectorSchemaRoot root = writeNullData(valueCount)) {
      printVectors(root.getFieldVectors());
      validateNullData(root, valueCount);
      writeJSON(file, root, null);
    }

    // read
    try (BufferAllocator readerAllocator =
            allocator.newChildAllocator("reader", 0, Integer.MAX_VALUE);
        JsonFileReader reader = new JsonFileReader(file, readerAllocator)) {

      Schema schema = reader.start();
      LOGGER.debug("reading schema: " + schema);

      // initialize vectors
      try (VectorSchemaRoot root = reader.read(); ) {
        validateNullData(root, valueCount);
      }
    }
  }

  /** Regression test for ARROW-17107. */
  @Test
  public void testRoundtripEmptyVector() throws Exception {
    final List<Field> fields =
        Arrays.asList(
            Field.nullable("float2", new ArrowType.FloatingPoint(FloatingPointPrecision.HALF)),
            Field.nullable("utf8", ArrowType.Utf8.INSTANCE),
            Field.nullable("largeutf8", ArrowType.LargeUtf8.INSTANCE),
            Field.nullable("binary", ArrowType.Binary.INSTANCE),
            Field.nullable("largebinary", ArrowType.LargeBinary.INSTANCE),
            Field.nullable("fixedsizebinary", new ArrowType.FixedSizeBinary(2)),
            Field.nullable("decimal128", new ArrowType.Decimal(3, 2, 128)),
            Field.nullable("decimal128", new ArrowType.Decimal(3, 2, 256)),
            new Field(
                "list",
                FieldType.nullable(ArrowType.List.INSTANCE),
                Collections.singletonList(Field.nullable("items", new ArrowType.Int(32, true)))),
            new Field(
                "listview",
                FieldType.nullable(ArrowType.ListView.INSTANCE),
                Collections.singletonList(Field.nullable("items", new ArrowType.Int(32, true)))),
            new Field(
                "largelist",
                FieldType.nullable(ArrowType.LargeList.INSTANCE),
                Collections.singletonList(Field.nullable("items", new ArrowType.Int(32, true)))),
            new Field(
                "largelistview",
                FieldType.nullable(ArrowType.LargeListView.INSTANCE),
                Collections.singletonList(Field.nullable("items", new ArrowType.Int(32, true)))),
            new Field(
                "map",
                FieldType.nullable(new ArrowType.Map(/*keyssorted*/ false)),
                Collections.singletonList(
                    new Field(
                        "items",
                        FieldType.notNullable(ArrowType.Struct.INSTANCE),
                        Arrays.asList(
                            Field.notNullable("keys", new ArrowType.Int(32, true)),
                            Field.nullable("values", new ArrowType.Int(32, true)))))),
            new Field(
                "fixedsizelist",
                FieldType.nullable(new ArrowType.FixedSizeList(2)),
                Collections.singletonList(Field.nullable("items", new ArrowType.Int(32, true)))),
            new Field(
                "denseunion",
                FieldType.nullable(new ArrowType.Union(UnionMode.Dense, new int[] {0})),
                Collections.singletonList(Field.nullable("items", new ArrowType.Int(32, true)))),
            new Field(
                "sparseunion",
                FieldType.nullable(new ArrowType.Union(UnionMode.Sparse, new int[] {0})),
                Collections.singletonList(Field.nullable("items", new ArrowType.Int(32, true)))));

    for (final Field field : fields) {
      final Schema schema = new Schema(Collections.singletonList(field));
      try (final VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
        Path outputPath = Files.createTempFile("arrow-", ".json");
        File outputFile = outputPath.toFile();
        outputFile.deleteOnExit();

        // Try with no allocation
        try (final JsonFileWriter jsonWriter =
            new JsonFileWriter(outputFile, JsonFileWriter.config().pretty(true))) {
          jsonWriter.start(schema, null);
          jsonWriter.write(root);
        } catch (Exception e) {
          throw new RuntimeException("Test failed for empty vector of type " + field, e);
        }

        try (JsonFileReader reader = new JsonFileReader(outputFile, allocator)) {
          final Schema readSchema = reader.start();
          assertEquals(schema, readSchema);
          try (final VectorSchemaRoot data = reader.read()) {
            assertNotNull(data);
            assertEquals(0, data.getRowCount());
          }
          assertNull(reader.read());
        }

        // Try with an explicit allocation
        root.allocateNew();
        root.setRowCount(0);
        try (final JsonFileWriter jsonWriter =
            new JsonFileWriter(outputFile, JsonFileWriter.config().pretty(true))) {
          jsonWriter.start(schema, null);
          jsonWriter.write(root);
        } catch (Exception e) {
          throw new RuntimeException("Test failed for empty vector of type " + field, e);
        }

        try (JsonFileReader reader = new JsonFileReader(outputFile, allocator)) {
          final Schema readSchema = reader.start();
          assertEquals(schema, readSchema);
          try (final VectorSchemaRoot data = reader.read()) {
            assertNotNull(data);
            assertEquals(0, data.getRowCount());
          }
          assertNull(reader.read());
        }
      }
    }
  }

  @Test
  public void testWriteReadFloat2JSON() throws IOException {
    File file = tempDir.resolve("float2.json").toFile();
    short[] values = {
      Float16.toFloat16(1.5f),
      Float16.toFloat16(-32.875f),
      (short) 0x0000,
      (short) 0x8000,
      (short) 0x0001,
      (short) 0x8001,
      (short) 0x0400,
      (short) 0x7bff,
      Float16.POSITIVE_INFINITY,
      (short) 0xfc00,
      Float16.NaN,
      (short) 0x7c01
    };

    try (BufferAllocator vectorAllocator =
            allocator.newChildAllocator("original vectors", 0, Integer.MAX_VALUE);
        Float2Vector vector = new Float2Vector("float16", vectorAllocator)) {
      vector.allocateNew(values.length + 1);
      vector.setNull(0);
      for (int i = 0; i < values.length; i++) {
        vector.set(i + 1, values[i]);
      }
      vector.setValueCount(values.length + 1);

      try (VectorSchemaRoot root = VectorSchemaRoot.of(vector)) {
        writeJSON(file, root, null);

        try (BufferAllocator readerAllocator =
                allocator.newChildAllocator("reader", 0, Integer.MAX_VALUE);
            JsonFileReader reader = new JsonFileReader(file, readerAllocator)) {
          assertEquals(root.getSchema(), reader.start());
          try (VectorSchemaRoot rootFromJson = reader.read()) {
            assertNotNull(rootFromJson);
            Validator.compareVectorSchemaRoot(root, rootFromJson);
            Float2Vector readVector = (Float2Vector) rootFromJson.getVector("float16");
            assertEquals(values.length + 1, readVector.getValueCount());
            assertTrue(readVector.isNull(0));
            for (int i = 0; i < values.length; i++) {
              short actual = readVector.get(i + 1);
              if (Float16.isNaN(values[i])) {
                assertTrue(Float16.isNaN(actual));
              } else {
                assertEquals(values[i], actual);
              }
            }
          }
          assertNull(reader.read());
        }
      }
    }
  }

  @Test
  public void testWriteReadNestedFloat2NaNJSON() throws IOException {
    // JSON writes every NaN as NaN, and it is read back as Float16.NaN, so the bits of other NaNs
    // are lost. Validator must still accept them inside nested values.
    File file = tempDir.resolve("nested_float2.json").toFile();
    short[] values = {Float16.toFloat16(1.5f), (short) 0xfe00, (short) 0x7c01};

    try (BufferAllocator vectorAllocator =
            allocator.newChildAllocator("original vectors", 0, Integer.MAX_VALUE);
        ListVector vector = ListVector.empty("list", vectorAllocator)) {
      vector.addOrGetVector(
          FieldType.nullable(new ArrowType.FloatingPoint(FloatingPointPrecision.HALF)));
      vector.allocateNew();
      Float2Vector data = (Float2Vector) vector.getDataVector();
      int start = vector.startNewValue(0);
      for (int i = 0; i < values.length; i++) {
        data.setSafe(start + i, values[i]);
      }
      vector.endValue(0, values.length);
      vector.setValueCount(1);

      try (VectorSchemaRoot root = VectorSchemaRoot.of(vector)) {
        writeJSON(file, root, null);

        try (BufferAllocator readerAllocator =
                allocator.newChildAllocator("reader", 0, Integer.MAX_VALUE);
            JsonFileReader reader = new JsonFileReader(file, readerAllocator)) {
          assertEquals(root.getSchema(), reader.start());
          try (VectorSchemaRoot rootFromJson = reader.read()) {
            assertNotNull(rootFromJson);
            Float2Vector readData =
                (Float2Vector) ((ListVector) rootFromJson.getVector("list")).getDataVector();
            assertEquals(Float16.NaN, readData.get(1));
            assertEquals(Float16.NaN, readData.get(2));
            Validator.compareVectorSchemaRoot(root, rootFromJson);
          }
          assertNull(reader.read());
        }
      }
    }
  }

  @Test
  public void testReadFloat2SpecJSON() throws IOException {
    File file =
        writeJson(
            "{\"schema\": {\"fields\": [{\"name\": \"f16\", \"type\": {\"name\":"
                + " \"floatingpoint\", \"precision\": \"HALF\"}, \"nullable\": true,"
                + " \"children\": []}]}, \"batches\": [{\"count\": 4, \"columns\": [{\"name\":"
                + " \"f16\", \"count\": 4, \"VALIDITY\": [1, 0, 1, 1], \"DATA\": [1.5, 0.0,"
                + " -32.875, 912.414]}]}]}");

    try (BufferAllocator readerAllocator =
            allocator.newChildAllocator("reader", 0, Integer.MAX_VALUE);
        JsonFileReader reader = new JsonFileReader(file, readerAllocator)) {
      Schema schema = reader.start();
      assertEquals(
          new ArrowType.FloatingPoint(FloatingPointPrecision.HALF),
          schema.getFields().get(0).getType());
      try (VectorSchemaRoot root = reader.read()) {
        assertNotNull(root);
        Float2Vector vector = (Float2Vector) root.getVector("f16");
        assertEquals(4, vector.getValueCount());
        assertEquals(Float16.toFloat16(1.5f), vector.get(0));
        assertTrue(vector.isNull(1));
        assertEquals(Float16.toFloat16(-32.875f), vector.get(2));
        assertEquals(Float16.toFloat16(912.414f), vector.get(3));
      }
      assertNull(reader.read());
    }
  }

  @Test
  public void testInvalidFloat2ValueDoesNotLeak() throws IOException {
    File file =
        writeJson(
            "{\"schema\": {\"fields\": [{\"name\": \"f16\", \"type\": {\"name\":"
                + " \"floatingpoint\", \"precision\": \"HALF\"}, \"nullable\": true,"
                + " \"children\": []}]}, \"batches\": [{\"count\": 1, \"columns\": [{\"name\":"
                + " \"f16\", \"count\": 1, \"VALIDITY\": [1], \"DATA\": [\"x\"]}]}]}");
    assertReadRejectedWithoutLeak(file, IOException.class);
  }

  @Test
  public void testNegativeColumnCountRejected() throws IOException {
    File file =
        writeJson(
            "{\"schema\": {\"fields\": [{\"name\": \"s\", \"type\": {\"name\": \"struct\"},"
                + " \"nullable\": true, \"children\": []}]},"
                + " \"batches\": [{\"count\": 0, \"columns\": [{\"name\": \"s\", \"count\": -100,"
                + " \"VALIDITY\": []}]}]}");
    // Small limit, so that sizing buffers from a negative count fails fast
    try (BufferAllocator readerAllocator = allocator.newChildAllocator("reader", 0, 1 << 20);
        JsonFileReader reader = new JsonFileReader(file, readerAllocator)) {
      reader.start();
      assertThrows(IllegalArgumentException.class, () -> reader.read());
    }
  }

  @Test
  public void testNegativeBatchCountRejected() throws IOException {
    File file = writeJson(NEGATIVE_BATCH_COUNT_JSON);
    try (JsonFileReader reader = new JsonFileReader(file, allocator)) {
      reader.start();
      assertThrows(IllegalArgumentException.class, () -> reader.read());
    }
  }

  @Test
  public void testNegativeBatchCountRejectedWhenReadingIntoRoot() throws IOException {
    File file = writeJson(NEGATIVE_BATCH_COUNT_JSON);
    try (JsonFileReader reader = new JsonFileReader(file, allocator)) {
      Schema schema = reader.start();
      try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
        assertThrows(IllegalArgumentException.class, () -> reader.read(root));
      }
    }
  }

  @Test
  public void testNegativeCountInLaterColumnDoesNotLeak() throws IOException {
    File file =
        writeJson(
            "{\"schema\": {\"fields\": ["
                + INT_FIELD_JSON.replace("NAME", "a")
                + ", "
                + INT_FIELD_JSON.replace("NAME", "b")
                + "]}, \"batches\": [{\"count\": 1, \"columns\": ["
                + "{\"name\": \"a\", \"count\": 1, \"VALIDITY\": [1], \"DATA\": [5]},"
                + " {\"name\": \"b\", \"count\": -1, \"VALIDITY\": [], \"DATA\": []}]}]}");
    assertReadRejectedWithoutLeak(file);
  }

  @Test
  public void testNegativeChildCountDoesNotLeak() throws IOException {
    File file =
        writeJson(
            "{\"schema\": {\"fields\": [{\"name\": \"s\", \"type\": {\"name\": \"struct\"},"
                + " \"nullable\": true, \"children\": ["
                + INT_FIELD_JSON.replace("NAME", "c")
                + "]}]}, \"batches\": [{\"count\": 1, \"columns\": ["
                + "{\"name\": \"s\", \"count\": 1, \"VALIDITY\": [1], \"children\": ["
                + "{\"name\": \"c\", \"count\": -1, \"VALIDITY\": [], \"DATA\": []}]}]}]}");
    assertReadRejectedWithoutLeak(file);
  }

  @Test
  public void testNullColumnCountRejected() throws IOException {
    File file =
        writeJson(
            "{\"schema\": {\"fields\": ["
                + INT_FIELD_JSON.replace("NAME", "a")
                + "]}, \"batches\": [{\"count\": 1, \"columns\": ["
                + "{\"name\": \"a\", \"count\": null, \"VALIDITY\": [1], \"DATA\": [5]}]}]}");
    assertReadRejectedWithoutLeak(file);
  }

  @Test
  public void testExtraBufferValueDoesNotLeak() throws IOException {
    File file =
        writeJson(
            "{\"schema\": {\"fields\": ["
                + INT_FIELD_JSON.replace("NAME", "a")
                + "]}, \"batches\": [{\"count\": 1, \"columns\": ["
                + "{\"name\": \"a\", \"count\": 1, \"VALIDITY\": [1, 1], \"DATA\": [5]}]}]}");
    assertReadRejectedWithoutLeak(file, IllegalStateException.class);
  }

  @Test
  public void testInvalidBufferValueDoesNotLeak() throws IOException {
    File file =
        writeJson(
            "{\"schema\": {\"fields\": ["
                + INT_FIELD_JSON.replace("NAME", "a")
                + "]}, \"batches\": [{\"count\": 1, \"columns\": ["
                + "{\"name\": \"a\", \"count\": 1, \"VALIDITY\": [1], \"DATA\": [\"x\"]}]}]}");
    assertReadRejectedWithoutLeak(file, IOException.class);
  }

  /** Checks that both read methods reject the file and release everything they allocated. */
  private void assertReadRejectedWithoutLeak(File file) throws IOException {
    assertReadRejectedWithoutLeak(file, IllegalArgumentException.class);
  }

  private void assertReadRejectedWithoutLeak(File file, Class<? extends Throwable> expectedType)
      throws IOException {
    try (BufferAllocator readerAllocator = allocator.newChildAllocator("reader", 0, 1 << 20);
        JsonFileReader reader = new JsonFileReader(file, readerAllocator)) {
      reader.start();
      assertThrows(expectedType, () -> reader.read());
    }
    try (BufferAllocator readerAllocator = allocator.newChildAllocator("reader", 0, 1 << 20);
        JsonFileReader reader = new JsonFileReader(file, readerAllocator)) {
      Schema schema = reader.start();
      try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, readerAllocator)) {
        assertThrows(expectedType, () -> reader.read(root));
      }
    }
  }

  private File writeJson(String json) throws IOException {
    Path path = Files.createTempFile(tempDir, "arrow-", ".json");
    Files.writeString(path, json);
    return path.toFile();
  }
}
