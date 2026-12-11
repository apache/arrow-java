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
package org.apache.arrow.compression;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;
import java.util.function.BiConsumer;
import java.util.stream.Stream;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.OutOfMemoryException;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.util.AutoCloseables;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorLoader;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.VectorUnloader;
import org.apache.arrow.vector.compression.CompressionCodec;
import org.apache.arrow.vector.compression.CompressionUtil;
import org.apache.arrow.vector.compression.NoCompressionCodec;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.ArrowFileReader;
import org.apache.arrow.vector.ipc.ArrowFileWriter;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.ipc.ReadChannel;
import org.apache.arrow.vector.ipc.WriteChannel;
import org.apache.arrow.vector.ipc.message.ArrowBlock;
import org.apache.arrow.vector.ipc.message.ArrowBuffer;
import org.apache.arrow.vector.ipc.message.ArrowFieldNode;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.util.ByteArrayReadableSeekableByteChannel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Test cases for {@link CompressionCodec}s. */
class TestCompressionCodec {
  private BufferAllocator allocator;

  @BeforeEach
  void init() {
    allocator = new RootAllocator(Integer.MAX_VALUE);
  }

  @AfterEach
  void terminate() {
    allocator.close();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testCompressionAllocationFailureReleasesSource(boolean useZstd) {
    CompressionCodec codec = useZstd ? new ZstdCompressionCodec() : new Lz4CompressionCodec();
    try (IntVector vector = new IntVector("values", allocator);
        VectorSchemaRoot root = VectorSchemaRoot.of(vector)) {
      vector.allocateNew(1);
      vector.set(0, 42);
      root.setRowCount(1);
      long allocatedBefore = allocator.getAllocatedMemory();
      int referencesBefore = vector.getDataBuffer().getReferenceManager().getRefCount();
      allocator.setLimit(allocatedBefore);
      VectorUnloader unloader = new VectorUnloader(root, true, codec, true);

      assertThrows(OutOfMemoryException.class, unloader::getRecordBatch);
      assertEquals(allocatedBefore, allocator.getAllocatedMemory());
      assertEquals(referencesBefore, vector.getDataBuffer().getReferenceManager().getRefCount());
      assertEquals(42, vector.get(0));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testDecompressionFailureReleasesBuffers(boolean useZstd) throws IOException {
    final CompressionCodec codec = useZstd ? new ZstdCompressionCodec() : new Lz4CompressionCodec();
    final Schema schema =
        new Schema(Collections.singletonList(Field.nullable("strings", ArrowType.Utf8.INSTANCE)));
    final ArrowRecordBatch batch = batchWithLastBufferCorrupted(schema, codec);
    try (VectorSchemaRoot target = VectorSchemaRoot.create(schema, allocator)) {
      final long allocatedBefore = allocator.getAllocatedMemory();
      final VectorLoader loader = new VectorLoader(target, CommonsCompressionFactory.INSTANCE);

      assertThrows(RuntimeException.class, () -> loader.load(batch));
      assertEquals(allocatedBefore, allocator.getAllocatedMemory());
    } finally {
      batch.close();
    }
    assertEquals(0, allocator.getAllocatedMemory());
  }

  /** A field that fails to load after its buffers were decompressed gives those buffers back. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testFieldLoadFailureReleasesDecompressedBuffers(boolean useZstd) {
    final CompressionCodec codec = useZstd ? new ZstdCompressionCodec() : new Lz4CompressionCodec();
    final Schema schema =
        new Schema(Collections.singletonList(Field.nullable("strings", ArrowType.Utf8.INSTANCE)));
    try (VectorSchemaRoot source = VectorSchemaRoot.create(schema, allocator);
        VectorSchemaRoot target = VectorSchemaRoot.create(schema, allocator)) {
      final VarCharVector strings = (VarCharVector) source.getVector(0);
      final byte[] value = new byte[512];
      Arrays.fill(value, (byte) ' ');
      for (int i = 0; i < 64; i++) {
        strings.setSafe(i, value);
      }
      source.setRowCount(64);

      try (ArrowRecordBatch unloaded =
              new VectorUnloader(source, /*includeNullCount*/ true, codec, /*alignBuffers*/ true)
                  .getRecordBatch();
          // no validity buffer with a null count that is neither 0 nor the length: the offsets
          // and data decompress, then loadFieldBuffers rejects the field
          ArrowRecordBatch batch =
              new ArrowRecordBatch(
                  64,
                  Collections.singletonList(new ArrowFieldNode(64, 3)),
                  Arrays.asList(
                      allocator.getEmpty(),
                      unloaded.getBuffers().get(1),
                      unloaded.getBuffers().get(2)),
                  unloaded.getBodyCompression())) {
        final long allocatedBefore = allocator.getAllocatedMemory();
        final VectorLoader loader = new VectorLoader(target, CommonsCompressionFactory.INSTANCE);

        final IllegalArgumentException e =
            assertThrows(IllegalArgumentException.class, () -> loader.load(batch));
        assertTrue(e.getMessage().contains("Could not load buffers for field strings"));
        assertEquals(allocatedBefore, allocator.getAllocatedMemory());
      }
    }
    assertEquals(0, allocator.getAllocatedMemory());
  }

  /**
   * Writes a compressed batch of the given schema as IPC and reads it back with the compressed
   * payload of its last buffer overwritten, so that buffer fails to decompress after the ones
   * before it were already taken.
   */
  private ArrowRecordBatch batchWithLastBufferCorrupted(Schema schema, CompressionCodec codec)
      throws IOException {
    final byte[] bytes;
    final ArrowBlock block;
    final List<ArrowBuffer> layout;
    try (VectorSchemaRoot source = VectorSchemaRoot.create(schema, allocator)) {
      final VarCharVector strings = (VarCharVector) source.getVector(0);
      final byte[] value = new byte[512];
      Arrays.fill(value, (byte) ' ');
      for (int i = 0; i < 64; i++) {
        strings.setSafe(i, value);
      }
      source.setRowCount(64);

      final ByteArrayOutputStream out = new ByteArrayOutputStream();
      try (ArrowRecordBatch compressed =
              new VectorUnloader(source, /*includeNullCount*/ true, codec, /*alignBuffers*/ true)
                  .getRecordBatch();
          WriteChannel channel = new WriteChannel(Channels.newChannel(out))) {
        layout = compressed.getBuffersLayout();
        block = MessageSerializer.serialize(channel, compressed);
      }
      bytes = out.toByteArray();
    }

    final ArrowBuffer last = layout.get(layout.size() - 1);
    final int at =
        (int)
            (block.getMetadataLength()
                + last.getOffset()
                + CompressionUtil.SIZE_OF_UNCOMPRESSED_LENGTH);
    assertTrue(last.getSize() > CompressionUtil.SIZE_OF_UNCOMPRESSED_LENGTH + Integer.BYTES);
    Arrays.fill(bytes, at, at + Integer.BYTES, (byte) 0x7f);

    try (ReadChannel in = new ReadChannel(new ByteArrayReadableSeekableByteChannel(bytes))) {
      return MessageSerializer.deserializeRecordBatch(in, allocator);
    }
  }

  static Collection<Arguments> codecs() {
    List<Arguments> params = new ArrayList<>();

    int[] lengths = new int[] {10, 100, 1000};
    for (int len : lengths) {
      CompressionCodec dumbCodec = NoCompressionCodec.INSTANCE;
      params.add(Arguments.arguments(len, dumbCodec));

      CompressionCodec lz4Codec = new Lz4CompressionCodec();
      params.add(Arguments.arguments(len, lz4Codec));

      CompressionCodec zstdCodec = new ZstdCompressionCodec();
      params.add(Arguments.arguments(len, zstdCodec));

      CompressionCodec zstdCodecAndCompressionLevel = new ZstdCompressionCodec(7);
      params.add(Arguments.arguments(len, zstdCodecAndCompressionLevel));
    }
    return params;
  }

  private List<ArrowBuf> compressBuffers(CompressionCodec codec, List<ArrowBuf> inputBuffers) {
    List<ArrowBuf> outputBuffers = new ArrayList<>(inputBuffers.size());
    for (ArrowBuf buf : inputBuffers) {
      outputBuffers.add(codec.compress(allocator, buf));
    }
    return outputBuffers;
  }

  private List<ArrowBuf> deCompressBuffers(CompressionCodec codec, List<ArrowBuf> inputBuffers) {
    List<ArrowBuf> outputBuffers = new ArrayList<>(inputBuffers.size());
    for (ArrowBuf buf : inputBuffers) {
      outputBuffers.add(codec.decompress(allocator, buf));
    }
    return outputBuffers;
  }

  private void assertWriterIndex(List<ArrowBuf> decompressedBuffers) {
    for (ArrowBuf decompressedBuf : decompressedBuffers) {
      assertTrue(decompressedBuf.writerIndex() > 0);
    }
  }

  @ParameterizedTest
  @MethodSource("codecs")
  void testCompressFixedWidthBuffers(int vectorLength, CompressionCodec codec) throws Exception {
    // prepare vector to compress
    IntVector origVec = new IntVector("vec", allocator);
    origVec.allocateNew(vectorLength);
    for (int i = 0; i < vectorLength; i++) {
      if (i % 10 == 0) {
        origVec.setNull(i);
      } else {
        origVec.set(i, i);
      }
    }
    origVec.setValueCount(vectorLength);
    int nullCount = origVec.getNullCount();

    // compress & decompress
    List<ArrowBuf> origBuffers = origVec.getFieldBuffers();
    List<ArrowBuf> compressedBuffers = compressBuffers(codec, origBuffers);
    List<ArrowBuf> decompressedBuffers = deCompressBuffers(codec, compressedBuffers);

    assertEquals(2, decompressedBuffers.size());
    assertWriterIndex(decompressedBuffers);

    // orchestrate new vector
    IntVector newVec = new IntVector("new vec", allocator);
    newVec.loadFieldBuffers(new ArrowFieldNode(vectorLength, nullCount), decompressedBuffers);

    // verify new vector
    assertEquals(vectorLength, newVec.getValueCount());
    for (int i = 0; i < vectorLength; i++) {
      if (i % 10 == 0) {
        assertTrue(newVec.isNull(i));
      } else {
        assertEquals(i, newVec.get(i));
      }
    }

    newVec.close();
    AutoCloseables.close(decompressedBuffers);
  }

  @ParameterizedTest
  @MethodSource("codecs")
  void testCompressVariableWidthBuffers(int vectorLength, CompressionCodec codec) throws Exception {
    // prepare vector to compress
    VarCharVector origVec = new VarCharVector("vec", allocator);
    origVec.allocateNew();
    for (int i = 0; i < vectorLength; i++) {
      if (i % 10 == 0) {
        origVec.setNull(i);
      } else {
        origVec.setSafe(i, String.valueOf(i).getBytes(StandardCharsets.UTF_8));
      }
    }
    origVec.setValueCount(vectorLength);
    int nullCount = origVec.getNullCount();

    // compress & decompress
    List<ArrowBuf> origBuffers = origVec.getFieldBuffers();
    List<ArrowBuf> compressedBuffers = compressBuffers(codec, origBuffers);
    List<ArrowBuf> decompressedBuffers = deCompressBuffers(codec, compressedBuffers);

    assertEquals(3, decompressedBuffers.size());
    assertWriterIndex(decompressedBuffers);

    // orchestrate new vector
    VarCharVector newVec = new VarCharVector("new vec", allocator);
    newVec.loadFieldBuffers(new ArrowFieldNode(vectorLength, nullCount), decompressedBuffers);

    // verify new vector
    assertEquals(vectorLength, newVec.getValueCount());
    for (int i = 0; i < vectorLength; i++) {
      if (i % 10 == 0) {
        assertTrue(newVec.isNull(i));
      } else {
        assertArrayEquals(String.valueOf(i).getBytes(StandardCharsets.UTF_8), newVec.get(i));
      }
    }

    newVec.close();
    AutoCloseables.close(decompressedBuffers);
  }

  @ParameterizedTest
  @MethodSource("codecs")
  void testEmptyBuffer(int vectorLength, CompressionCodec codec) throws Exception {
    final VarBinaryVector origVec = new VarBinaryVector("vec", allocator);

    origVec.allocateNew(vectorLength);

    // Do not set any values (all missing)
    origVec.setValueCount(vectorLength);

    final List<ArrowBuf> origBuffers = origVec.getFieldBuffers();
    final List<ArrowBuf> compressedBuffers = compressBuffers(codec, origBuffers);
    final List<ArrowBuf> decompressedBuffers = deCompressBuffers(codec, compressedBuffers);

    // orchestrate new vector
    VarBinaryVector newVec = new VarBinaryVector("new vec", allocator);
    newVec.loadFieldBuffers(new ArrowFieldNode(vectorLength, vectorLength), decompressedBuffers);

    // verify new vector
    assertEquals(vectorLength, newVec.getValueCount());
    for (int i = 0; i < vectorLength; i++) {
      assertTrue(newVec.isNull(i));
    }

    newVec.close();
    AutoCloseables.close(decompressedBuffers);
  }

  static Stream<CompressionCodec> compressingCodecs() {
    return Stream.of(new Lz4CompressionCodec(), new ZstdCompressionCodec());
  }

  @ParameterizedTest
  @MethodSource("compressingCodecs")
  void testEmptyBufferWritesUncompressedSentinel(CompressionCodec codec) {
    // GH-1196: an empty buffer must be encoded with the uncompressed-length
    // sentinel (-1), not 0. A 0 prefix is undefined in the Arrow IPC format and
    // is rejected by the C++ and Python implementations, even though Java itself
    // accepts it on read.
    ArrowBuf empty = allocator.buffer(1);
    empty.writerIndex(0);

    // compress() takes ownership of and closes the input buffer
    ArrowBuf compressed = codec.compress(allocator, empty);

    assertEquals(
        CompressionUtil.NO_COMPRESSION_LENGTH,
        compressed.getLong(0),
        "empty buffer must use the -1 uncompressed sentinel, not 0");

    // and it must still round-trip back to an empty buffer
    ArrowBuf decompressed = codec.decompress(allocator, compressed);
    assertEquals(0L, decompressed.writerIndex());

    decompressed.close();
  }

  @Test
  void testLz4DecompressRejectsWrongLength() {
    byte[] data = new byte[512]; // all zeros, highly compressible
    ArrowBuf orig = allocator.buffer(data.length);
    orig.setBytes(0, data);
    orig.writerIndex(data.length);

    CompressionCodec codec = new Lz4CompressionCodec();
    ArrowBuf compressed = codec.compress(allocator, orig);

    // tamper with the 8-byte uncompressed-length prefix so it no longer matches
    // the real decompressed size
    compressed.setLong(0, 1_000_000L);

    RuntimeException e =
        assertThrows(RuntimeException.class, () -> codec.decompress(allocator, compressed));
    assertTrue(e.getMessage().contains("decompressed length"));
    compressed.close();
  }

  private static Stream<CompressionUtil.CodecType> codecTypes() {
    return Arrays.stream(CompressionUtil.CodecType.values());
  }

  @ParameterizedTest
  @MethodSource("codecTypes")
  void testReadWriteStream(CompressionUtil.CodecType codec) throws Exception {
    withRoot(
        codec,
        (factory, root) -> {
          ByteArrayOutputStream compressedStream = new ByteArrayOutputStream();
          try (final ArrowStreamWriter writer =
              new ArrowStreamWriter(
                  root,
                  new DictionaryProvider.MapDictionaryProvider(),
                  Channels.newChannel(compressedStream),
                  IpcOption.DEFAULT,
                  factory,
                  codec,
                  Optional.of(7))) {
            writer.start();
            writer.writeBatch();
            writer.end();
          } catch (IOException e) {
            throw new RuntimeException(e);
          }

          try (ArrowStreamReader reader =
              new ArrowStreamReader(
                  new ByteArrayReadableSeekableByteChannel(compressedStream.toByteArray()),
                  allocator,
                  factory)) {
            assertTrue(reader.loadNextBatch());
            assertTrue(root.equals(reader.getVectorSchemaRoot()));
            assertFalse(reader.loadNextBatch());
          } catch (IOException e) {
            throw new RuntimeException(e);
          }
        });
  }

  @ParameterizedTest
  @MethodSource("codecTypes")
  void testReadWriteFile(CompressionUtil.CodecType codec) throws Exception {
    withRoot(
        codec,
        (factory, root) -> {
          ByteArrayOutputStream compressedStream = new ByteArrayOutputStream();
          try (final ArrowFileWriter writer =
              new ArrowFileWriter(
                  root,
                  new DictionaryProvider.MapDictionaryProvider(),
                  Channels.newChannel(compressedStream),
                  new HashMap<>(),
                  IpcOption.DEFAULT,
                  factory,
                  codec,
                  Optional.of(7))) {
            writer.start();
            writer.writeBatch();
            writer.end();
          } catch (IOException e) {
            throw new RuntimeException(e);
          }

          try (ArrowFileReader reader =
              new ArrowFileReader(
                  new ByteArrayReadableSeekableByteChannel(compressedStream.toByteArray()),
                  allocator,
                  factory)) {
            assertTrue(reader.loadNextBatch());
            assertTrue(root.equals(reader.getVectorSchemaRoot()));
            assertFalse(reader.loadNextBatch());
          } catch (IOException e) {
            throw new RuntimeException(e);
          }
        });
  }

  /** Unloading a vector should not free source buffers. */
  @ParameterizedTest
  @MethodSource("codecTypes")
  void testUnloadCompressed(CompressionUtil.CodecType codec) {
    withRoot(
        codec,
        (factory, root) -> {
          root.getFieldVectors()
              .forEach(
                  (vector) -> {
                    Arrays.stream(vector.getBuffers(/*clear*/ false))
                        .forEach(
                            (buf) -> {
                              assertNotEquals(0, buf.getReferenceManager().getRefCount());
                            });
                  });

          final VectorUnloader unloader =
              new VectorUnloader(
                  root, /*includeNullCount*/
                  true,
                  factory.createCodec(codec), /*alignBuffers*/
                  true);
          unloader.getRecordBatch().close();

          root.getFieldVectors()
              .forEach(
                  (vector) -> {
                    Arrays.stream(vector.getBuffers(/*clear*/ false))
                        .forEach(
                            (buf) -> {
                              assertNotEquals(0, buf.getReferenceManager().getRefCount());
                            });
                  });
        });
  }

  /**
   * A batch built by {@link VectorUnloader} holds the only reference to each compressed buffer, so
   * loading it must not let decompression release that reference before the loader retains it.
   */
  @ParameterizedTest
  @MethodSource("codecTypes")
  void testLoadUnloadedCompressedBatch(CompressionUtil.CodecType codec) {
    withRoot(
        codec,
        (factory, root) -> {
          final VectorUnloader unloader =
              new VectorUnloader(
                  root, /*includeNullCount*/
                  true,
                  factory.createCodec(codec), /*alignBuffers*/
                  true);
          try (ArrowRecordBatch batch = unloader.getRecordBatch();
              VectorSchemaRoot target = VectorSchemaRoot.create(root.getSchema(), allocator)) {
            new VectorLoader(target, factory).load(batch);
            assertEquals(root.contentToTSVString(), target.contentToTSVString());
          }
        });
  }

  void withRoot(
      CompressionUtil.CodecType codec,
      BiConsumer<CompressionCodec.Factory, VectorSchemaRoot> testBody) {
    final Schema schema =
        new Schema(
            Arrays.asList(
                Field.nullable("ints", new ArrowType.Int(32, true)),
                Field.nullable("strings", ArrowType.Utf8.INSTANCE)));
    CompressionCodec.Factory factory =
        codec == CompressionUtil.CodecType.NO_COMPRESSION
            ? NoCompressionCodec.Factory.INSTANCE
            : CommonsCompressionFactory.INSTANCE;
    try (final VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
      final IntVector ints = (IntVector) root.getVector(0);
      final VarCharVector strings = (VarCharVector) root.getVector(1);
      // Doesn't get compressed
      ints.setSafe(0, 0x4a3e);
      ints.setSafe(1, 0x8aba);
      ints.setSafe(2, 0x4362);
      ints.setSafe(3, 0x383f);
      // Gets compressed
      String compressibleString = "                "; // 16 bytes
      compressibleString = compressibleString + compressibleString;
      compressibleString = compressibleString + compressibleString;
      compressibleString = compressibleString + compressibleString;
      compressibleString = compressibleString + compressibleString;
      compressibleString = compressibleString + compressibleString; // 512 bytes
      byte[] compressibleData = compressibleString.getBytes(StandardCharsets.UTF_8);
      strings.setSafe(0, compressibleData);
      strings.setSafe(1, compressibleData);
      strings.setSafe(2, compressibleData);
      strings.setSafe(3, compressibleData);
      root.setRowCount(4);

      testBody.accept(factory, root);
    }
  }
}
