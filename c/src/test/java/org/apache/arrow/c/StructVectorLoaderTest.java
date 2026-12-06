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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.VectorUnloader;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.compression.AbstractCompressionCodec;
import org.apache.arrow.vector.compression.CompressionCodec;
import org.apache.arrow.vector.compression.CompressionUtil;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests for {@link StructVectorLoader} with a compressed batch. */
public class StructVectorLoaderTest {
  private static final Schema SCHEMA =
      new Schema(
          Arrays.asList(
              Field.nullable("ints", new ArrowType.Int(32, true)),
              Field.nullable("strings", ArrowType.Utf8.INSTANCE)));
  private static final int ROWS = 4;

  private BufferAllocator allocator;

  @BeforeEach
  public void setUp() {
    allocator = new RootAllocator();
  }

  @AfterEach
  public void tearDown() {
    allocator.close();
  }

  /**
   * A batch built by {@link VectorUnloader} holds the only reference to each compressed buffer, so
   * loading it must not let decompression release that reference before the loader retains it.
   */
  @Test
  public void testLoadUnloadedCompressedBatch() {
    try (VectorSchemaRoot source = createSource();
        ArrowRecordBatch batch = unload(source);
        StructVector loaded =
            new StructVectorLoader(SCHEMA, CopyCodec.FACTORY).load(allocator, batch)) {
      final IntVector ints = loaded.getChild("ints", IntVector.class);
      final VarCharVector strings = loaded.getChild("strings", VarCharVector.class);
      assertEquals(ROWS, loaded.getValueCount());
      for (int i = 0; i < ROWS; i++) {
        assertEquals(i, ints.get(i));
        assertEquals("value" + i, new String(strings.get(i), StandardCharsets.UTF_8));
      }
    }
  }

  /** A field that fails to decompress releases the fields loaded before it as well as its own. */
  @Test
  public void testDecompressionFailureReleasesLoadedFields() {
    try (VectorSchemaRoot source = createSource();
        ArrowRecordBatch batch = unload(source)) {
      // the last buffer is the strings data: give it an uncompressed length it does not have
      final List<ArrowBuf> buffers = batch.getBuffers();
      buffers.get(buffers.size() - 1).setLong(0, 1L);
      final long allocatedBefore = allocator.getAllocatedMemory();
      final StructVectorLoader loader = new StructVectorLoader(SCHEMA, CopyCodec.FACTORY);

      assertThrows(IllegalStateException.class, () -> loader.load(allocator, batch));
      assertEquals(allocatedBefore, allocator.getAllocatedMemory());
    }
  }

  /** A batch with too few buffers fails naming the field, and releases what it had loaded. */
  @Test
  public void testMissingBufferNamesField() {
    try (VectorSchemaRoot source = createSource();
        ArrowRecordBatch unloaded = unload(source);
        ArrowRecordBatch truncated =
            new ArrowRecordBatch(
                unloaded.getLength(),
                unloaded.getNodes(),
                unloaded.getBuffers().subList(0, unloaded.getBuffers().size() - 1),
                unloaded.getBodyCompression())) {
      final long allocatedBefore = allocator.getAllocatedMemory();
      final StructVectorLoader loader = new StructVectorLoader(SCHEMA, CopyCodec.FACTORY);

      final IllegalArgumentException e =
          assertThrows(IllegalArgumentException.class, () -> loader.load(allocator, truncated));
      assertTrue(e.getMessage().startsWith("no more buffers for field strings"), e.getMessage());
      assertEquals(allocatedBefore, allocator.getAllocatedMemory());
    }
  }

  private VectorSchemaRoot createSource() {
    final VectorSchemaRoot root = VectorSchemaRoot.create(SCHEMA, allocator);
    final IntVector ints = (IntVector) root.getVector("ints");
    final VarCharVector strings = (VarCharVector) root.getVector("strings");
    for (int i = 0; i < ROWS; i++) {
      ints.setSafe(i, i);
      strings.setSafe(i, ("value" + i).getBytes(StandardCharsets.UTF_8));
    }
    root.setRowCount(ROWS);
    return root;
  }

  private static ArrowRecordBatch unload(VectorSchemaRoot root) {
    return new VectorUnloader(
            root, /*includeNullCount*/ true, new CopyCodec(), /*alignBuffers*/ true)
        .getRecordBatch();
  }

  /**
   * Stores each buffer as it is behind the uncompressed-length prefix, so every non-empty buffer
   * goes through decompression, and rejects a buffer whose prefix does not match its contents.
   */
  private static final class CopyCodec extends AbstractCompressionCodec {
    static final CompressionCodec.Factory FACTORY =
        new CompressionCodec.Factory() {
          @Override
          public CompressionCodec createCodec(CompressionUtil.CodecType codecType) {
            return new CopyCodec();
          }

          @Override
          public CompressionCodec createCodec(
              CompressionUtil.CodecType codecType, int compressionLevel) {
            return new CopyCodec();
          }
        };

    @Override
    protected ArrowBuf doCompress(BufferAllocator allocator, ArrowBuf uncompressedBuffer) {
      final long length = uncompressedBuffer.writerIndex();
      final ArrowBuf compressed =
          allocator.buffer(CompressionUtil.SIZE_OF_UNCOMPRESSED_LENGTH + length);
      compressed.setBytes(
          CompressionUtil.SIZE_OF_UNCOMPRESSED_LENGTH, uncompressedBuffer, 0, length);
      compressed.writerIndex(CompressionUtil.SIZE_OF_UNCOMPRESSED_LENGTH + length);
      return compressed;
    }

    @Override
    protected ArrowBuf doDecompress(BufferAllocator allocator, ArrowBuf compressedBuffer) {
      final long length = readUncompressedLength(compressedBuffer);
      final long stored =
          compressedBuffer.writerIndex() - CompressionUtil.SIZE_OF_UNCOMPRESSED_LENGTH;
      if (length != stored) {
        throw new IllegalStateException("Expected " + length + " bytes but found " + stored);
      }
      final ArrowBuf decompressed = allocator.buffer(length);
      decompressed.setBytes(
          0, compressedBuffer, CompressionUtil.SIZE_OF_UNCOMPRESSED_LENGTH, length);
      decompressed.writerIndex(length);
      return decompressed;
    }

    @Override
    public CompressionUtil.CodecType getCodecType() {
      return CompressionUtil.CodecType.LZ4_FRAME;
    }
  }
}
