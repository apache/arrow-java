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

import static java.util.Arrays.asList;
import static org.apache.arrow.memory.util.LargeMemoryUtil.checkedCastToInt;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.flatbuffers.FlatBufferBuilder;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.Channels;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;
import org.apache.arrow.flatbuf.Buffer;
import org.apache.arrow.flatbuf.FieldNode;
import org.apache.arrow.flatbuf.MessageHeader;
import org.apache.arrow.flatbuf.RecordBatch;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.ipc.message.ArrowBlock;
import org.apache.arrow.vector.ipc.message.ArrowFieldNode;
import org.apache.arrow.vector.ipc.message.ArrowMessage;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.MetadataVersion;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

public class MessageSerializerTest {

  public static ArrowBuf buf(BufferAllocator alloc, byte[] bytes) {
    ArrowBuf buffer = alloc.buffer(bytes.length);
    buffer.writeBytes(bytes);
    return buffer;
  }

  public static byte[] array(ArrowBuf buf) {
    byte[] bytes = new byte[checkedCastToInt(buf.readableBytes())];
    buf.readBytes(bytes);
    return bytes;
  }

  private int intToByteRoundtrip(int v, byte[] bytes) {
    MessageSerializer.intToBytes(v, bytes);
    return MessageSerializer.bytesToInt(bytes);
  }

  @Test
  public void testIntToBytes() {
    byte[] bytes = new byte[4];
    int[] values = new int[] {1, 15, 1 << 8, 1 << 16, Integer.MAX_VALUE};
    for (int v : values) {
      assertEquals(intToByteRoundtrip(v, bytes), v);
    }
  }

  @Test
  public void testWriteMessageBufferAligned() throws IOException {
    ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
    WriteChannel out = new WriteChannel(Channels.newChannel(outputStream));

    // This is not a valid Arrow Message, only to test writing and alignment
    ByteBuffer buffer = ByteBuffer.allocate(8).order(ByteOrder.nativeOrder());
    buffer.putInt(1);
    buffer.putInt(2);
    buffer.flip();

    int bytesWritten = MessageSerializer.writeMessageBuffer(out, 8, buffer);
    assertEquals(16, bytesWritten);

    buffer.rewind();
    buffer.putInt(3);
    buffer.flip();
    bytesWritten = MessageSerializer.writeMessageBuffer(out, 4, buffer);
    assertEquals(16, bytesWritten);

    ByteArrayInputStream inputStream = new ByteArrayInputStream(outputStream.toByteArray());
    ReadChannel in = new ReadChannel(Channels.newChannel(inputStream));
    ByteBuffer result = ByteBuffer.allocate(32).order(ByteOrder.nativeOrder());
    in.readFully(result);
    result.rewind();

    // First message continuation, size, and 2 int values
    assertEquals(MessageSerializer.IPC_CONTINUATION_TOKEN, result.getInt());
    // message length is represented in little endian
    result.order(ByteOrder.LITTLE_ENDIAN);
    assertEquals(8, result.getInt());
    result.order(ByteOrder.nativeOrder());
    assertEquals(1, result.getInt());
    assertEquals(2, result.getInt());

    // Second message continuation, size, 1 int value and 4 bytes padding
    assertEquals(MessageSerializer.IPC_CONTINUATION_TOKEN, result.getInt());
    // message length is represented in little endian
    result.order(ByteOrder.LITTLE_ENDIAN);
    assertEquals(8, result.getInt());
    result.order(ByteOrder.nativeOrder());
    assertEquals(3, result.getInt());
    assertEquals(0, result.getInt());
  }

  @Test
  public void testReadMessageWithContinuationTokenThenEndOfStream() throws IOException {
    // A continuation token (0xFFFFFFFF) with no length prefix following it.
    byte[] bytes = new byte[] {(byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF};
    ReadChannel in = new ReadChannel(Channels.newChannel(new ByteArrayInputStream(bytes)));
    assertNull(MessageSerializer.readMessage(in));
  }

  @Test
  public void testReadMessageWithTruncatedLengthAfterContinuationToken() {
    // A continuation token (0xFFFFFFFF) followed by a partial length prefix: the stream is
    // truncated, not cleanly ended.
    byte[] bytes =
        new byte[] {(byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0x04, (byte) 0x00};
    ReadChannel in = new ReadChannel(Channels.newChannel(new ByteArrayInputStream(bytes)));
    assertThrows(IOException.class, () -> MessageSerializer.readMessage(in));
  }

  @Test
  public void testReadMessageRejectsNegativeLength() {
    // Little-endian prefix encoding a negative message length (-5), which is not the
    // continuation token.
    byte[] bytes = new byte[] {(byte) 0xFB, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF};
    ReadChannel in = new ReadChannel(Channels.newChannel(new ByteArrayInputStream(bytes)));
    assertThrows(IOException.class, () -> MessageSerializer.readMessage(in));
  }

  @Test
  public void testSchemaMessageSerialization() throws IOException {
    Schema schema = testSchema();
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    long size = MessageSerializer.serialize(new WriteChannel(Channels.newChannel(out)), schema);
    assertEquals(size, out.toByteArray().length);

    ByteArrayInputStream in = new ByteArrayInputStream(out.toByteArray());
    Schema deserialized =
        MessageSerializer.deserializeSchema(new ReadChannel(Channels.newChannel(in)));
    assertEquals(schema, deserialized);
    assertEquals(1, deserialized.getFields().size());
  }

  @Test
  public void testSchemaDictionaryMessageSerialization() throws IOException {
    DictionaryEncoding dictionary = new DictionaryEncoding(9L, false, new ArrowType.Int(8, true));
    Field field =
        new Field("test", new FieldType(true, ArrowType.Utf8.INSTANCE, dictionary, null), null);
    Schema schema = new Schema(Collections.singletonList(field));
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    long size = MessageSerializer.serialize(new WriteChannel(Channels.newChannel(out)), schema);
    assertEquals(size, out.toByteArray().length);

    ByteArrayInputStream in = new ByteArrayInputStream(out.toByteArray());
    Schema deserialized =
        MessageSerializer.deserializeSchema(new ReadChannel(Channels.newChannel(in)));
    assertEquals(schema, deserialized);
  }

  @Test
  public void testSerializeRecordBatchV4() throws IOException {
    byte[] validity = new byte[] {(byte) 255, 0};
    // second half is "undefined"
    byte[] values = new byte[] {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};

    BufferAllocator alloc = new RootAllocator(Long.MAX_VALUE);
    ArrowBuf validityb = buf(alloc, validity);
    ArrowBuf valuesb = buf(alloc, values);

    ArrowRecordBatch batch =
        new ArrowRecordBatch(16, asList(new ArrowFieldNode(16, 8)), asList(validityb, valuesb));

    // avoid writing legacy ipc format by default
    IpcOption option = new IpcOption(false, MetadataVersion.V4);
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    MessageSerializer.serialize(new WriteChannel(Channels.newChannel(out)), batch, option);

    ByteArrayInputStream in = new ByteArrayInputStream(out.toByteArray());
    ReadChannel channel = new ReadChannel(Channels.newChannel(in));
    ArrowMessage deserialized = MessageSerializer.deserializeMessageBatch(channel, alloc);
    assertEquals(ArrowRecordBatch.class, deserialized.getClass());
    verifyBatch((ArrowRecordBatch) deserialized, validity, values);
  }

  @Test
  public void testSerializeRecordBatchV5() throws Exception {
    byte[] validity = new byte[] {(byte) 255, 0};
    // second half is "undefined"
    byte[] values = new byte[] {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16};

    BufferAllocator alloc = new RootAllocator(Long.MAX_VALUE);
    ArrowBuf validityb = buf(alloc, validity);
    ArrowBuf valuesb = buf(alloc, values);

    ArrowRecordBatch batch =
        new ArrowRecordBatch(16, asList(new ArrowFieldNode(16, 8)), asList(validityb, valuesb));

    // avoid writing legacy ipc format by default
    IpcOption option = new IpcOption(false, MetadataVersion.V5);
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    MessageSerializer.serialize(new WriteChannel(Channels.newChannel(out)), batch, option);
    validityb.close();
    valuesb.close();
    batch.close();

    {
      ByteArrayInputStream in = new ByteArrayInputStream(out.toByteArray());
      ReadChannel channel = new ReadChannel(Channels.newChannel(in));
      ArrowMessage deserialized = MessageSerializer.deserializeMessageBatch(channel, alloc);
      assertEquals(ArrowRecordBatch.class, deserialized.getClass());
      verifyBatch((ArrowRecordBatch) deserialized, validity, values);
      deserialized.close();
    }

    {
      byte[] validBytes = out.toByteArray();
      byte[] missingBytes = Arrays.copyOfRange(validBytes, /* from= */ 0, validBytes.length - 1);

      ByteArrayInputStream in = new ByteArrayInputStream(missingBytes);
      ReadChannel channel = new ReadChannel(Channels.newChannel(in));

      assertThrows(
          IOException.class, () -> MessageSerializer.deserializeMessageBatch(channel, alloc));
    }

    alloc.close();
  }

  @ParameterizedTest
  @MethodSource("invalidFieldNodes")
  public void testInvalidFieldNodeRejectedWithoutLeakingBody(long length, long nullCount) {
    RecordBatch recordBatchFB = recordBatchWithNode(length, nullCount);
    try (BufferAllocator allocator = new RootAllocator()) {
      ArrowBuf body = allocator.buffer(8);
      assertThrows(
          IOException.class, () -> MessageSerializer.deserializeRecordBatch(recordBatchFB, body));
      assertEquals(0, allocator.getAllocatedMemory());
    }
  }

  static Stream<Arguments> invalidFieldNodes() {
    return Stream.of(
        Arguments.of(-100L, 0L),
        Arguments.of(Long.MIN_VALUE, 0L),
        Arguments.of(Integer.MAX_VALUE + 1L, 0L),
        Arguments.of(1L << 32, 0L),
        Arguments.of(10L, -2L));
  }

  @ParameterizedTest
  @MethodSource("validFieldNodes")
  public void testValidFieldNodeDeserialized(long length, long nullCount) throws IOException {
    RecordBatch recordBatchFB = recordBatchWithNode(length, nullCount);
    try (BufferAllocator allocator = new RootAllocator()) {
      ArrowBuf body = allocator.buffer(8);
      try (ArrowRecordBatch batch = MessageSerializer.deserializeRecordBatch(recordBatchFB, body)) {
        ArrowFieldNode node = batch.getNodes().get(0);
        assertEquals(length, node.getLength());
        assertEquals(nullCount, node.getNullCount());
      }
      assertEquals(0, allocator.getAllocatedMemory());
    }
  }

  static Stream<Arguments> validFieldNodes() {
    return Stream.of(
        Arguments.of(0L, 0L), Arguments.of(10L, -1L), Arguments.of((long) Integer.MAX_VALUE, 0L));
  }

  @Test
  public void testNegativeRecordBatchLengthRejectedWithoutLeakingBody() {
    RecordBatch recordBatchFB = recordBatch(-100, 0, 0);
    try (BufferAllocator allocator = new RootAllocator()) {
      ArrowBuf body = allocator.buffer(8);
      assertThrows(
          IOException.class, () -> MessageSerializer.deserializeRecordBatch(recordBatchFB, body));
      assertEquals(0, allocator.getAllocatedMemory());
    }
  }

  @ParameterizedTest
  @MethodSource("invalidBuffers")
  public void testInvalidBufferRejectedWithoutLeakingBody(long offset, long length) {
    RecordBatch recordBatchFB = recordBatch(0, 0, 0, offset, length);
    try (BufferAllocator allocator = new RootAllocator()) {
      ArrowBuf body = allocator.buffer(8);
      assertThrows(
          IOException.class, () -> MessageSerializer.deserializeRecordBatch(recordBatchFB, body));
      assertEquals(0, allocator.getAllocatedMemory());
    }
  }

  static Stream<Arguments> invalidBuffers() {
    return Stream.of(
        // Negative length, but offset + length is still within the body
        Arguments.of(8L, -4L),
        Arguments.of(-8L, 8L),
        Arguments.of(4L, 8L),
        Arguments.of(8L, Long.MAX_VALUE));
  }

  @Test
  public void testDeserializeMessageBatchWithoutBody() throws Exception {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    try (ArrowRecordBatch batch =
        new ArrowRecordBatch(0, Collections.emptyList(), Collections.emptyList())) {
      MessageSerializer.serialize(new WriteChannel(Channels.newChannel(out)), batch);
    }

    try (BufferAllocator allocator = new RootAllocator()) {
      ReadChannel channel =
          new ReadChannel(Channels.newChannel(new ByteArrayInputStream(out.toByteArray())));
      try (ArrowMessage deserialized =
          MessageSerializer.deserializeMessageBatch(channel, allocator)) {
        assertEquals(ArrowRecordBatch.class, deserialized.getClass());
        assertEquals(0, ((ArrowRecordBatch) deserialized).getLength());
      }
      assertEquals(0, allocator.getAllocatedMemory());
    }
  }

  @ParameterizedTest
  @ValueSource(longs = {-1L, 2L, Integer.MAX_VALUE + 1L, Long.MAX_VALUE})
  public void testInvalidVariadicBufferCountRejectedWithoutLeakingBody(long count) {
    RecordBatch recordBatchFB = recordBatchWithVariadicBufferCount(count);
    try (BufferAllocator allocator = new RootAllocator()) {
      ArrowBuf body = allocator.buffer(8);
      assertThrows(
          IOException.class, () -> MessageSerializer.deserializeRecordBatch(recordBatchFB, body));
      assertEquals(0, allocator.getAllocatedMemory());
    }
  }

  @Test
  public void testVariadicBufferCountDeserialized() throws IOException {
    RecordBatch recordBatchFB = recordBatchWithVariadicBufferCount(1);
    try (BufferAllocator allocator = new RootAllocator()) {
      ArrowBuf body = allocator.buffer(8);
      try (ArrowRecordBatch batch = MessageSerializer.deserializeRecordBatch(recordBatchFB, body)) {
        assertEquals(Collections.singletonList(1L), batch.getVariadicBufferCounts());
      }
      assertEquals(0, allocator.getAllocatedMemory());
    }
  }

  @ParameterizedTest
  @MethodSource("unsupportedMessages")
  public void testUnsupportedMessageRejectedWithoutLeakingBody(
      byte headerType, MetadataVersion version, String expectedMessage) throws IOException {
    byte[] message = messageWithBody(headerType, version);
    try (BufferAllocator allocator = new RootAllocator()) {
      ReadChannel channel = readChannel(message);
      IOException e =
          assertThrows(
              IOException.class,
              () -> MessageSerializer.deserializeMessageBatch(channel, allocator));
      assertTrue(e.getMessage().contains(expectedMessage), e.getMessage());
      assertEquals(0, allocator.getAllocatedMemory());
    }
  }

  static Stream<Arguments> unsupportedMessages() {
    return Stream.of(
        Arguments.of(MessageHeader.RecordBatch, MetadataVersion.V3, "incompatible version"),
        Arguments.of(MessageHeader.Tensor, MetadataVersion.V5, "Unexpected message header type"));
  }

  @Test
  public void testTruncatedBlockRejectedWithoutLeaking() {
    ArrowBlock block = new ArrowBlock(0, 16, 8);
    try (BufferAllocator allocator = new RootAllocator()) {
      assertThrows(
          IOException.class,
          () ->
              MessageSerializer.deserializeRecordBatch(readChannel(new byte[4]), block, allocator));
      assertThrows(
          IOException.class,
          () ->
              MessageSerializer.deserializeDictionaryBatch(
                  readChannel(new byte[4]), block, allocator));
      assertEquals(0, allocator.getAllocatedMemory());
    }
  }

  private static ReadChannel readChannel(byte[] bytes) {
    return new ReadChannel(Channels.newChannel(new ByteArrayInputStream(bytes)));
  }

  /** Writes a message of the given header type and version, with an 8 byte body. */
  private static byte[] messageWithBody(byte headerType, MetadataVersion version)
      throws IOException {
    FlatBufferBuilder builder = new FlatBufferBuilder();
    RecordBatch.startNodesVector(builder, 0);
    int nodes = builder.endVector();
    RecordBatch.startBuffersVector(builder, 0);
    int buffers = builder.endVector();
    RecordBatch.startRecordBatch(builder);
    RecordBatch.addNodes(builder, nodes);
    RecordBatch.addBuffers(builder, buffers);
    int header = RecordBatch.endRecordBatch(builder);
    IpcOption option = new IpcOption(false, version);
    ByteBuffer metadata =
        MessageSerializer.serializeMessage(builder, headerType, header, 8, option);

    ByteArrayOutputStream out = new ByteArrayOutputStream();
    WriteChannel channel = new WriteChannel(Channels.newChannel(out));
    MessageSerializer.writeMessageBuffer(channel, metadata.remaining(), metadata, option);
    channel.write(new byte[8]);
    return out.toByteArray();
  }

  /** Builds a record batch with one node, one 8 byte buffer and the given variadic count. */
  private static RecordBatch recordBatchWithVariadicBufferCount(long count) {
    FlatBufferBuilder builder = new FlatBufferBuilder();
    RecordBatch.startNodesVector(builder, 1);
    FieldNode.createFieldNode(builder, 0, 0);
    int nodes = builder.endVector();
    RecordBatch.startBuffersVector(builder, 1);
    Buffer.createBuffer(builder, 0, 8);
    int buffers = builder.endVector();
    int variadicBufferCounts =
        RecordBatch.createVariadicBufferCountsVector(builder, new long[] {count});
    RecordBatch.startRecordBatch(builder);
    RecordBatch.addNodes(builder, nodes);
    RecordBatch.addBuffers(builder, buffers);
    RecordBatch.addVariadicBufferCounts(builder, variadicBufferCounts);
    builder.finish(RecordBatch.endRecordBatch(builder));
    return RecordBatch.getRootAsRecordBatch(builder.dataBuffer());
  }

  private static RecordBatch recordBatchWithNode(long length, long nullCount) {
    return recordBatch(0, length, nullCount);
  }

  /** Builds a record batch with a single node and, if given, a single buffer. */
  private static RecordBatch recordBatch(
      long batchLength, long nodeLength, long nullCount, long... bufferOffsetAndLength) {
    FlatBufferBuilder builder = new FlatBufferBuilder();
    RecordBatch.startNodesVector(builder, 1);
    FieldNode.createFieldNode(builder, nodeLength, nullCount);
    int nodes = builder.endVector();
    if (bufferOffsetAndLength.length == 0) {
      RecordBatch.startBuffersVector(builder, 0);
    } else {
      RecordBatch.startBuffersVector(builder, 1);
      Buffer.createBuffer(builder, bufferOffsetAndLength[0], bufferOffsetAndLength[1]);
    }
    int buffers = builder.endVector();
    RecordBatch.startRecordBatch(builder);
    RecordBatch.addLength(builder, batchLength);
    RecordBatch.addNodes(builder, nodes);
    RecordBatch.addBuffers(builder, buffers);
    builder.finish(RecordBatch.endRecordBatch(builder));
    return RecordBatch.getRootAsRecordBatch(builder.dataBuffer());
  }

  public static Schema testSchema() {
    return new Schema(
        asList(
            new Field(
                "testField",
                FieldType.nullable(new ArrowType.Int(8, true)),
                Collections.<Field>emptyList())));
  }

  // Verifies batch contents matching test schema.
  public static void verifyBatch(ArrowRecordBatch batch, byte[] validity, byte[] values) {
    assertTrue(batch != null);
    List<ArrowFieldNode> nodes = batch.getNodes();
    assertEquals(1, nodes.size());
    ArrowFieldNode node = nodes.get(0);
    assertEquals(16, node.getLength());
    assertEquals(8, node.getNullCount());
    List<ArrowBuf> buffers = batch.getBuffers();
    assertEquals(2, buffers.size());
    assertArrayEquals(validity, MessageSerializerTest.array(buffers.get(0)));
    assertArrayEquals(values, MessageSerializerTest.array(buffers.get(1)));
  }
}
