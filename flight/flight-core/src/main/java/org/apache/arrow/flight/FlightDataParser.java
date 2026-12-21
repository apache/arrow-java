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
package org.apache.arrow.flight;

import com.google.protobuf.CodedInputStream;
import com.google.protobuf.WireFormat;
import io.grpc.Detachable;
import io.grpc.HasByteBuffer;
import io.grpc.KnownLength;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.arrow.flight.impl.Flight.FlightData;
import org.apache.arrow.flight.impl.Flight.FlightDescriptor;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.ForeignAllocation;
import org.apache.arrow.memory.util.MemoryUtil;
import org.apache.arrow.vector.ipc.message.MessageMetadataResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Parses FlightData protobuf messages into ArrowMessage objects.
 *
 * <p>This class handles parsing from both regular InputStreams (with data copying) and ArrowBuf
 * (with zero-copy slicing for large fields like app_metadata and body).
 *
 * <p>Small fields (descriptor, header) are always copied. Large fields (app_metadata, body) use
 * zero-copy slicing when parsing from ArrowBuf.
 */
final class FlightDataParser {
  private static final AtomicLong ALLOCATOR_ID = new AtomicLong();

  // Protobuf wire format tags for FlightData fields
  private static final int DESCRIPTOR_TAG =
      (FlightData.FLIGHT_DESCRIPTOR_FIELD_NUMBER << 3) | WireFormat.WIRETYPE_LENGTH_DELIMITED;
  private static final int HEADER_TAG =
      (FlightData.DATA_HEADER_FIELD_NUMBER << 3) | WireFormat.WIRETYPE_LENGTH_DELIMITED;
  private static final int BODY_TAG =
      (FlightData.DATA_BODY_FIELD_NUMBER << 3) | WireFormat.WIRETYPE_LENGTH_DELIMITED;
  private static final int APP_METADATA_TAG =
      (FlightData.APP_METADATA_FIELD_NUMBER << 3) | WireFormat.WIRETYPE_LENGTH_DELIMITED;
  private static final int FIXED32_SIZE = 4;
  private static final int FIXED64_SIZE = 8;
  private static final int MAX_VARINT_SIZE = 10;

  private static int validateFieldLength(int size) throws IOException {
    if (size < 0) {
      throw new IOException("Malformed FlightData frame: negative field length " + size);
    }
    return size;
  }

  private static int validateFieldLength(int size, int remaining) throws IOException {
    validateFieldLength(size);
    if (size > remaining) {
      throw fieldTooLong(size, remaining);
    }
    return size;
  }

  private static IOException fieldTooLong(long size, long remaining) {
    return new IOException(
        "Malformed FlightData frame: field length "
            + size
            + " exceeds "
            + remaining
            + " bytes remaining in the message");
  }

  private static void skipFully(InputStream stream, long size) throws IOException {
    long remaining = size;
    while (remaining > 0) {
      long skipped = stream.skip(remaining);
      if (skipped > 0) {
        remaining -= skipped;
      } else if (stream.read() == -1) {
        throw fieldTooLong(size, size - remaining);
      } else {
        remaining--;
      }
    }
  }

  /** Base class for FlightData readers with common parsing logic. */
  abstract static class FlightDataReader {
    protected final BufferAllocator allocator;

    protected FlightDescriptor descriptor;
    protected MessageMetadataResult header;
    protected ArrowBuf appMetadata;
    protected ArrowBuf body;

    FlightDataReader(BufferAllocator allocator) {
      this.allocator = allocator;
    }

    /** Parses the FlightData and returns an ArrowMessage. */
    final ArrowMessage toMessage() {
      try {
        parseFields();
        ArrowBuf adjustedBody = adjustBodyForHeaderType();
        ArrowMessage message =
            new ArrowMessage(descriptor, header, appMetadata, adjustedBody, getMessageAllocator());
        // Ownership transferred to ArrowMessage
        appMetadata = null;
        body = null;
        return message;
      } catch (Exception e) {
        throw new RuntimeException(e);
      } finally {
        cleanup();
      }
    }

    private ArrowBuf adjustBodyForHeaderType() {
      if (header == null) {
        return body;
      }
      switch (ArrowMessage.HeaderType.getHeader(header.headerType())) {
        case SCHEMA:
          if (body != null && body.capacity() == 0) {
            body.close();
            return null;
          }
          break;
        case DICTIONARY_BATCH:
        case RECORD_BATCH:
          if (body == null) {
            return allocator.getEmpty();
          }
          break;
        case NONE:
        case TENSOR:
        default:
          break;
      }
      return body;
    }

    private void parseFields() throws IOException {
      while (hasRemaining()) {
        int tag = readTag();
        if (tag == -1) {
          break;
        }
        switch (tag) {
          case DESCRIPTOR_TAG:
            {
              byte[] bytes = readBytes(readLength());
              descriptor = FlightDescriptor.parseFrom(bytes);
              break;
            }
          case HEADER_TAG:
            {
              int size = readLength();
              byte[] bytes = readBytes(size);
              header = MessageMetadataResult.create(ByteBuffer.wrap(bytes), size);
              break;
            }
          case APP_METADATA_TAG:
            {
              int size = readLength();
              // Called before reading a new value to handle duplicate protobuf fields
              // (last occurrence wins per spec) and prevent memory leaks.
              closeAppMetadata();
              appMetadata = readBuffer(size);
              break;
            }
          case BODY_TAG:
            {
              int size = readLength();
              // Called before reading a new value to handle duplicate protobuf fields
              // (last occurrence wins per spec) and prevent memory leaks.
              closeBody();
              body = readBuffer(size);
              break;
            }
          default:
            // As in protobuf, unknown fields and known field numbers with a different wire type
            // are skipped.
            skipField(tag, 0);
        }
      }
    }

    private void skipField(int tag, int depth) throws IOException {
      switch (WireFormat.getTagWireType(tag)) {
        case WireFormat.WIRETYPE_VARINT:
          skipVarint();
          break;
        case WireFormat.WIRETYPE_FIXED64:
          skipBytes(FIXED64_SIZE);
          break;
        case WireFormat.WIRETYPE_LENGTH_DELIMITED:
          skipBytes(readLength());
          break;
        case WireFormat.WIRETYPE_START_GROUP:
          if (depth >= ArrowMessage.MAX_PROTOBUF_SKIP_GROUP_DEPTH) {
            throw new IOException(
                "Malformed FlightData frame: groups nested deeper than "
                    + ArrowMessage.MAX_PROTOBUF_SKIP_GROUP_DEPTH
                    + " levels");
          }
          skipGroup(WireFormat.getTagFieldNumber(tag), depth + 1);
          break;
        case WireFormat.WIRETYPE_FIXED32:
          skipBytes(FIXED32_SIZE);
          break;
        default:
          throw new IOException(
              "Malformed FlightData frame: unexpected wire type "
                  + WireFormat.getTagWireType(tag)
                  + " for field "
                  + WireFormat.getTagFieldNumber(tag));
      }
    }

    private void skipGroup(int fieldNumber, int depth) throws IOException {
      while (hasRemaining()) {
        int tag = readTag();
        if (tag < 0) {
          break;
        }
        if (tag == 0) {
          throw new IOException(
              "Malformed FlightData frame: invalid tag 0 in group " + fieldNumber);
        }
        if (WireFormat.getTagWireType(tag) == WireFormat.WIRETYPE_END_GROUP) {
          if (WireFormat.getTagFieldNumber(tag) != fieldNumber) {
            throw new IOException(
                "Malformed FlightData frame: group "
                    + fieldNumber
                    + " ended by group "
                    + WireFormat.getTagFieldNumber(tag));
          }
          return;
        }
        skipField(tag, depth);
      }
      throw new IOException("Malformed FlightData frame: unterminated group " + fieldNumber);
    }

    private void skipVarint() throws IOException {
      for (int i = 0; i < MAX_VARINT_SIZE; i++) {
        int b = readByte();
        if (b == -1) {
          throw new IOException("Malformed FlightData frame: truncated varint");
        }
        if ((b & 0x80) == 0) {
          return;
        }
      }
      throw new IOException(
          "Malformed FlightData frame: varint longer than " + MAX_VARINT_SIZE + " bytes");
    }

    /** Returns true if there is more data to read. */
    protected abstract boolean hasRemaining() throws IOException;

    /** Reads the next protobuf tag, or -1 if no more data. */
    protected abstract int readTag() throws IOException;

    /** Reads a varint-encoded length. */
    protected abstract int readLength() throws IOException;

    /** Reads the specified number of bytes into a new byte array. */
    protected abstract byte[] readBytes(int size) throws IOException;

    /** Reads the specified number of bytes into an ArrowBuf. */
    protected abstract ArrowBuf readBuffer(int size) throws IOException;

    /** Reads one byte, or returns -1 at end of input. */
    protected abstract int readByte() throws IOException;

    /** Skips exactly the specified number of bytes. */
    protected abstract void skipBytes(int size) throws IOException;

    /** Additional resources that should be transferred to the parsed ArrowMessage. */
    protected BufferAllocator getMessageAllocator() {
      return null;
    }

    /** Called in finally block to clean up resources. Subclasses can override to add cleanup. */
    protected void cleanup() {
      closeAppMetadata();
      closeBody();
    }

    private void closeAppMetadata() {
      if (appMetadata != null) {
        appMetadata.close();
        appMetadata = null;
      }
    }

    private void closeBody() {
      if (body != null) {
        body.close();
        body = null;
      }
    }
  }

  /** Parses FlightData from an InputStream, copying data into Arrow-managed buffers. */
  static final class InputStreamReader extends FlightDataReader {
    private final InputStream stream;

    InputStreamReader(BufferAllocator allocator, InputStream stream) {
      super(allocator);
      this.stream = stream;
    }

    @Override
    protected boolean hasRemaining() throws IOException {
      return stream.available() > 0;
    }

    @Override
    protected int readTag() throws IOException {
      int tagFirstByte = stream.read();
      if (tagFirstByte == -1) {
        return -1;
      }
      return CodedInputStream.readRawVarint32(tagFirstByte, stream);
    }

    @Override
    protected int readByte() throws IOException {
      return stream.read();
    }

    @Override
    protected void skipBytes(int size) throws IOException {
      skipFully(stream, size);
    }

    @Override
    protected int readLength() throws IOException {
      int firstByte = stream.read();
      int size = CodedInputStream.readRawVarint32(firstByte, stream);
      return stream instanceof KnownLength
          ? validateFieldLength(size, stream.available())
          : validateFieldLength(size);
    }

    @Override
    protected byte[] readBytes(int size) throws IOException {
      byte[] bytes = stream.readNBytes(size);
      if (bytes.length != size) {
        throw fieldTooLong(size, bytes.length);
      }
      return bytes;
    }

    @Override
    protected ArrowBuf readBuffer(int size) throws IOException {
      byte[] heapBytes = readBytes(size);
      ArrowBuf buf = allocator.buffer(size);
      try {
        buf.writeBytes(heapBytes);
        return buf;
      } catch (RuntimeException e) {
        buf.close();
        throw e;
      }
    }
  }

  /** Parses FlightData from an ArrowBuf, using zero-copy slicing for large fields. */
  static final class ArrowBufReader extends FlightDataReader {
    private static final Logger LOG = LoggerFactory.getLogger(ArrowBufReader.class);

    private final BufferAllocator messageAllocator;
    private final ArrowBuf backingBuffer;
    private final CodedInputStream codedInput;
    private boolean transferred;

    ArrowBufReader(
        BufferAllocator allocator, BufferAllocator messageAllocator, ArrowBuf backingBuffer) {
      super(allocator);
      this.messageAllocator = messageAllocator;
      this.backingBuffer = backingBuffer;
      ByteBuffer buffer = backingBuffer.nioBuffer(0, (int) backingBuffer.capacity());
      this.codedInput = CodedInputStream.newInstance(buffer);
    }

    static ArrowBufReader tryArrowBufReader(BufferAllocator allocator, InputStream stream) {
      if (!(stream instanceof Detachable) || !(stream instanceof HasByteBuffer)) {
        return null;
      }

      HasByteBuffer hasByteBuffer = (HasByteBuffer) stream;
      if (!hasByteBuffer.byteBufferSupported()) {
        return null;
      }

      ByteBuffer peekBuffer = hasByteBuffer.getByteBuffer();
      if (peekBuffer == null || !peekBuffer.isDirect()) {
        return null;
      }

      try {
        int available = stream.available();
        if (available > 0 && peekBuffer.remaining() < available) {
          return null;
        }
      } catch (IOException ioe) {
        return null;
      }

      InputStream detachedStream = ((Detachable) stream).detach();
      ByteBuffer detachedBuffer = ((HasByteBuffer) detachedStream).getByteBuffer();

      long bufferAddress = MemoryUtil.getByteBufferAddress(detachedBuffer);
      int bufferSize = Objects.requireNonNull(detachedBuffer).remaining();

      ForeignAllocation foreignAllocation =
          new ForeignAllocation(bufferSize, bufferAddress + detachedBuffer.position()) {
            @Override
            protected void release0() {
              closeQuietly(detachedStream);
            }
          };

      BufferAllocator messageAllocator =
          allocator.newChildAllocator(
              // Keep detached transport memory scoped to this message until a downstream retain.
              "arrow-msg-" + ALLOCATOR_ID.incrementAndGet(), 0, bufferSize);

      try {
        ArrowBuf backingBuffer = messageAllocator.wrapForeignAllocation(foreignAllocation);
        return new ArrowBufReader(allocator, messageAllocator, backingBuffer);
      } catch (Throwable t) {
        closeQuietly(messageAllocator);
        closeQuietly(detachedStream);
        throw t;
      }
    }

    private static void closeQuietly(InputStream stream) {
      if (stream != null) {
        try {
          stream.close();
        } catch (IOException e) {
          LOG.debug("Error closing detached gRPC stream", e);
        }
      }
    }

    private static void closeQuietly(BufferAllocator allocator) {
      if (allocator != null) {
        try {
          allocator.close();
        } catch (Exception e) {
          LOG.debug("Error closing message allocator", e);
        }
      }
    }

    @Override
    protected void cleanup() {
      super.cleanup();
      backingBuffer.close();
      if (!transferred) {
        closeQuietly(messageAllocator);
      }
    }

    @Override
    protected boolean hasRemaining() throws IOException {
      return !codedInput.isAtEnd();
    }

    @Override
    protected int readTag() throws IOException {
      return codedInput.isAtEnd() ? -1 : codedInput.readTag();
    }

    @Override
    protected int readByte() throws IOException {
      return codedInput.readRawByte() & 0xFF;
    }

    @Override
    protected void skipBytes(int size) throws IOException {
      codedInput.skipRawBytes(size);
    }

    @Override
    protected int readLength() throws IOException {
      int size = codedInput.readRawVarint32();
      int remaining = (int) (backingBuffer.capacity() - codedInput.getTotalBytesRead());
      return validateFieldLength(size, remaining);
    }

    @Override
    protected byte[] readBytes(int size) throws IOException {
      // Reads size bytes and creates a copy
      return codedInput.readRawBytes(size);
    }

    @Override
    protected ArrowBuf readBuffer(int size) throws IOException {
      // CodedInputStream advances the shared ByteBuffer; use its read count for zero-copy slicing.
      int offset = codedInput.getTotalBytesRead();
      codedInput.skipRawBytes(size);
      backingBuffer.getReferenceManager().retain();
      return backingBuffer.slice(offset, size);
    }

    @Override
    protected BufferAllocator getMessageAllocator() {
      transferred = true;
      return messageAllocator;
    }
  }
}
