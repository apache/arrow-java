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

import static org.apache.arrow.util.Preconditions.checkArgument;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.util.AutoCloseables;
import org.apache.arrow.util.Collections2;
import org.apache.arrow.vector.complex.DenseUnionVector;
import org.apache.arrow.vector.complex.FixedSizeListVector;
import org.apache.arrow.vector.complex.LargeListVector;
import org.apache.arrow.vector.complex.LargeListViewVector;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.ListViewVector;
import org.apache.arrow.vector.complex.NonNullableStructVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.complex.UnionVector;
import org.apache.arrow.vector.compression.CompressionCodec;
import org.apache.arrow.vector.compression.CompressionUtil;
import org.apache.arrow.vector.compression.NoCompressionCodec;
import org.apache.arrow.vector.ipc.message.ArrowFieldNode;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.types.pojo.Field;

/** Loads buffers into vectors. */
public class VectorLoader {

  private final VectorSchemaRoot root;

  private final CompressionCodec.Factory factory;

  /**
   * A flag indicating if decompression is needed. This will affect the behavior of releasing
   * buffers.
   */
  private boolean decompressionNeeded;

  /**
   * Construct with a root to load and will create children in root based on schema.
   *
   * @param root the root to add vectors to based on schema
   */
  public VectorLoader(VectorSchemaRoot root) {
    this(root, CompressionCodec.Factory.INSTANCE);
  }

  /**
   * Construct with a root to load and will create children in root based on schema.
   *
   * @param root the root to add vectors to based on schema.
   * @param factory the factory to create codec.
   */
  public VectorLoader(VectorSchemaRoot root, CompressionCodec.Factory factory) {
    this.root = root;
    this.factory = factory;
  }

  /**
   * Loads the record batch in the vectors. will not close the record batch
   *
   * @param recordBatch the batch to load
   */
  public void load(ArrowRecordBatch recordBatch) {
    Iterator<ArrowBuf> buffers = recordBatch.getBuffers().iterator();
    Iterator<ArrowFieldNode> nodes = recordBatch.getNodes().iterator();
    CompressionUtil.CodecType codecType =
        CompressionUtil.CodecType.fromCompressionType(recordBatch.getBodyCompression().getCodec());
    decompressionNeeded = codecType != CompressionUtil.CodecType.NO_COMPRESSION;
    CompressionCodec codec =
        decompressionNeeded ? factory.createCodec(codecType) : NoCompressionCodec.INSTANCE;
    Iterator<Long> variadicBufferCounts = Collections.emptyIterator();
    ;
    if (recordBatch.getVariadicBufferCounts() != null
        && !recordBatch.getVariadicBufferCounts().isEmpty()) {
      variadicBufferCounts = recordBatch.getVariadicBufferCounts().iterator();
    }

    for (FieldVector fieldVector : root.getFieldVectors()) {
      loadBuffers(fieldVector, fieldVector.getField(), buffers, nodes, codec, variadicBufferCounts);
    }
    root.setRowCount(recordBatch.getLength());
    if (nodes.hasNext() || buffers.hasNext() || variadicBufferCounts.hasNext()) {
      throw new IllegalArgumentException(
          "not all nodes, buffers and variadicBufferCounts were consumed. nodes: "
              + Collections2.toString(nodes)
              + " buffers: "
              + Collections2.toString(buffers)
              + " variadicBufferCounts: "
              + Collections2.toString(variadicBufferCounts));
    }
  }

  /**
   * Loads the vector and its children, and returns how many values their buffers can hold, up to
   * the length of the field node.
   */
  private int loadBuffers(
      FieldVector vector,
      Field field,
      Iterator<ArrowBuf> buffers,
      Iterator<ArrowFieldNode> nodes,
      CompressionCodec codec,
      Iterator<Long> variadicBufferCounts) {
    FieldVector storageVector = ExtensionTypeVector.getStorageVector(vector);
    checkArgument(nodes.hasNext(), "no more field nodes for field %s and vector %s", field, vector);
    ArrowFieldNode fieldNode = nodes.next();
    // Only view storage has variadic buffers.
    long variadicBufferLayoutCount = 0;
    if (storageVector instanceof BaseVariableWidthViewVector) {
      if (variadicBufferCounts.hasNext()) {
        variadicBufferLayoutCount = variadicBufferCounts.next();
      } else {
        throw new IllegalStateException(
            "No variadicBufferCounts available for BaseVariableWidthViewVector");
      }
    }
    int bufferLayoutCount =
        (int) (variadicBufferLayoutCount + TypeLayout.getTypeBufferCount(field.getType()));
    // when decompressing, each entry carries a reference of this method's own, given back below
    List<ArrowBuf> ownBuffers = new ArrayList<>(bufferLayoutCount);
    try {
      for (int j = 0; j < bufferLayoutCount; j++) {
        if (!buffers.hasNext()) {
          throw new IllegalArgumentException(
              "no more buffers for field " + field + ". Expected " + bufferLayoutCount);
        }
        ArrowBuf nextBuf = buffers.next();
        ownBuffers.add(
            decompressionNeeded ? decompress(nextBuf, codec, vector.getAllocator()) : nextBuf);
      }
      try {
        vector.loadFieldBuffers(fieldNode, ownBuffers);
      } catch (RuntimeException e) {
        throw new IllegalArgumentException(
            "Could not load buffers for field " + field + ". error message: " + e.getMessage(), e);
      }
    } catch (RuntimeException | Error e) {
      if (decompressionNeeded) {
        AutoCloseables.close(e, ownBuffers);
      }
      throw e;
    }
    if (decompressionNeeded) {
      // the vector took its own references on the buffers it loaded
      try {
        AutoCloseables.close(ownBuffers);
      } catch (Exception e) {
        throw new IllegalArgumentException(
            "Could not load buffers for field " + field + ". error message: " + e.getMessage(), e);
      }
    }
    int loadedValueCount = Math.min(fieldNode.getLength(), getBufferValueCapacity(storageVector));
    List<Field> children = field.getChildren();
    if (children.size() > 0) {
      List<FieldVector> childrenFromFields = vector.getChildrenFromFields();
      checkArgument(
          children.size() == childrenFromFields.size(),
          "should have as many children as in the schema: found %s expected %s",
          childrenFromFields.size(),
          children.size());
      for (int i = 0; i < childrenFromFields.size(); i++) {
        Field child = children.get(i);
        FieldVector fieldVector = childrenFromFields.get(i);
        int childValueCount =
            loadBuffers(fieldVector, child, buffers, nodes, codec, variadicBufferCounts);
        checkLastOffset(storageVector, field, fieldNode.getLength(), childValueCount);
        if (storageVector instanceof NonNullableStructVector
            || storageVector instanceof UnionVector) {
          loadedValueCount = Math.min(loadedValueCount, childValueCount);
        } else if (storageVector instanceof FixedSizeListVector) {
          int listSize = ((FixedSizeListVector) storageVector).getListSize();
          if (listSize > 0) {
            loadedValueCount = Math.min(loadedValueCount, childValueCount / listSize);
          }
        }
      }
    }
    return loadedValueCount;
  }

  /**
   * Returns how many values the vector's own buffers can hold, without its children. {@link
   * FieldVector#getValueCapacity()} can't be used for nested vectors, because it also counts the
   * children, and a list may have fewer child values than lists.
   */
  private static int getBufferValueCapacity(FieldVector vector) {
    long capacity;
    if (vector instanceof BaseFixedWidthVector
        || vector instanceof BaseVariableWidthVector
        || vector instanceof BaseLargeVariableWidthVector
        || vector instanceof BaseVariableWidthViewVector) {
      capacity = vector.getValueCapacity();
    } else if (vector instanceof ListVector) {
      capacity =
          Math.min(
              getValidityValueCapacity(vector),
              Math.max(vector.getOffsetBuffer().capacity() / ListVector.OFFSET_WIDTH - 1, 0));
    } else if (vector instanceof LargeListVector) {
      capacity =
          Math.min(
              getValidityValueCapacity(vector),
              Math.max(vector.getOffsetBuffer().capacity() / LargeListVector.OFFSET_WIDTH - 1, 0));
    } else if (vector instanceof ListViewVector) {
      capacity =
          Math.min(
              getValidityValueCapacity(vector),
              Math.min(
                  vector.getOffsetBuffer().capacity() / ListViewVector.OFFSET_WIDTH,
                  ((ListViewVector) vector).getSizeBuffer().capacity()
                      / ListViewVector.SIZE_WIDTH));
    } else if (vector instanceof LargeListViewVector) {
      capacity =
          Math.min(
              getValidityValueCapacity(vector),
              Math.min(
                  vector.getOffsetBuffer().capacity() / LargeListViewVector.OFFSET_WIDTH,
                  ((LargeListViewVector) vector).getSizeBuffer().capacity()
                      / LargeListViewVector.SIZE_WIDTH));
    } else if (vector instanceof FixedSizeListVector || vector instanceof StructVector) {
      capacity = getValidityValueCapacity(vector);
    } else if (vector instanceof UnionVector) {
      capacity = ((UnionVector) vector).getTypeBuffer().capacity();
    } else if (vector instanceof DenseUnionVector) {
      capacity =
          Math.min(
              ((DenseUnionVector) vector).getTypeBuffer().capacity(),
              vector.getOffsetBuffer().capacity() / DenseUnionVector.OFFSET_WIDTH);
    } else {
      // The others, such as NonNullableStructVector, have no buffers of their own.
      return Integer.MAX_VALUE;
    }
    return (int) Math.min(capacity, Integer.MAX_VALUE);
  }

  /** Setting the value count of a vector also grows its validity buffer. */
  private static long getValidityValueCapacity(FieldVector vector) {
    return vector.getValidityBuffer().capacity() * 8;
  }

  /**
   * Checks the last offset of a list against the number of values its child holds. Setting the row
   * count sizes the child vector from that offset, so a wrong one would allocate memory the batch
   * has no data for. This includes an empty list, whose first offset is used if its parent has more
   * values.
   */
  private static void checkLastOffset(
      FieldVector vector, Field field, int length, int childValueCount) {
    int offsetWidth;
    if (vector instanceof ListVector) {
      offsetWidth = ListVector.OFFSET_WIDTH;
    } else if (vector instanceof LargeListVector) {
      offsetWidth = LargeListVector.OFFSET_WIDTH;
    } else {
      return;
    }
    ArrowBuf offsets = vector.getOffsetBuffer();
    if (length == 0 && offsets.capacity() == 0) {
      // An empty list may have no offsets.
      return;
    }
    long lastOffsetIndex = (long) length * offsetWidth;
    checkArgument(
        offsets.capacity() >= lastOffsetIndex + offsetWidth,
        "offset buffer of field %s must hold %s offsets, but has only %s bytes",
        field,
        length + 1L,
        offsets.capacity());
    long lastOffset =
        vector instanceof ListVector
            ? offsets.getInt(lastOffsetIndex)
            : offsets.getLong(lastOffsetIndex);
    checkArgument(
        lastOffset >= 0 && lastOffset <= childValueCount,
        "last offset of field %s must be between 0 and the number of values of its child, %s, but"
            + " was %s",
        field,
        childValueCount,
        lastOffset);
  }

  /**
   * Decompresses a buffer of the batch. The returned buffer carries a reference the caller must
   * release, and the batch keeps its own reference on {@code compressed}.
   */
  private static ArrowBuf decompress(
      ArrowBuf compressed, CompressionCodec codec, BufferAllocator allocator) {
    // decompress() consumes a reference on the buffer it is given, releasing it or handing it to
    // the slice it returns, and the batch may hold the only one (a batch built by VectorUnloader
    // does), so take one for it first.
    compressed.getReferenceManager().retain();
    // for vectors without nulls, the buffer is empty, so there is no need to decompress it.
    if (compressed.writerIndex() == 0) {
      return compressed;
    }
    try {
      return codec.decompress(allocator, compressed);
    } catch (RuntimeException | Error e) {
      // AbstractCompressionCodec does not release its input when it throws
      AutoCloseables.close(e, compressed);
      throw e;
    }
  }
}
