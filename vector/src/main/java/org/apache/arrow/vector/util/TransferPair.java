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

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.ReferenceManager;
import org.apache.arrow.vector.ValueVector;

/**
 * Transfers buffer ownership, slices ranges, or copies individual values from a source {@link
 * ValueVector} to a target {@link ValueVector} of the same type.
 *
 * <p>Instances are typically obtained from the source vector via {@link
 * ValueVector#getTransferPair(BufferAllocator)} (and its overloads, which create a new target
 * vector) or {@link ValueVector#makeTransferPair(ValueVector)} (which binds to an existing target
 * vector).
 *
 * <p>The operations differ in how they manage memory and affect the source vector:
 *
 * <ul>
 *   <li>{@link #transfer()} moves ownership of the source vector's underlying buffers to the target
 *       vector without copying data, then clears the source vector.
 *   <li>{@link #splitAndTransfer(int, int)} populates the target vector with a slice of the source
 *       vector while leaving the source vector unchanged, sharing sliced buffers without copying
 *       where possible and allocating new buffers when data must be realigned or rewritten.
 *   <li>{@link #copyValueSafe(int, int)} copies a single element into the target vector, expanding
 *       target capacity if needed, while leaving the source vector unchanged.
 * </ul>
 *
 * <p>Because transferred and sliced buffers are reference-counted, callers remain responsible for
 * closing both the source and target vectors when they are no longer needed.
 */
public interface TransferPair {

  /**
   * Transfers the source vector's underlying buffers and data ownership to the target vector
   * without copying buffer contents.
   *
   * <p>Any existing buffers in the target vector are cleared first. Ownership and memory accounting
   * for the underlying buffers are then transferred to the target vector's {@link BufferAllocator}
   * (via {@link ReferenceManager#transferOwnership(org.apache.arrow.memory.ArrowBuf,
   * BufferAllocator) ReferenceManager.transferOwnership}), and the target vector's value count is
   * updated to match the source vector. For buffer-backed vectors, the source vector is cleared
   * afterward, releasing its buffer references and resetting its value count to {@code 0}.
   * Buffer-less vectors (such as {@link org.apache.arrow.vector.NullVector} and {@link
   * org.apache.arrow.vector.ZeroVector}) have no buffers to transfer or release and leave the
   * source vector unmodified.
   */
  void transfer();

  /**
   * Transfers a contiguous range of values from the source vector into the target vector while
   * leaving the source vector unchanged.
   *
   * <p>Any existing buffers in the target vector are cleared first, and the target vector's value
   * count is set to {@code length}. Unlike {@link #transfer()}, the source vector retains its
   * values and value count.
   *
   * <p>Where the buffer layout allows (for example, fixed-width data buffers, variable-width data
   * buffers, and bit-packed validity or boolean buffers when {@code startIndex} is a multiple of
   * 8), buffers are sliced without copying data and share reference-counted memory with the source
   * vector. Where direct slicing is not possible (for example, non-byte-aligned bit-packed buffers,
   * rebased offset or run-end buffers, variable-width view buffers, or non-contiguous child ranges
   * in dense unions), new buffers are allocated for the target vector and the relevant data is
   * copied or rewritten.
   *
   * @param startIndex the zero-based starting index in the source vector (must be non-negative)
   * @param length the number of values to transfer (must be non-negative, with {@code startIndex +
   *     length} not exceeding the source vector's value count)
   * @throws IllegalArgumentException if {@code startIndex < 0}, {@code length < 0}, or {@code
   *     startIndex + length} exceeds the source vector's value count (enforced by most vector
   *     implementations)
   * @throws UnsupportedOperationException if a vector implementation cannot split the requested
   *     range (for example, a {@link org.apache.arrow.vector.complex.DenseUnionVector} with
   *     non-contiguous child values whose child vector does not support copying)
   */
  void splitAndTransfer(int startIndex, int length);

  /**
   * Returns the target vector associated with this transfer pair.
   *
   * <p>This is either the vector created by {@link ValueVector#getTransferPair(BufferAllocator)}
   * (and its overloads) or the target vector supplied to {@link
   * ValueVector#makeTransferPair(ValueVector)}.
   *
   * @return the target {@link ValueVector}
   */
  ValueVector getTo();

  /**
   * Copies a single value (including its nullness) from the source vector to the target vector,
   * expanding the target vector's capacity if necessary.
   *
   * <p>The source vector is not modified, and existing buffers in the target vector are preserved
   * rather than cleared. Most implementations do not update the target vector's value count;
   * callers should call {@link ValueVector#setValueCount(int)} on the target vector after copying
   * values.
   *
   * @param from the zero-based index of the value in the source vector
   * @param to the zero-based index in the target vector where the value will be written
   * @throws UnsupportedOperationException if the vector implementation does not support element
   *     copying
   */
  void copyValueSafe(int from, int to);
}
