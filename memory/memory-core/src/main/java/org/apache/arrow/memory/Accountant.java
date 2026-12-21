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
package org.apache.arrow.memory;

import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import org.apache.arrow.util.Preconditions;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Provides a concurrent way to manage account for memory usage without locking. Used as basis for
 * Allocators. All operations are threadsafe (except for close).
 */
class Accountant implements AutoCloseable {

  /** The parent allocator. */
  protected final @Nullable Accountant parent;

  private final String name;

  /**
   * The amount of memory reserved for this allocator. Releases below this amount of memory will not
   * be returned to the parent Accountant until this Accountant is closed.
   */
  protected final long reservation;

  // AtomicLongFieldUpdaters for memory accounting fields to reduce memory overhead
  private static final AtomicLongFieldUpdater<Accountant> PEAK_ALLOCATION_UPDATER =
      AtomicLongFieldUpdater.newUpdater(Accountant.class, "peakAllocation");
  private static final AtomicLongFieldUpdater<Accountant> ALLOCATION_LIMIT_UPDATER =
      AtomicLongFieldUpdater.newUpdater(Accountant.class, "allocationLimit");
  private static final AtomicLongFieldUpdater<Accountant> LOCALLY_HELD_MEMORY_UPDATER =
      AtomicLongFieldUpdater.newUpdater(Accountant.class, "locallyHeldMemory");

  private volatile long peakAllocation = 0;

  /**
   * Maximum local memory that can be held. This can be externally updated. Changing it won't cause
   * past memory to change but will change responses to future allocation efforts
   */
  private volatile long allocationLimit = 0;

  /** Currently allocated amount of memory. */
  private volatile long locallyHeldMemory = 0;

  public Accountant(
      @Nullable Accountant parent, String name, long reservation, long maxAllocation) {
    Preconditions.checkNotNull(name, "name must not be null");
    Preconditions.checkArgument(
        reservation >= 0, "The initial reservation size must be non-negative.");
    Preconditions.checkArgument(
        maxAllocation >= 0, "The maximum allocation limit must be non-negative.");
    Preconditions.checkArgument(
        reservation <= maxAllocation,
        "The initial reservation size must be <= the maximum allocation.");
    Preconditions.checkArgument(
        reservation == 0 || parent != null, "The root accountant can't reserve memory.");

    this.parent = parent;
    this.name = name;
    this.reservation = reservation;
    ALLOCATION_LIMIT_UPDATER.set(this, maxAllocation);

    if (reservation != 0) {
      Preconditions.checkArgument(parent != null, "parent must not be null");
      // we will allocate a reservation from our parent.
      final AllocationOutcome outcome = parent.allocateBytes(reservation);
      if (!outcome.isOk()) {
        throw new OutOfMemoryException(
            String.format(
                "Failure trying to allocate initial reservation for Allocator. "
                    + "Attempted to allocate %d bytes.",
                reservation),
            outcome.getDetails());
      }
    }
  }

  /**
   * Attempt to allocate the requested amount of memory. Either completely succeeds or completely
   * fails. If it fails, no changes are made to accounting.
   *
   * @param size The amount of memory to reserve in bytes.
   * @return the status and details of allocation at each allocator in the chain.
   */
  AllocationOutcome allocateBytes(long size) {
    AllocationOutcome.Status status = allocate(size, null);
    if (status.isOk()) {
      return AllocationOutcome.SUCCESS_INSTANCE;
    } else {
      // Try again, but with details this time.
      // Populating details only on failures avoids performance overhead in the common case (success
      // case).
      AllocationOutcomeDetails details = new AllocationOutcomeDetails();
      status = allocate(size, details);
      return new AllocationOutcome(status, details);
    }
  }

  private void updatePeak() {
    final long currentMemory = locallyHeldMemory;
    while (true) {

      final long previousPeak = peakAllocation;
      if (currentMemory > previousPeak) {
        if (!PEAK_ALLOCATION_UPDATER.compareAndSet(this, previousPeak, currentMemory)) {
          // peak allocation changed underneath us. try again.
          continue;
        }
      }

      // we either succeeded to set peak allocation or we weren't above the previous peak, exit.
      return;
    }
  }

  /**
   * Increase the accounting. Returns whether the allocation fit within limits.
   *
   * @param size to increase
   * @return Whether the allocation fit within limits.
   */
  public boolean forceAllocate(long size) {
    final long oldLocal = LOCALLY_HELD_MEMORY_UPDATER.getAndAdd(this, size);
    final long newLocal = oldLocal + size;
    // Borrowed from Math.addExact (but avoid exception here)
    // Overflow if result has opposite sign of both arguments
    final boolean overflow = ((oldLocal ^ newLocal) & (size ^ newLocal)) < 0;
    final long beyondReservation = newLocal - reservation;
    final boolean beyondLimit = overflow || newLocal > allocationLimit;

    boolean parentOk = true;
    if (beyondReservation > 0 && parent != null) {
      parentOk = parent.forceAllocate(Math.min(beyondReservation, size));
    }

    updatePeak();
    return !beyondLimit && parentOk;
  }

  /**
   * Internal method for non-forced allocation. Checks local limits and escalates to the parent
   * before committing to local accounting via CAS so refused requests never inflate held memory for
   * concurrent threads.
   *
   * @param size The size of the allocation.
   * @param details Where to record the outcome at each allocator, or null if not needed.
   * @return The outcome of the allocation.
   */
  private AllocationOutcome.Status allocate(
      final long size, @Nullable AllocationOutcomeDetails details) {
    final int detailsSize = details != null ? details.allocEntries.size() : 0;
    // Memory already obtained from the parent for this request. It is kept when the CAS loses a
    // race, so that the next attempt only has to adjust the difference.
    long parentCharge = 0;
    while (true) {
      final long oldLocal = locallyHeldMemory;
      final long newLocal = oldLocal + size;
      final boolean overflow = ((oldLocal ^ newLocal) & (size ^ newLocal)) < 0;
      if (overflow || newLocal > allocationLimit) {
        if (parentCharge > 0 && parent != null) {
          parent.releaseBytes(parentCharge);
        }
        if (details != null) {
          details.pushEntry(this, oldLocal, size, 0, true);
        }
        return AllocationOutcome.Status.FAILED_LOCAL;
      }

      final long beyondReservation = newLocal - reservation;
      if (details != null) {
        details.pushEntry(this, oldLocal, size, size - Math.min(beyondReservation, size), false);
      }

      boolean parentOk = true;
      if (parent != null) {
        final long parentRequest = Math.max(0, Math.min(beyondReservation, size));
        if (parentRequest > parentCharge) {
          parentOk = parent.allocate(parentRequest - parentCharge, details).isOk();
        } else if (parentRequest < parentCharge) {
          parent.releaseBytes(parentCharge - parentRequest);
        }
        if (parentOk) {
          parentCharge = parentRequest;
        } else if (locallyHeldMemory + size - reservation >= parentRequest) {
          if (parentCharge > 0) {
            parent.releaseBytes(parentCharge);
          }
          return AllocationOutcome.Status.FAILED_PARENT;
        }
        // Otherwise local memory was released in the meantime and the request needs less from the
        // parent than what was refused: try again.
      }

      if (parentOk && LOCALLY_HELD_MEMORY_UPDATER.compareAndSet(this, oldLocal, newLocal)) {
        updatePeak();
        return AllocationOutcome.Status.SUCCESS;
      }

      if (details != null) {
        // Start over, so that the details describe a single attempt.
        if (parentCharge > 0 && parent != null) {
          parent.releaseBytes(parentCharge);
          parentCharge = 0;
        }
        while (details.allocEntries.size() > detailsSize) {
          details.allocEntries.removeLast();
        }
      }
    }
  }

  public void releaseBytes(long size) {
    // reduce local memory. all memory released above reservation should be released up the tree.
    final long newSize = LOCALLY_HELD_MEMORY_UPDATER.addAndGet(this, -size);

    Preconditions.checkArgument(newSize >= 0, "Accounted size went negative.");

    final long originalSize = newSize + size;
    if (originalSize > reservation && parent != null) {
      // we deallocated memory that we should release to our parent.
      final long possibleAmountToReleaseToParent = originalSize - reservation;
      final long actualToReleaseToParent = Math.min(size, possibleAmountToReleaseToParent);
      parent.releaseBytes(actualToReleaseToParent);
    }
  }

  public boolean isOverLimit() {
    return getAllocatedMemory() > getLimit() || (parent != null && parent.isOverLimit());
  }

  /** Close this Accountant. This will release any reservation bytes back to a parent Accountant. */
  @Override
  public void close() {
    // return memory reservation to parent allocator.
    if (parent != null) {
      parent.releaseBytes(reservation);
    }
  }

  /**
   * Return the name of the accountant.
   *
   * @return name of accountant
   */
  public String getName() {
    return name;
  }

  /**
   * Return the current limit of this Accountant.
   *
   * @return Limit in bytes.
   */
  public long getLimit() {
    return allocationLimit;
  }

  /**
   * Return the initial reservation.
   *
   * @return reservation in bytes.
   */
  public long getInitReservation() {
    return reservation;
  }

  /**
   * Set the maximum amount of memory that can be allocated in the this Accountant before failing an
   * allocation.
   *
   * @param newLimit The limit in bytes.
   */
  public void setLimit(long newLimit) {
    ALLOCATION_LIMIT_UPDATER.set(this, newLimit);
  }

  /**
   * Return the current amount of allocated memory that this Accountant is managing accounting for.
   * Note this does not include reservation memory that hasn't been allocated.
   *
   * @return Currently allocate memory in bytes.
   */
  public long getAllocatedMemory() {
    return locallyHeldMemory;
  }

  /**
   * The peak memory allocated by this Accountant.
   *
   * @return The peak allocated memory in bytes.
   */
  public long getPeakMemoryAllocation() {
    return peakAllocation;
  }

  public long getHeadroom() {
    long localHeadroom = allocationLimit - locallyHeldMemory;
    if (parent == null) {
      return localHeadroom;
    }

    // Amount of reserved memory left on top of what parent has
    long reservedHeadroom = Math.max(0, reservation - locallyHeldMemory);
    return Math.min(localHeadroom, parent.getHeadroom() + reservedHeadroom);
  }
}
