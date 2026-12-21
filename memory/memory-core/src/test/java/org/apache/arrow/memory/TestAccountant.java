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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntConsumer;
import org.junit.jupiter.api.Test;

public class TestAccountant {

  @Test
  public void basic() {
    ensureAccurateReservations(null);
  }

  @Test
  public void nested() {
    final Accountant parent = new Accountant(null, "test", 0, Long.MAX_VALUE);
    ensureAccurateReservations(parent);
    assertEquals(0, parent.getAllocatedMemory());
    assertEquals(parent.getLimit() - parent.getAllocatedMemory(), parent.getHeadroom());
  }

  @Test
  public void multiThread() throws InterruptedException {
    final Accountant parent = new Accountant(null, "test", 0, Long.MAX_VALUE);

    final int numberOfThreads = 32;
    final int loops = 100;
    Thread[] threads = new Thread[numberOfThreads];

    for (int i = 0; i < numberOfThreads; i++) {
      Thread t =
          new Thread() {

            @Override
            public void run() {
              try {
                for (int i = 0; i < loops; i++) {
                  ensureAccurateReservations(parent);
                }
              } catch (Exception ex) {
                ex.printStackTrace();
                fail(ex.getMessage());
              }
            }
          };
      threads[i] = t;
      t.start();
    }

    for (Thread thread : threads) {
      thread.join();
    }

    assertEquals(0, parent.getAllocatedMemory());
    assertEquals(parent.getLimit() - parent.getAllocatedMemory(), parent.getHeadroom());
  }

  @Test
  public void concurrentRefusedAllocationDoesNotStarveFittingAllocations() throws Exception {
    final Accountant root = new Accountant(null, "root", 0, 1000);
    assertEquals(AllocationOutcome.Status.SUCCESS, root.allocateBytes(100).getStatus());
    final AtomicInteger spuriousFailures = new AtomicInteger();

    runConcurrent(
        4,
        2000,
        t -> {
          for (int i = 0; i < 50; i++) {
            long size = (t == 0) ? 1000 : 64;
            AllocationOutcome outcome = root.allocateBytes(size);
            if (outcome.isOk()) {
              root.releaseBytes(size);
            } else if (t != 0) {
              spuriousFailures.incrementAndGet();
            }
          }
        });

    root.releaseBytes(100);
    root.close();
    assertEquals(0, root.getAllocatedMemory());
    assertEquals(0, spuriousFailures.get());
  }

  @Test
  public void concurrentParentRejectionPreservesChildReservationAndParentLimit() throws Exception {
    final Accountant parent = new Accountant(null, "parent", 0, 500);
    final Accountant child = new Accountant(parent, "child", 400, 1000);
    final Accountant sibling = new Accountant(parent, "sibling", 0, 1000);
    final AtomicInteger spuriousFailures = new AtomicInteger();

    runConcurrent(
        4,
        2000,
        t -> {
          for (int i = 0; i < 20; i++) {
            if (t == 0) {
              AllocationOutcome outcome = child.allocateBytes(600);
              if (outcome.isOk()) {
                child.releaseBytes(600);
              }
            } else if (t == 1) {
              AllocationOutcome outcome = sibling.allocateBytes(100);
              if (outcome.isOk()) {
                sibling.releaseBytes(100);
              }
            } else {
              AllocationOutcome outcome = child.allocateBytes(64);
              if (outcome.isOk()) {
                child.releaseBytes(64);
              } else {
                spuriousFailures.incrementAndGet();
              }
            }
          }
        });

    assertEquals(0, spuriousFailures.get());
    assertFalse(parent.isOverLimit());
    assertTrue(parent.getPeakMemoryAllocation() <= parent.getLimit());
    assertEquals(0, child.getAllocatedMemory());
    assertEquals(0, sibling.getAllocatedMemory());
    assertEquals(400, parent.getAllocatedMemory());
    child.close();
    sibling.close();
    parent.close();
    assertEquals(0, parent.getAllocatedMemory());
  }

  @Test
  public void concurrentLostCasReleasesParentChargeAndTrimsDetails() throws Exception {
    // Reservation 0 and a contended child: every request escalates to the parent and many lose
    // the child CAS, exercising the parent release and details trimming on retry. The small parent
    // limit forces failures so the details pass also runs under contention.
    final Accountant parent = new Accountant(null, "parent", 0, 64 * 4);
    final Accountant child = new Accountant(parent, "child", 0, Long.MAX_VALUE);
    final AtomicInteger staleDetails = new AtomicInteger();

    runConcurrent(
        8,
        2000,
        t -> {
          for (int i = 0; i < 100; i++) {
            AllocationOutcome outcome = child.allocateBytes(64);
            if (outcome.isOk()) {
              child.releaseBytes(64);
            }
            // At most one entry per level (child, parent) may survive a retry.
            if (outcome.getDetails().isPresent()
                && outcome.getDetails().get().allocEntries.size() > 2) {
              staleDetails.incrementAndGet();
            }
          }
        });

    assertEquals(0, staleDetails.get());
    assertEquals(0, child.getAllocatedMemory());
    assertEquals(0, parent.getAllocatedMemory());
    child.close();
    parent.close();
  }

  @Test
  public void parentRefusalIsRetriedWhenLocalMemoryWasReleased() {
    final Accountant parent = new Accountant(null, "parent", 0, 100);
    final AtomicBoolean release = new AtomicBoolean();
    final Accountant child =
        new Accountant(parent, "child", 100, 1000) {
          @Override
          public long getLimit() {
            // Called while recording the details, between reading the held memory and asking the
            // parent: stands in for another thread releasing memory at that point.
            if (release.compareAndSet(true, false)) {
              releaseBytes(50);
            }
            return super.getLimit();
          }
        };
    assertTrue(child.allocateBytes(100).isOk());

    // The reservation is used up and the parent has nothing left.
    assertEquals(AllocationOutcome.Status.FAILED_PARENT, child.allocateBytes(50).getStatus());

    // Same request, but it fits in the reservation by the time the parent refuses it.
    release.set(true);
    assertEquals(AllocationOutcome.Status.SUCCESS, child.allocateBytes(50).getStatus());
    assertFalse(release.get());
    assertEquals(100, child.getAllocatedMemory());
    assertEquals(100, parent.getAllocatedMemory());

    child.releaseBytes(100);
    child.close();
    parent.close();
    assertEquals(0, parent.getAllocatedMemory());
  }

  @Test
  public void concurrentAllocationsAcrossReservationKeepParentAccurate() throws Exception {
    // The reservation is not a multiple of the request size, so what a request needs from the
    // parent changes between attempts. First the child limit refuses requests, then the parent's.
    checkAllocationsAcrossReservation(Long.MAX_VALUE, 64 * 4);
    checkAllocationsAcrossReservation(96 + 64 * 2, Long.MAX_VALUE);
  }

  private void checkAllocationsAcrossReservation(long parentLimit, long childLimit)
      throws Exception {
    final Accountant parent = new Accountant(null, "parent", 0, parentLimit);
    final Accountant child = new Accountant(parent, "child", 96, childLimit);

    runConcurrent(
        8,
        1000,
        t -> {
          for (int i = 0; i < 100; i++) {
            if (child.allocateBytes(64).isOk()) {
              child.releaseBytes(64);
            }
          }
        });

    assertEquals(0, child.getAllocatedMemory());
    assertEquals(96, parent.getAllocatedMemory());
    child.close();
    parent.close();
    assertEquals(0, parent.getAllocatedMemory());
  }

  private void runConcurrent(int threads, int rounds, IntConsumer task) throws Exception {
    final CyclicBarrier barrier = new CyclicBarrier(threads);
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread[] workers = new Thread[threads];
    for (int t = 0; t < threads; t++) {
      final int threadId = t;
      workers[t] =
          new Thread(
              () -> {
                try {
                  for (int r = 0; r < rounds && failure.get() == null; r++) {
                    barrier.await(5, TimeUnit.SECONDS);
                    task.accept(threadId);
                  }
                } catch (Throwable e) {
                  failure.compareAndSet(null, e);
                  barrier.reset();
                }
              });
      workers[t].start();
    }
    for (Thread worker : workers) {
      worker.join();
    }
    assertNull(failure.get());
  }

  private void ensureAccurateReservations(Accountant outsideParent) {
    final Accountant parent = new Accountant(outsideParent, "test", 0, 10);
    assertEquals(0, parent.getAllocatedMemory());

    final Accountant child = new Accountant(parent, "test", 2, Long.MAX_VALUE);
    assertEquals(2, parent.getAllocatedMemory());
    assertEquals(10, child.getHeadroom());
    {
      AllocationOutcome first = child.allocateBytes(1);
      assertEquals(AllocationOutcome.Status.SUCCESS, first.getStatus());
    }

    // child will have new allocation
    assertEquals(1, child.getAllocatedMemory());

    // root has no change since within reservation
    assertEquals(2, parent.getAllocatedMemory());

    {
      AllocationOutcome first = child.allocateBytes(1);
      assertEquals(AllocationOutcome.Status.SUCCESS, first.getStatus());
    }

    // child will have new allocation
    assertEquals(2, child.getAllocatedMemory());

    // root has no change since within reservation
    assertEquals(2, parent.getAllocatedMemory());

    child.releaseBytes(1);

    // child will have new allocation
    assertEquals(1, child.getAllocatedMemory());

    // root has no change since within reservation
    assertEquals(2, parent.getAllocatedMemory());

    {
      AllocationOutcome first = child.allocateBytes(2);
      assertEquals(AllocationOutcome.Status.SUCCESS, first.getStatus());
    }

    // child will have new allocation
    assertEquals(3, child.getAllocatedMemory());

    // went beyond reservation, now in parent accountant
    assertEquals(3, parent.getAllocatedMemory());

    assertEquals(7, child.getHeadroom());
    assertEquals(7, parent.getHeadroom());

    {
      AllocationOutcome first = child.allocateBytes(7);
      assertEquals(AllocationOutcome.Status.SUCCESS, first.getStatus());
    }

    // child will have new allocation
    assertEquals(10, child.getAllocatedMemory());

    // went beyond reservation, now in parent accountant
    assertEquals(10, parent.getAllocatedMemory());

    child.releaseBytes(9);

    assertEquals(1, child.getAllocatedMemory());
    assertEquals(9, child.getHeadroom());

    // back to reservation size
    assertEquals(2, parent.getAllocatedMemory());
    assertEquals(8, parent.getHeadroom());

    AllocationOutcome first = child.allocateBytes(10);
    assertEquals(AllocationOutcome.Status.FAILED_PARENT, first.getStatus());

    // unchanged
    assertEquals(1, child.getAllocatedMemory());
    assertEquals(2, parent.getAllocatedMemory());

    boolean withinLimit = child.forceAllocate(10);
    assertFalse(withinLimit);

    // at new limit
    assertEquals(child.getAllocatedMemory(), 11);
    assertEquals(parent.getAllocatedMemory(), 11);
    assertEquals(-1, child.getHeadroom());
    assertEquals(-1, parent.getHeadroom());

    child.releaseBytes(11);
    assertEquals(child.getAllocatedMemory(), 0);
    assertEquals(parent.getAllocatedMemory(), 2);
    assertEquals(10, child.getHeadroom());
    assertEquals(8, parent.getHeadroom());

    child.close();
    parent.close();
  }
}
