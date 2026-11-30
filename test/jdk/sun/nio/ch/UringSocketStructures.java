/*
 * Copyright (c) 2026, Oracle and/or its affiliates. All rights reserved.
 * DO NOT ALTER OR REMOVE COPYRIGHT NOTICES OR THIS FILE HEADER.
 *
 * This code is free software; you can redistribute it and/or modify it
 * under the terms of the GNU General Public License version 2 only, as
 * published by the Free Software Foundation.
 *
 * This code is distributed in the hope that it will be useful, but WITHOUT
 * ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
 * FITNESS FOR A PARTICULAR PURPOSE.  See the GNU General Public License
 * version 2 for more details (a copy is included in the LICENSE file that
 * accompanied this code).
 *
 * You should have received a copy of the GNU General Public License version
 * 2 along with this work; if not, write to the Free Software Foundation,
 * Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301 USA.
 *
 * Please contact Oracle, 500 Oracle Parkway, Redwood Shores, CA 94065 USA
 * or visit www.oracle.com if you need additional information or have any
 * questions.
 */

/*
 * @test
 * @summary Test the io_uring socket queue, in-flight slots and completion mailbox
 * @modules java.base/sun.nio.ch
 * @compile --patch-module java.base=${test.src} UringSocketStructures.java
 * @run main/othervm -esa --patch-module java.base=${test.class.path} sun.nio.ch.UringSocketStructures
 */

package sun.nio.ch;

import java.lang.invoke.VarHandle;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

public class UringSocketStructures {
    public static void main(String[] args) throws Exception {
        testQueueCapacity();
        testGrowthWithOldClaims();
        testCancelOvertakesSubmit();
        testCancelInboxABA();
        testHelpGrowth();
        testAbortAndReuse();
        testTicketExhaustion();
        testPagedSlots();
        testGenerationExhaustion();
        testMailbox();
        testWaiterHandoff();
        testConcurrentHandoffs();
    }

    private static void testQueueCapacity() {
        int submits = 4097;
        var queue = new ChunkedMpscRequests();
        var mailbox = new UringSocketLock();
        var buffer = ByteBuffer.allocate(1);

        for (int i = 0, capacity = 1024; i < submits; i++) {
            if (i == capacity) {
                capacity *= 2;
            }
            long ticket = queue.tryClaimSubmit();
            check(ticket == i, "submit ticket order");
            check(queue.capacity() == capacity, "capacity doubles when every slot is claimed");
            queue.commitSubmit(ticket, mailbox, buffer, i, 1, -1L - i, i + 1);
        }
        for (int i = 0; i < submits; i++) {
            long ticket = queue.peek();
            check(ticket == i && queue.kind(ticket) == ChunkedMpscRequests.SUBMIT,
                  "consumer ticket order");
            check(queue.completion(ticket) == mailbox && queue.buffer(ticket) == buffer,
                  "published references");
            check(queue.fd(ticket) == i && queue.opcode(ticket) == 1, "submit parameters");
            check(queue.address(ticket) == -1L - i && queue.length(ticket) == i + 1,
                  "submit buffer parameters");
            queue.remove(ticket);
            check(queue.completion(ticket) == null && queue.buffer(ticket) == null,
                  "consumed slot clears references");
        }
        check(queue.isEmpty(), "queue empty after draining every page");
    }

    private static void testGrowthWithOldClaims() throws InterruptedException {
        int producers = 4;
        int submits = 5000;
        var queue = new ChunkedMpscRequests();
        var mailbox = new UringSocketLock();
        var buffer = ByteBuffer.allocate(1);
        long first = queue.tryClaimSubmit();
        var failure = new AtomicReference<Throwable>();
        Thread[] workers = new Thread[producers];
        for (int i = 0; i < producers; i++) {
            int id = i;
            workers[i] = Thread.ofPlatform().daemon().start(() -> {
                try {
                    for (int j = 0; j < submits; j++) {
                        long ticket = queue.tryClaimSubmit();
                        queue.commitSubmit(ticket, mailbox, buffer, id, 0, 0, j);
                    }
                } catch (Throwable e) {
                    failure.compareAndSet(null, e);
                }
            });
        }
        for (Thread worker : workers) {
            worker.join();
        }
        if (failure.get() != null) {
            throw new AssertionError("producer failed", failure.get());
        }
        check(queue.capacity() == 32768, "concurrent claims fill and grow the same queue");
        check(!queue.isEmpty() && queue.peek() == ChunkedMpscRequests.NONE,
              "new producers progress while the consumer sees the original hole");

        queue.commitSubmit(first, mailbox, buffer, -1, 0, 0, 0);
        check(queue.peek() == first && queue.fd(first) == -1,
              "delayed producer can still publish into its original segment");
        queue.remove(first);
        int[] expected = new int[producers];
        for (int i = 1; i <= producers * submits; i++) {
            long ticket = queue.peek();
            check(ticket == i, "tickets survive concurrent growth");
            check(queue.length(ticket) == expected[queue.fd(ticket)]++,
                  "submissions from each producer remain in order");
            queue.remove(ticket);
        }
        check(queue.isEmpty(), "grown queue drains cleanly");
    }

    private static void testCancelOvertakesSubmit() {
        var queue = new ChunkedMpscRequests();
        var first = new UringSocketLock();
        var second = new UringSocketLock();
        var third = new UringSocketLock();
        long hole = queue.tryClaimSubmit();
        queue.publishCancel(first);
        queue.publishCancel(second);
        check(queue.peek() == ChunkedMpscRequests.NONE, "submit ticket is still unpublished");
        check(queue.peekCancel() == first, "cancellations overtake the submit hole in FIFO order");
        queue.publishCancel(third);
        queue.removeCancel();
        check(first.cancelNext == null, "removal detaches the mailbox before acknowledgement");
        check(queue.peekCancel() == second, "detached batch keeps its place ahead of newer cancels");
        queue.removeCancel();
        check(second.cancelNext == null && queue.peekCancel() == third, "next batch remains visible");
        queue.removeCancel();
        check(third.cancelNext == null && queue.peekCancel() == null, "cancel queue drains cleanly");
        queue.abortSubmit(hole);
        check(queue.peek() == hole, "cancels do not advance the submit ticket sequence");
        queue.remove(hole);
        check(queue.isEmpty(), "both queues are empty");
    }

    private static void testCancelInboxABA() throws Exception {
        var queue = new ChunkedMpscRequests();
        var reused = new UringSocketLock();
        var delayed = new UringSocketLock();
        var inbox = (VarHandle) field(ChunkedMpscRequests.class, "CANCEL_INBOX").get(null);
        reused.lock();
        try {
            reused.prepare(null, true, 0);
            queue.publishCancel(reused);
            // Pause a producer between reading the old inbox head and its CAS.
            UringSocketLock observed = (UringSocketLock) inbox.getVolatile(queue);
            delayed.cancelNext = observed;
            check(queue.peekCancel() == reused, "original cancellation is visible");
            queue.removeCancel();
            check(reused.cancelNext == null, "removed cancellation does not retain its successor");
            reused.finish(1);
            reused.acknowledgeCancel();
            reused.clear();
            reused.prepare(null, false, 0);
            queue.publishCancel(reused);
            check(inbox.compareAndSet(queue, observed, delayed), "publish across a reused inbox head");
            check(queue.peekCancel() == reused, "reused mailbox is still the first pending cancellation");
            queue.removeCancel();
            check(queue.peekCancel() == delayed, "delayed publication keeps both cancellations");
            queue.removeCancel();
            check(delayed.cancelNext == null && queue.isEmpty(), "reused inbox drains without stale links");
        } finally {
            reused.unlock();
        }
    }

    private static void testHelpGrowth() throws Exception {
        var queue = new ChunkedMpscRequests();
        var mailbox = new UringSocketLock();
        long first = queue.tryClaimSubmit();
        queue.abortSubmit(first);

        // Pause a grower after publishing a successor and freezing the old segment.
        Object previous = field(ChunkedMpscRequests.class, "active").get(queue);
        Class<?> segment = previous.getClass();
        var constructor = segment.getDeclaredConstructor(int.class, segment);
        constructor.setAccessible(true);
        Object successor = constructor.newInstance(2048, previous);
        Field tailState = field(segment, "tailState");
        long frozenState = tailState.getLong(previous) | Long.MIN_VALUE;
        field(segment, "next").set(previous, successor);
        tailState.setLong(previous, frozenState);

        check(queue.peek() == first, "consumer can drain an old slot during growth");
        queue.remove(first);
        check(queue.peek() == ChunkedMpscRequests.NONE, "consumer does not wait for growth");
        queue.publishCancel(mailbox);
        check(queue.peekCancel() == mailbox, "cancel remains visible during growth");
        queue.removeCancel();
        check(queue.capacity() == 1024, "cancellation does not depend on submit growth");

        for (int i = 1; i <= 2049; i++) {
            long ticket = queue.tryClaimSubmit();
            check(ticket == i, "a producer helps install the successor and can grow it again");
            queue.abortSubmit(ticket);
        }
        var finishGrowth = ChunkedMpscRequests.class.getDeclaredMethod("finishGrowth", segment, long.class);
        finishGrowth.setAccessible(true);
        finishGrowth.invoke(queue, previous, frozenState);
        check(queue.capacity() == 4096, "a delayed grower cannot reinstall an earlier segment");
        for (int i = 1; i <= 2049; i++) {
            long ticket = queue.peek();
            check(ticket == i && queue.kind(ticket) == ChunkedMpscRequests.ABORT,
                  "a delayed grower cannot change successor tickets");
            queue.remove(ticket);
        }
        check(queue.isEmpty(), "helped growth drains cleanly");
    }

    private static void testAbortAndReuse() {
        var queue = new ChunkedMpscRequests();
        var mailbox = new UringSocketLock();
        var buffer = ByteBuffer.allocate(1);
        for (int i = 0; i < 3000; i += 2) {
            long ticket = queue.tryClaimSubmit();
            check(ticket == i, "reuse after drain");
            queue.abortSubmit(ticket);
            check(queue.peek() == ticket && queue.kind(ticket) == ChunkedMpscRequests.ABORT,
                  "aborted claim publishes a tombstone");
            queue.remove(ticket);

            ticket = queue.tryClaimSubmit();
            check(ticket == i + 1, "submit follows the tombstone");
            queue.commitSubmit(ticket, mailbox, buffer, 0, 0, 0, 1);
            check(queue.peek() == ticket && queue.kind(ticket) == ChunkedMpscRequests.SUBMIT,
                  "submit following tombstone");
            queue.remove(ticket);
            check(queue.peek() == ChunkedMpscRequests.NONE && queue.isEmpty(), "empty after reuse");
            check(queue.capacity() == 1024, "low traffic reuses the initial queue indefinitely");
        }
    }

    private static void testTicketExhaustion() throws Exception {
        var queue = new ChunkedMpscRequests();
        var mailbox = new UringSocketLock();
        Object active = field(ChunkedMpscRequests.class, "active").get(queue);
        field(active.getClass(), "tailState").setLong(active, Long.MAX_VALUE - 1);
        field(ChunkedMpscRequests.class, "head").setLong(queue, Long.MAX_VALUE - 1);

        long ticket = queue.tryClaimSubmit();
        check(ticket == Long.MAX_VALUE - 1, "last usable submit ticket");
        queue.abortSubmit(ticket);
        check(queue.peek() == ticket, "consume last submit");
        queue.remove(ticket);
        try {
            queue.tryClaimSubmit();
            throw new AssertionError("submit tickets must not wrap");
        } catch (OutOfMemoryError expected) {
        }
        queue.publishCancel(mailbox);
        check(queue.peekCancel() == mailbox, "cancellation survives exhausted submit tickets");
        queue.removeCancel();
        check(queue.isEmpty(), "both queues drain at ticket exhaustion");
    }

    private static void testPagedSlots() throws Exception {
        // Exceed both the former owner slot limit and the CQ capacity.
        int size = 8193;
        var slots = new ReusableSlots();
        var mailbox = new UringSocketLock();
        var buffer = ByteBuffer.allocate(1);
        Object[] initialPages = (Object[]) field(ReusableSlots.class, "pages").get(slots);
        check(initialPages.length == 1 && initialPages[0] == null, "slot pages allocate on demand");
        int indexMask = field(ReusableSlots.class, "indexMask").getInt(slots);
        long[] tokens = new long[size];
        for (int i = 0; i < size; i++) {
            long token = slots.acquire(mailbox, buffer);
            check(token > 0 && (token & indexMask) == i, "positive original token with its index");
            check(slots.lookup(token) == mailbox && slots.buffer(token) == buffer, "live references");
            tokens[i] = token;
        }
        check(slots.lookup(0) == null && slots.lookup(-1) == null, "reserved token categories");
        for (int i = 0; i < size; i++) {
            long token = tokens[i];
            slots.release(token);
            check(slots.lookup(token) == null && slots.buffer(token) == null, "released token is stale");
        }
        for (int i = size - 1; i >= 0; i--) {
            long token = slots.acquire(mailbox, buffer);
            check(token > 0 && (token & indexMask) == i, "stack reuses the most recently freed index");
            check(slots.lookup(tokens[i]) == null, "stale token does not resolve to a reused index");
        }
        long next = slots.acquire(mailbox, buffer);
        check(next > 0 && (next & indexMask) == size, "table can grow after reusing free slots");
    }

    private static void testGenerationExhaustion() throws Exception {
        var slots = new ReusableSlots(2);
        var mailbox = new UringSocketLock();
        var buffer = ByteBuffer.allocate(1);
        long first = slots.acquire(mailbox, buffer);
        slots.release(first);
        Object[] pages = (Object[]) field(ReusableSlots.class, "pages").get(slots);
        long[] generation = (long[]) field(pages[0].getClass(), "generation").get(pages[0]);
        long maxGeneration = field(ReusableSlots.class, "maxGeneration").getLong(slots);
        generation[0] = maxGeneration - 1;

        long last = slots.acquire(mailbox, buffer);
        check(last == Long.MAX_VALUE - 1, "last generation uses the positive token range");
        slots.release(last);
        long other = slots.acquire(mailbox, buffer);
        check(other > 0 && (other & 1) == 1, "exhausted index is retired");
        check(slots.lookup(first) == null && slots.lookup(last) == null, "retired tokens stay stale");
        check(slots.acquire(mailbox, buffer) == 0, "retired index does not return to free stack");
    }

    private static void testMailbox() throws ReflectiveOperationException {
        var mailbox = new UringSocketLock();
        mailbox.lock();
        try {
            mailbox.prepare(read -> false, true, 0);
            LockSupport.unpark(Thread.currentThread());
            LockSupport.park();
            check(mailbox.result() == UringSocketLock.PENDING, "early unpark leaves mailbox pending");

            mailbox.acknowledgeCancel();
            check(mailbox.cancelAcknowledged() && mailbox.result() == UringSocketLock.PENDING,
                  "cancel acknowledgement alone cannot retire the operation");
            mailbox.finish(Integer.MIN_VALUE);
            check(mailbox.result() == Integer.MIN_VALUE, "full signed CQE range is usable");
            mailbox.clear();
            check(field(UringSocketLock.class, "socket").get(mailbox) == null, "release endpoint before reuse");

            mailbox.prepare(null, false, 0);
            check(!mailbox.cancelAcknowledged() && mailbox.result() == UringSocketLock.PENDING,
                  "reuse clears both predicates");
            mailbox.finish(Integer.MAX_VALUE);
            LockSupport.unpark(Thread.currentThread());
            LockSupport.park();
            check(mailbox.result() == Integer.MAX_VALUE && !mailbox.cancelAcknowledged(),
                  "terminal result and another unpark cannot acknowledge a queued cancel");
            mailbox.acknowledgeCancel();
            check(mailbox.cancelAcknowledged(), "cancel can acknowledge after completion");
            mailbox.clear();
        } finally {
            mailbox.unlock();
        }
    }

    private static void testWaiterHandoff() throws Exception {
        var lock = new UringSocketLock();
        for (int i = 0; i < 2; i++) {
            var task = new FutureTask<Long>(() -> {
                lock.lock();
                try {
                    lock.prepare(null, true, 0);
                    long result;
                    while ((result = lock.result()) == UringSocketLock.PENDING) {
                        LockSupport.park(lock);
                    }
                    lock.clear();
                    return result;
                } finally {
                    lock.unlock();
                }
            });
            Thread waiter = Thread.startVirtualThread(task);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (LockSupport.getBlocker(waiter) != lock) {
                check(System.nanoTime() - deadline < 0, "virtual thread parked on this operation");
                Thread.sleep(1);
            }
            lock.finish(i);
            check(task.get(10, TimeUnit.SECONDS) == i, "completion woke the current lock holder");
        }
    }

    private static void testConcurrentHandoffs() throws InterruptedException {
        int producers = 4;
        int rounds = 6000;
        var queue = new ChunkedMpscRequests();
        var slots = new ReusableSlots();
        var failure = new AtomicReference<Throwable>();
        Thread[] workers = new Thread[producers];
        for (int i = 0; i < producers; i++) {
            int id = i;
            workers[i] = Thread.ofPlatform().daemon().start(() -> {
                try {
                    produce(queue, id, rounds);
                } catch (Throwable e) {
                    failure.compareAndSet(null, e);
                }
            });
        }

        int commands = producers * (rounds + rounds * 2 / 3);
        for (int i = 0; i < commands;) {
            UringSocketLock cancel = queue.peekCancel();
            if (cancel != null) {
                long token = cancel.ownerToken;
                queue.removeCancel();
                check(cancel.cancelNext == null, "detach before allowing cancellation reuse");
                if (token != 0) {
                    finish(slots, cancel, token, slots.buffer(token).getInt(0));
                }
                cancel.acknowledgeCancel();
                i++;
                continue;
            }
            long ticket = queue.peek();
            if (ticket == ChunkedMpscRequests.NONE) {
                if (failure.get() != null) {
                    throw new AssertionError("producer failed", failure.get());
                }
                Thread.onSpinWait();
                continue;
            }
            UringSocketLock mailbox = queue.completion(ticket);
            check(queue.kind(ticket) == ChunkedMpscRequests.SUBMIT, "concurrent submit kind");
            ByteBuffer buffer = queue.buffer(ticket);
            int value = queue.length(ticket);
            int mode = queue.opcode(ticket);
            check(buffer.getInt(0) == value && queue.address(ticket) == ~((long) value),
                  "consumer observes published buffer bytes and parameters");
            check(queue.fd(ticket) == (value - 1) / rounds && mode == ((value - 1) % rounds) % 3,
                  "consumer observes the submitting producer and mode");
            long token = slots.acquire(mailbox, buffer);
            check(token != 0 && mailbox.ownerToken == 0, "register a fresh operation");
            mailbox.ownerToken = token;
            queue.remove(ticket);
            if (mode != 2 || mailbox.cancelAcknowledged()) {
                finish(slots, mailbox, token, value);
            }
            i++;
        }
        for (Thread worker : workers) {
            worker.join();
        }
        if (failure.get() != null) {
            throw new AssertionError("producer failed", failure.get());
        }
        check(queue.isEmpty(), "concurrent queue fully drained");
    }

    private static void produce(ChunkedMpscRequests queue, int id, int rounds) {
        var mailbox = new UringSocketLock();
        var buffer = ByteBuffer.allocate(Integer.BYTES);
        mailbox.lock();
        try {
            for (int i = 0; i < rounds; i++) {
                int value = id * rounds + i + 1;
                int mode = i % 3;
                mailbox.prepare(null, true, 0);
                buffer.putInt(0, value);

                long ticket = queue.tryClaimSubmit();
                queue.commitSubmit(ticket, mailbox, buffer, id, mode, ~((long) value), value);
                if (mode != 0) {
                    queue.publishCancel(mailbox);
                }
                long result;
                while ((result = mailbox.result()) == UringSocketLock.PENDING
                        || (mode != 0 && !mailbox.cancelAcknowledged())) {
                    Thread.onSpinWait();
                }
                check(result == value, "producer observes only the result for its current operation");
                mailbox.clear();
            }
        } finally {
            mailbox.unlock();
        }
    }

    private static void finish(ReusableSlots slots, UringSocketLock mailbox, long token, int value) {
        mailbox.ownerToken = 0;
        slots.release(token);
        mailbox.finish(value);
    }

    private static Field field(Class<?> type, String name) throws ReflectiveOperationException {
        Field f = type.getDeclaredField(name);
        f.setAccessible(true);
        return f;
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }
}
