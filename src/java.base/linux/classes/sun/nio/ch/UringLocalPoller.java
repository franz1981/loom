/*
 * Copyright (c) 2026, Oracle and/or its affiliates. All rights reserved.
 * DO NOT ALTER OR REMOVE COPYRIGHT NOTICES OR THIS FILE HEADER.
 *
 * This code is free software; you can redistribute it and/or modify it
 * under the terms of the GNU General Public License version 2 only, as
 * published by the Free Software Foundation.  Oracle designates this
 * particular file as subject to the "Classpath" exception as provided
 * by Oracle in the LICENSE file that accompanied this code.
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
package sun.nio.ch;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;

import static sun.nio.ch.EPoll.*;
import static sun.nio.ch.UringSocketIO.*;

/**
 * Mode 4 socket completion poller. Only the native carrier touches the ring.
 * Mounted threads append to its local FIFO with their continuation pinned.
 * A resumed waiter may request cancellation from any carrier.
 */
final class UringLocalPoller extends CarrierLocalPoller implements UringSocketIO.Owner {
    private static final AtomicBoolean REPORTED = new AtomicBoolean();
    private final ReusableSlots slots = new ReusableSlots();
    private UringRing ring;
    private UringSocketLock first, last;
    private volatile UringSocketLock firstCancel;
    private UringSocketLock lastCancel;
    private volatile Throwable failure;
    private int inFlight;
    private int cancelInFlight;
    private int cancelBatch;
    private boolean watchingEpoll;
    private boolean pendingSubmissions;

    UringLocalPoller() throws IOException { }

    @Override
    public void start() {
        try {
            // SINGLE_ISSUER is bound by setup to this native task. The scheduler
            // creates LocalPoller objects before it starts their owning threads.
            int sq = entries("sqEntries", 256);
            int cq = entries("cqEntries", Math.max(4096, sq));
            if (cq < sq) {
                throw new IllegalArgumentException("io_uring CQ must hold at least one full SQ");
            }
            ring = UringRing.create(sq, cq, eventfd.efd());
            cancelBatch = Math.min(32, Math.min(sq / 2, sq - 3));
            int err = EPoll.ctl(epfd, EPOLL_CTL_DEL, eventfd.efd(), 0);
            if (err != 0) {
                throw new IOException("epoll_ctl DEL eventfd: " + err);
            }
            // One outstanding asynchronous READ consumes all wakeups. Keeping it
            // out of the readiness set also avoids a second wake CQE per write.
            IOUtil.configureBlocking(eventfd.efd(), true);
        } catch (IOException | RuntimeException | LinkageError | OutOfMemoryError e) {
            if (ring != null) {
                ring.close();
                ring = null;
                restoreEpollWake();
            }
            report(e);
        }
    }

    private static int entries(String name, int defaultValue) {
        String key = "jdk.nio.uring.blockingSocket." + name;
        int n = Integer.parseInt(System.getProperty(key, Integer.toString(defaultValue)));
        if (n < 4 || Integer.bitCount(n) != 1) {
            throw new IllegalArgumentException(key + " must be a power of two of at least 4");
        }
        return n;
    }

    private static void report(Throwable e) {
        if (REPORTED.compareAndSet(false, true)) {
            System.err.println("Carrier io_uring unavailable, using epoll: " + e);
        }
    }

    private void restoreEpollWake() {
        try {
            IOUtil.configureBlocking(eventfd.efd(), false);
            int err = EPoll.ctl(epfd, EPOLL_CTL_MOD, eventfd.efd(), EPOLLIN | EPOLLET);
            if (err == 2) { // ENOENT
                err = EPoll.ctl(epfd, EPOLL_CTL_ADD, eventfd.efd(), EPOLLIN | EPOLLET);
            }
            if (err != 0) {
                throw new IOException("epoll_ctl eventfd: " + err);
            }
        } catch (IOException e) {
            throw new InternalError(e);
        }
    }

    @Override
    public boolean available() {
        return ring != null;
    }

    @Override
    public Throwable failure() {
        return failure;
    }

    @Override
    public void enqueue(UringSocketLock op) {
        if (last == null) {
            first = op;
        } else {
            last.next = op;
        }
        last = op;
    }

    private void removeFirst(UringSocketLock op) {
        first = op.next;
        op.next = null;
        if (first == null) {
            last = null;
        }
    }

    /** Only used when a park could not unmount. Normally op is the tail. */
    @Override
    public boolean withdraw(UringSocketLock op) {
        UringSocketLock previous = null;
        for (UringSocketLock entry = first; entry != null; entry = entry.next) {
            if (entry == op) {
                if (previous == null) {
                    removeFirst(op);
                } else {
                    previous.next = op.next;
                    if (last == op) {
                        last = previous;
                    }
                    op.next = null;
                }
                return true;
            }
            previous = entry;
        }
        return false;
    }

    @Override
    public synchronized void cancel(UringSocketLock op) {
        if (failure != null) {
            op.acknowledgeCancel();
            return;
        }
        if (lastCancel == null) {
            firstCancel = op;
        } else {
            lastCancel.cancelNext = op;
        }
        lastCancel = op;
        // A foreign cancellation can arrive even when the carrier has no runnable
        // task. Write once on the empty-to-nonempty transition of this rare lane.
        if (firstCancel == op) {
            try {
                wakeup();
            } catch (IOException e) {
                throw new InternalError(e);
            }
        }
    }

    private synchronized void removeCancel(UringSocketLock op) {
        firstCancel = op.cancelNext;
        op.cancelNext = null;
        if (firstCancel == null) {
            lastCancel = null;
        }
    }

    @Override
    public boolean hasRegistrations() {
        return inFlight != 0 || cancelInFlight != 0 || first != null || firstCancel != null
                || pendingSubmissions || super.hasRegistrations();
    }

    @Override
    public boolean poll(int timeout) throws IOException {
        if (ring == null) {
            return super.poll(timeout);
        }
        try {
            // A wake CQE, even with no socket CQE, must return control to the
            // scheduler so it rechecks the run queue after publishing PARKED.
            boolean ready = drainCompletions(false);
            boolean wait = timeout < 0 && !ready && first == null && firstCancel == null;
            if (!ring.hasUnconsumedSubmissions()) {
                if (!watchingEpoll && super.hasRegistrations()) {
                    watchingEpoll = ring.addEpollWatch(epfd);
                }
                drainCancels();
                stageRequests();
            }
            ring.enter(wait);
            drainCompletions(false);
            pendingSubmissions = ring.pending() != 0;
            return first != null || firstCancel != null || pendingSubmissions;
        } catch (IOException | RuntimeException | Error e) {
            retire(e);
            return true;
        }
    }

    private void drainCancels() {
        UringSocketLock op;
        // Leave room for normal I/O in every fresh batch.
        int limit = cancelBatch;
        while (limit-- > 0 && (op = firstCancel) != null) {
            long token = op.ownerToken;
            if (token != 0) {
                if (!ring.addCancel(token, UringRing.CANCEL_TOKEN)) {
                    break;
                }
                cancelInFlight++;
            }
            removeCancel(op);
            op.acknowledgeCancel();
        }
    }

    private void stageRequests() {
        UringSocketLock op;
        while ((op = first) != null && ring.hasSocketIOSpace()) {
            if (op.shouldCancel()) {
                removeFirst(op);
                op.finish(NOT_SUBMITTED);
                continue;
            }
            long token = slots.acquire(op, op.buffer);
            if (token == 0) {
                removeFirst(op);
                op.finish(RESOURCE_EXHAUSTED);
                continue;
            }
            try {
                ring.addSocketIO(!op.read, op.fd, op.address, op.length, token, op);
            } catch (RuntimeException | Error e) {
                slots.release(token);
                throw e;
            }
            op.ownerToken = token;
            inFlight++;
            removeFirst(op);
        }
    }

    private boolean drainCompletions(boolean retiring) throws IOException {
        int tail = ring.completionTail();
        boolean ready = ring.hasCompletions(tail);
        try {
            while (ring.pollCompletion(tail)) {
                long token = ring.completionToken();
                int result = ring.completionResult();
                if (token == UringRing.EPOLL_TOKEN) {
                    watchingEpoll = false;
                    if (!retiring) {
                        if (result < 0) {
                            throw new IOException("io_uring epoll watch: " + UringNative.errorString(result));
                        }
                        super.poll(0);
                    }
                } else if (token == UringRing.CANCEL_TOKEN) {
                    cancelInFlight--;
                    if (!retiring && result < 0) {
                        int kind = UringNative.errnoKind(result);
                        if (kind != UringNative.NOT_FOUND && kind != UringNative.ALREADY) {
                            throw new IOException("io_uring cancel: " + UringNative.errorString(result));
                        }
                    }
                } else {
                    UringSocketLock op = slots.lookup(token);
                    if (op == null) {
                        throw new IOException("Unexpected io_uring completion token");
                    }
                    long outcome = result;
                    op.socketNonempty = result > 0 && ring.socketNonempty();
                    if (result < 0 && op.usedPollFirst && UringNative.rejectsRecvHint(result)) {
                        ring.disablePollFirst();
                        outcome = RETRY_WITHOUT_HINT;
                    }
                    slots.release(token);
                    op.ownerToken = 0;
                    inFlight--;
                    op.finish(outcome);
                }
            }
            return ready;
        } finally {
            ring.flushCompletions();
        }
    }

    private void retire(Throwable cause) {
        synchronized (this) {
            failure = cause;
        }
        report(cause);
        while (first != null) {
            UringSocketLock op = first;
            removeFirst(op);
            op.finish(FAILED);
        }
        while (firstCancel != null) {
            UringSocketLock op = firstCancel;
            removeCancel(op);
            op.acknowledgeCancel();
        }

        // Retract SQEs the kernel has not consumed, then cancel accepted
        // requests and wait for each original CQE before releasing any buffer.
        ring.beginRetirement();
        while (inFlight != 0 || ring.wakePending()) {
            try {
                drainCompletions(true);
                if (inFlight != 0 || ring.wakePending()) {
                    ring.retire();
                }
            } catch (IOException e) {
                LockSupport.parkNanos(1_000_000);
            }
        }
        ring.close();
        ring = null;
        pendingSubmissions = false;
        cancelInFlight = 0;
        restoreEpollWake();
    }
}
