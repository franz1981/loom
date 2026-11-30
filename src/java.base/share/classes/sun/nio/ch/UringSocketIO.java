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
import java.io.InterruptedIOException;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;

import jdk.internal.access.JavaLangAccess;
import jdk.internal.access.SharedSecrets;
import jdk.internal.misc.InnocuousThread;
import jdk.internal.util.OperatingSystem;
import jdk.internal.vm.annotation.Contended;
import sun.net.ConnectionResetException;

/**
 * Linux io_uring service for blocking socket I/O on virtual threads.
 * Each ring is submitted to and reaped by a single platform thread.
 */
final class UringSocketIO {
    private static final String PROPERTY = "jdk.nio.uring.blockingSocket";
    private static final JavaLangAccess JLA = SharedSecrets.getJavaLangAccess();
    private static final boolean REQUESTED = Boolean.getBoolean(PROPERTY);

    // Mailbox states outside of the full signed int CQE result range.
    private static final long NOT_SUBMITTED = Long.MIN_VALUE + 1;
    private static final long FAILED = Long.MIN_VALUE + 3;
    private static final long RETRY_WITHOUT_HINT = Long.MIN_VALUE + 2;
    private static final long RESOURCE_EXHAUSTED = Long.MIN_VALUE + 4;

    private UringSocketIO() { }

    interface Endpoint {
        /**
         * Tests for close or directional shutdown. The caller must publish
         * these conditions before signalling the operation's waiter.
         */
        boolean uringCancelled(boolean read);
    }

    private static class Service {
        static final Owner[] OWNERS = start();
    }

    static ReentrantLock newSocketLock() {
        return REQUESTED && OperatingSystem.isLinux() ? new UringSocketLock() : new ReentrantLock();
    }

    static boolean enabled() {
        return REQUESTED
                && JLA.usesBuiltinVirtualThreadScheduler(Thread.currentThread())
                && Service.OWNERS != null;
    }

    /**
     * Attempts a single socket operation. The caller keeps the descriptor
     * registered and must retain the staging buffer until this method returns.
     * A deadline of zero means there is no timeout.
     */
    static int tryIO(int fd, long address, int length, boolean read, ByteBuffer buffer,
                     Endpoint socket, long deadline, UringSocketLock completion) throws IOException {
        int n;
        do {
            n = submitAndWait(fd, address, length, read, buffer, socket, deadline, completion);
        } while (IOStatus.okayToRetry(n));
        return n;
    }

    private static int submitAndWait(int fd, long address, int length, boolean read,
                                     ByteBuffer buffer, Endpoint socket, long deadline,
                                     UringSocketLock completion)
            throws IOException {
        Thread waiter = Thread.currentThread();
        Owner[] owners = Service.OWNERS;
        Owner owner = owners.length == 1 ? owners[0]
                : owners[Math.floorMod(fd ^ (fd >>> 16), owners.length)];

        completion.prepare(socket, read, deadline);
        boolean committed = false;
        // An already-interrupted socket stream gets one nonblocking ring attempt.
        boolean interrupted = Thread.interrupted();
        completion.immediate = interrupted;
        boolean cancellationRequested = false;
        boolean cancelSent = false;
        Throwable waitFailure = null;
        try {
            try {
                if (!owner.beginPublish()) {
                    throw new IOException("io_uring blocking socket I/O stopped", owner.failure.get());
                }
                try {
                    long claim = owner.requests.tryClaimSubmit();
                    try {
                        owner.requests.commitSubmit(claim, completion, buffer, fd,
                                read ? Owner.RECV : Owner.SEND, address, length);
                        committed = true;
                    } finally {
                        if (!committed) {
                            owner.requests.abortSubmit(claim);
                        }
                    }
                } finally {
                    owner.endPublishAndNotify();
                }
            } catch (RuntimeException | Error e) {
                if (!committed) {
                    throw e;
                }
                waitFailure = e;
            }

            // This loop is in the publishing frame so even an exception before
            // entering a park cannot unwind an operation with a live SQE.
            for (;;) {
                long result = completion.result();
                if (result != UringSocketLock.PENDING
                        && (!cancelSent || completion.cancelAcknowledged())) {
                    if (result <= 0) {
                        if (waitFailure instanceof RuntimeException e) {
                            throw e;
                        }
                        if (waitFailure instanceof Error e) {
                            throw e;
                        }
                    }
                    return translate(owner, socket, read, deadline, result,
                            interrupted || waiter.isInterrupted());
                }

                try {
                    if (waitFailure != null) {
                        owner.fail(waitFailure);
                        cancellationRequested = true;
                    }
                    interrupted |= Thread.interrupted();
                    long remaining = deadline == 0 ? 0 : deadline - System.nanoTime();
                    if (!cancellationRequested && result == UringSocketLock.PENDING
                            && ((interrupted && !completion.immediate) || socket.uringCancelled(read)
                                || (deadline != 0 && remaining <= 0))) {
                        cancellationRequested = true;
                        completion.requestCancel();
                        if (owner.beginPublish()) {
                            try {
                                owner.requests.publishCancel(completion);
                                cancelSent = true;
                            } finally {
                                owner.endPublishAndNotify();
                            }
                        }
                        continue;
                    }

                    if (cancellationRequested || deadline == 0 || result != UringSocketLock.PENDING) {
                        LockSupport.park(socket);
                    } else {
                        LockSupport.parkNanos(socket, remaining);
                    }
                } catch (RuntimeException | Error e) {
                    waitFailure = e;
                }
            }
        } finally {
            if (interrupted) {
                waiter.interrupt();
            }
            completion.clear();
        }
    }

    private static int translate(Owner owner, Endpoint socket, boolean read, long deadline,
                                 long result, boolean interrupted) throws IOException {
        if (result >= 0) {
            return read && result == 0 ? IOStatus.EOF : (int) result;
        }
        if (result == RETRY_WITHOUT_HINT) {
            if (!interrupted && !socket.uringCancelled(read)
                    && (deadline == 0 || deadline - System.nanoTime() > 0)) {
                return IOStatus.UNAVAILABLE;
            }
            result = NOT_SUBMITTED;
        }
        boolean channel = socket instanceof SocketChannelImpl;
        if (result == RESOURCE_EXHAUSTED) {
            throw new IOException("Cannot allocate io_uring socket operation slot");
        }
        if (result == FAILED) {
            throw new IOException("io_uring blocking socket I/O stopped", owner.failure.get());
        }
        int kind = result == NOT_SUBMITTED ? UringNative.CANCELLED
                : UringNative.errnoKind((int) result);
        // Let the channel's end methods report interruption and close. Zero
        // also lets the channel apply the existing half-close rules.
        if (channel && (kind == UringNative.CANCELLED || kind == UringNative.AGAIN
                        || kind == UringNative.INTERRUPTED)
                && (interrupted || socket.uringCancelled(read))) {
            return 0;
        }
        if (kind == UringNative.CANCELLED) {
            if (interrupted) {
                throw new InterruptedIOException();
            }
            if (socket.uringCancelled(read)) {
                if (read) {
                    return IOStatus.EOF;
                }
                throw new SocketException("Socket output is shutdown");
            }
            if (deadline != 0 && deadline - System.nanoTime() <= 0) {
                throw new SocketTimeoutException("Read timed out");
            }
            throw new IOException("io_uring socket I/O canceled", owner.failure.get());
        }
        return switch (kind) {
            case UringNative.AGAIN -> {
                if (interrupted) {
                    throw new InterruptedIOException();
                }
                yield IOStatus.UNAVAILABLE;
            }
            case UringNative.INTERRUPTED -> {
                if (interrupted) {
                    throw new InterruptedIOException();
                }
                yield IOStatus.INTERRUPTED;
            }
            case UringNative.RESET, UringNative.BROKEN_PIPE -> {
                if (read) {
                    throw new ConnectionResetException();
                }
                throw new IOException(UringNative.errorString((int) result));
            }
            default -> throw new IOException(UringNative.errorString((int) result));
        };
    }

    private static int ringEntries(String name, int defaultValue) {
        String property = PROPERTY + "." + name;
        int value = Integer.parseInt(System.getProperty(property, Integer.toString(defaultValue)));
        if (value < 4 || Integer.bitCount(value) != 1) {
            throw new IllegalArgumentException(property + " must be a power of two of at least 4");
        }
        return value;
    }

    private static Owner[] start() {
        if (!OperatingSystem.isLinux()) {
            warn("unavailable on this operating system", null);
            return null;
        }

        Owner[] owners = null;
        boolean started = false;
        boolean interrupted = false;
        try {
            String value = System.getProperty(PROPERTY + ".owners");
            int cpus = Runtime.getRuntime().availableProcessors();
            int count = value == null ? Math.clamp(cpus, 1, 64) : Integer.parseInt(value);
            if (count < 1 || count > 64) {
                throw new IllegalArgumentException(PROPERTY + ".owners must be between 1 and 64");
            }
            int sqEntries = ringEntries("sqEntries", 256);
            int cqEntries = ringEntries("cqEntries", Math.max(8192, sqEntries));
            if (cqEntries < sqEntries) {
                throw new IllegalArgumentException(PROPERTY + ".cqEntries must be at least sqEntries");
            }
            owners = new Owner[count];
            for (int i = 0; i < count; i++) {
                Owner owner = new Owner(i, sqEntries, cqEntries);
                owners[i] = owner;
                owner.thread.start();
            }
            for (Owner owner : owners) {
                for (;;) {
                    try {
                        owner.started.await();
                        break;
                    } catch (InterruptedException e) {
                        interrupted = true;
                    }
                }
                if (owner.failure.get() != null) {
                    warn("unavailable", owner.failure.get());
                    return null;
                }
            }
            Owner[] group = owners;
            JLA.registerShutdownHook(4, true, () -> stop(group));
            started = true;
            return owners;
        } catch (RuntimeException | LinkageError e) {
            warn("unavailable", e);
            return null;
        } finally {
            if (!started && owners != null) {
                stop(owners);
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static void stop(Owner[] owners) {
        for (Owner owner : owners) {
            if (owner != null) {
                owner.stop();
            }
        }
    }

    private static void warn(String message, Throwable cause) {
        System.err.println("io_uring blocking socket I/O " + message
                + (cause == null ? "" : ": " + cause));
    }

    private static final class Owner {
        private static final int RECV = 0;
        private static final int SEND = 1;

        // The high bit stops further publishers. The remaining bits count
        // publishers that may still commit and signal using wakeFd.
        private static final int STOPPED = Integer.MIN_VALUE;
        private static final VarHandle PUBLISHERS;
        private static final VarHandle IDLE;
        static {
            try {
                var lookup = MethodHandles.lookup();
                PUBLISHERS = lookup.findVarHandle(Owner.class, "publishers", int.class);
                IDLE = lookup.findVarHandle(Owner.class, "idle", boolean.class);
            } catch (ReflectiveOperationException e) {
                throw new ExceptionInInitializerError(e);
            }
        }

        // Every publisher updates the count and checks the independent wake gate.
        @Contended
        private volatile int publishers;
        @Contended
        private volatile boolean idle;
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final CountDownLatch started = new CountDownLatch(1);

        private final Thread thread;
        private final ChunkedMpscRequests requests = new ChunkedMpscRequests();
        private final ReusableSlots slots = new ReusableSlots();
        private UringRing ring;
        private int wakeFd = -1;
        @Contended("owner")
        private int inFlight;
        // Long.MIN_VALUE is reserved by the native eventfd poll.
        @Contended("owner")
        private long nextCancelToken = Long.MIN_VALUE + 1;

        Owner(int index, int sqEntries, int cqEntries) {
            thread = InnocuousThread.newSystemThread("UringSocketIO-" + index, () -> run(sqEntries, cqEntries));
            thread.setDaemon(true);
        }

        boolean beginPublish() {
            int count;
            do {
                count = publishers;
                if (count < 0) {
                    return false;
                }
            } while (!PUBLISHERS.compareAndSet(this, count, count + 1));
            return true;
        }

        void endPublish() {
            if ((int) PUBLISHERS.getAndAdd(this, -1) == (STOPPED | 1)) {
                LockSupport.unpark(thread);
            }
        }

        void endPublishAndNotify() {
            // The volatile decrement orders slot publication before reading idle.
            // After arming idle the owner reads publishers before checking the
            // queue. Either it observes the publication or we observe it idle.
            endPublish();
            if (idle && beginPublish()) {
                try {
                    // Hold admission while signalling so shutdown cannot close wakeFd.
                    notifyOwner();
                } finally {
                    endPublish();
                }
            }
        }

        private void notifyOwner() {
            if (IDLE.compareAndSet(this, true, false)) {
                try {
                    UringNative.signal(wakeFd);
                } catch (IOException | Error e) {
                    fail(e);
                }
            }
        }

        void stop() {
            if (beginPublish()) {
                try {
                    stopAdmission();
                    notifyOwner();
                } finally {
                    endPublish();
                }
            }
        }

        private boolean stopped() {
            return publishers < 0;
        }

        private void stopAdmission() {
            PUBLISHERS.getAndBitwiseOr(this, STOPPED);
        }

        private void fail(Throwable cause) {
            failure.compareAndSet(null, cause);
            stopAdmission();
        }

        private void run(int sqEntries, int cqEntries) {
            try {
                ring = UringRing.create(sqEntries, cqEntries);
                wakeFd = ring.wakeFd();
            } catch (Throwable t) {
                fail(t);
            } finally {
                started.countDown();
            }
            if (ring == null) {
                return;
            }
            try {
                runLoop();
            } catch (Throwable t) {
                fail(t);
            } finally {
                stopAdmission();
                // No queued reference or eventfd notification can appear after
                // the last admitted publisher leaves.
                while (publishers != STOPPED) {
                    LockSupport.park();
                }
                try {
                    Throwable cause = failure.get();
                    if (cause != null) {
                        warn(thread.getName() + " stopped", cause);
                    }
                } finally {
                    failQueuedRequests();
                    retire();
                    ring.close();
                }
            }
        }

        private void runLoop() throws IOException {
            int requestBatch = ring.submissionEntries();
            // Keep room for one data request even on the minimum four-entry SQ,
            // in addition to the wake and cancellation slots reserved by the ring.
            int cancelBatch = Math.min(requestBatch / 2, requestBatch - 3);
            while (!stopped()) {
                int completed = drainCompletions(false);
                int cancelled = 0;
                int processed = 0;
                if (!ring.hasUnconsumedSubmissions()) {
                    // Both lanes get SQ space in a fresh batch. After a partial
                    // enter, consume the remaining SQEs before adding another
                    // batch so a busy cancel lane cannot starve data.
                    cancelled = drainCancels(cancelBatch);
                    processed = drainRequests(requestBatch);
                }
                int submitted = ring.enter(false);

                // Recheck the CQ immediately, including after a partial or
                // interrupted enter. Only wait when all staged SQEs are consumed.
                if (ring.pending() != 0 || submitted > 0
                        || completed != 0 || cancelled == cancelBatch || processed == requestBatch) {
                    continue;
                }

                idle = true;
                try {
                    // stopped() reads the publisher count for the wakeup handshake.
                    if (!stopped() && requests.peekCancel() == null
                            && requests.peek() == ChunkedMpscRequests.NONE) {
                        ring.enter(true);
                    }
                } finally {
                    IDLE.setRelease(this, false);
                }
            }
        }

        private int drainRequests(int limit) throws IOException {
            for (int i = 0; i < limit; i++) {
                long claim = requests.peek();
                if (claim == ChunkedMpscRequests.NONE) {
                    return i;
                }
                switch (requests.kind(claim)) {
                    case ChunkedMpscRequests.SUBMIT -> {
                        if (!submit(claim)) {
                            return i;
                        }
                    }
                    case ChunkedMpscRequests.ABORT -> requests.remove(claim);
                    default -> throw new IOException("Invalid io_uring socket request");
                }
            }
            return limit;
        }

        private boolean submit(long claim) {
            UringSocketLock completion = requests.completion(claim);
            if (completion.shouldCancel()) {
                requests.remove(claim);
                completion.finish(NOT_SUBMITTED);
                return true;
            }
            if (!ring.hasSocketIOSpace()) {
                // Keep the request queued and let enter consume the staged
                // SQEs. No completion from a pending socket is needed.
                return false;
            }

            ByteBuffer buffer = requests.buffer(claim);
            int fd = requests.fd(claim);
            long address = requests.address(claim);
            int length = requests.length(claim);
            boolean send = requests.opcode(claim) == SEND;
            requests.remove(claim);

            long token;
            try {
                token = slots.acquire(completion, buffer);
            } catch (OutOfMemoryError e) {
                // Page growth occurs before a slot is acquired.
                token = 0;
            }
            if (token == 0) {
                completion.finish(RESOURCE_EXHAUSTED);
                return true;
            }

            try {
                ring.addSocketIO(send, fd, address, length, token, completion);
            } catch (RuntimeException | Error e) {
                // A failed mapped write cannot commit the owner-local SQ tail.
                slots.release(token);
                fail(e);
                completion.finish(FAILED);
                throw e;
            }
            completion.ownerToken = token;
            inFlight++;
            return true;
        }

        private int drainCancels(int limit) throws IOException {
            for (int i = 0; i < limit; i++) {
                UringSocketLock completion = requests.peekCancel();
                if (completion == null) {
                    return i;
                }
                long target = completion.ownerToken;
                if (target != 0) {
                    if (nextCancelToken == 0) {
                        throw new IOException("io_uring socket cancellation tokens exhausted");
                    }
                    // The ring preserves SQ order, including a target
                    // left pending after a partial enter.
                    if (!ring.addCancel(target, nextCancelToken)) {
                        return i;
                    }
                    nextCancelToken++;
                }
                // A cancel can precede its submit in the independent lane.
                // The submit will see the waiter's cancellation marker.
                requests.removeCancel();
                completion.acknowledgeCancel();
            }
            return limit;
        }

        private int drainCompletions(boolean retiring) throws IOException {
            int tail = ring.completionTail();
            boolean canStage = !retiring && !ring.hasUnconsumedSubmissions();
            int count = 0;
            try {
                while (ring.pollCompletion(tail)) {
                    long token = ring.completionToken();
                    int result = ring.completionResult();
                    if (token > 0) {
                        UringSocketLock completion = slots.lookup(token);
                        if (completion != null) {
                            finishOriginal(token, completion, result);
                        } else if (!retiring) {
                            throw new IOException("Unexpected io_uring socket completion token");
                        }
                    } else if (!retiring) {
                        if (token == 0) {
                            throw new IOException("Invalid io_uring socket completion token");
                        }
                        if (result < 0) {
                            int kind = UringNative.errnoKind(result);
                            if (kind != UringNative.NOT_FOUND && kind != UringNative.ALREADY) {
                                throw new IOException("io_uring socket cancellation failed: "
                                        + UringNative.errorString(result));
                            }
                        }
                    }
                    count++;
                    if (canStage) {
                        // Give each mailbox lane one turn per CQE. A carrier
                        // awakened earlier in this pass may already have published.
                        int cancels = drainCancels(1);
                        int requests = drainRequests(1);
                        if ((cancels != 0 || requests != 0) && !ring.hasSocketIOSpace()) {
                            ring.flushCompletions();
                            ring.enter(false);
                            canStage = !ring.hasUnconsumedSubmissions();
                        }
                    }
                }
                return count;
            } finally {
                ring.flushCompletions();
            }
        }

        private void finishOriginal(long token, UringSocketLock completion, int result) {
            // Only a successful receive can carry SOCK_NONEMPTY. A stale hint
            // merely changes whether the next receive tries the socket first.
            completion.socketNonempty = result > 0 && ring.socketNonempty();
            long outcome = result;
            if (result < 0 && completion.usedPollFirst && UringNative.rejectsRecvHint(result)) {
                // A kernel may accept the setup flags but reject this SQE hint.
                // No bytes transferred. Each already-staged hinted receive can retry.
                ring.disablePollFirst();
                outcome = RETRY_WITHOUT_HINT;
            }
            completion.ownerToken = 0;
            slots.release(token);
            inFlight--;
            completion.finish(outcome);
        }

        private void failQueuedRequests() {
            long claim;
            while ((claim = requests.peek()) != ChunkedMpscRequests.NONE) {
                int kind = requests.kind(claim);
                UringSocketLock completion = requests.completion(claim);
                requests.remove(claim);
                if (kind == ChunkedMpscRequests.SUBMIT) {
                    completion.finish(FAILED);
                }
            }
            UringSocketLock completion;
            while ((completion = requests.peekCancel()) != null) {
                requests.removeCancel();
                completion.acknowledgeCancel();
            }
            assert requests.isEmpty();
        }

        private void retire() {
            if (!needsRetirement()) {
                return;
            }
            ring.beginRetirement();
            boolean reported = false;
            while (needsRetirement()) {
                try {
                    if (drainCompletions(true) != 0) {
                        continue;
                    }
                    if (!needsRetirement()) {
                        return;
                    }
                    ring.retire();
                    if (drainCompletions(true) != 0) {
                        continue;
                    }
                } catch (IOException e) {
                    fail(e);
                    if (!reported) {
                        reported = true;
                        warn(thread.getName() + " could not yet retire pending operations", e);
                    }
                }
                if (needsRetirement()) {
                    // Keep socket and wake memory live while retrying retirement.
                    LockSupport.parkNanos(1_000_000L);
                }
            }
        }

        private boolean needsRetirement() {
            return inFlight != 0 || ring.wakePending();
        }
    }
}
