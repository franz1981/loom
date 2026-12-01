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
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.util.concurrent.locks.ReentrantLock;

import jdk.internal.access.JavaLangAccess;
import jdk.internal.access.SharedSecrets;
import jdk.internal.vm.Continuation;
import jdk.internal.util.OperatingSystem;
import sun.net.ConnectionResetException;

/**
 * Linux io_uring service for blocking socket I/O on virtual threads.
 * Each ring is submitted to and reaped by a single platform thread.
 */
final class UringSocketIO {
    private static final String PROPERTY = "jdk.nio.uring.blockingSocket";
    private static final JavaLangAccess JLA = SharedSecrets.getJavaLangAccess();
    static final boolean REQUESTED = Boolean.getBoolean(PROPERTY)
            && OperatingSystem.isLinux() && Boolean.getBoolean("jdk.virtualThreadScheduler.useMpsc")
            && System.getProperty("jdk.pollerMode", "4").equals("4");

    // Mailbox states outside of the full signed int CQE result range.
    static final long NOT_SUBMITTED = Long.MIN_VALUE + 1;
    static final long FAILED = Long.MIN_VALUE + 3;
    static final long RETRY_WITHOUT_HINT = Long.MIN_VALUE + 2;
    static final long RESOURCE_EXHAUSTED = Long.MIN_VALUE + 4;

    private UringSocketIO() { }

    interface Endpoint {
        /**
         * Tests for close or directional shutdown. The caller must publish
         * these conditions before signalling the operation's waiter.
         */
        boolean uringCancelled(boolean read);
    }

    interface Owner extends LocalPoller {
        boolean available();
        void enqueue(UringSocketLock completion);
        boolean withdraw(UringSocketLock completion);
        void cancel(UringSocketLock completion);
        Throwable failure();
    }

    static ReentrantLock newSocketLock() {
        return REQUESTED ? new UringSocketLock() : new ReentrantLock();
    }

    static boolean enabled() {
        return REQUESTED && Thread.currentThread().isVirtual();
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
        Owner owner;
        boolean interrupted;
        Continuation.pin();
        try {
            if (!(JLA.currentCarrierThread() instanceof LocalPoller.Carrier carrier)
                    || !(carrier.localPoller() instanceof Owner candidate) || !candidate.available()) {
                return IOStatus.UNSUPPORTED;
            }
            owner = candidate;
            completion.prepare(socket, read, deadline);
            interrupted = Thread.interrupted();
            completion.immediate = interrupted;
            completion.buffer = buffer;
            completion.fd = fd;
            completion.address = address;
            completion.length = length;
            owner.enqueue(completion);
        } finally {
            Continuation.unpin();
        }

        boolean cancelSent = false;
        boolean couldNotPark = false;
        Throwable waitFailure = null;
        try {
            // This loop is in the publishing frame so even an exception before
            // entering a park cannot unwind an operation with a live SQE.
            for (;;) {
                long result = completion.result();
                if (result != UringSocketLock.PENDING
                        && (!cancelSent || completion.cancelAcknowledged())) {
                    if (result <= 0) {
                        if (waitFailure instanceof IOException e) {
                            throw e;
                        }
                        if (waitFailure instanceof RuntimeException e) {
                            throw e;
                        }
                        if (waitFailure instanceof Error e) {
                            throw e;
                        }
                    }
                    if (couldNotPark && (result == NOT_SUBMITTED || result == UringNative.cancelledResult())
                            && !interrupted && !socket.uringCancelled(read)
                            && (deadline == 0 || deadline - System.nanoTime() > 0)) {
                        return IOStatus.UNSUPPORTED;
                    }
                    return translate(owner, socket, read, deadline, result,
                            interrupted || waiter.isInterrupted());
                }

                try {
                    interrupted |= Thread.interrupted();
                    long remaining = deadline == 0 ? 0 : deadline - System.nanoTime();
                    if (!cancelSent && result == UringSocketLock.PENDING
                            && (couldNotPark || waitFailure != null || (interrupted && !completion.immediate)
                                || socket.uringCancelled(read) || (deadline != 0 && remaining <= 0))) {
                        completion.requestCancel();
                        cancelSent = true;
                        owner.cancel(completion);
                        continue;
                    }

                    long nanos = cancelSent || result != UringSocketLock.PENDING ? 0 : remaining;
                    if (!JLA.tryParkVirtualThread(nanos)) {
                        // A pinned thread must not block its own issuer. With no
                        // unmount yet, the SQE is still in the local FIFO and we
                        // can go straight to the PR's system-poller fallback.
                        couldNotPark = true;
                        Continuation.pin();
                        try {
                            if (JLA.currentCarrierThread() instanceof LocalPoller.Carrier carrier
                                    && carrier.localPoller() instanceof Owner current) {
                                if (current == owner && !cancelSent && owner.withdraw(completion)) {
                                    return IOStatus.UNSUPPORTED;
                                }
                                // A later park can also fail (e.g. yielding ran
                                // out of memory after a spurious wake). Cancel
                                // and keep driving this native carrier's ring
                                // until the original CQE releases the buffer.
                                current.poll(0);
                            }
                        } finally {
                            Continuation.unpin();
                        }
                    }
                } catch (IOException | RuntimeException | Error e) {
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
            throw new IOException("io_uring blocking socket I/O stopped", owner.failure());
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
            throw new IOException("io_uring socket I/O canceled", owner.failure());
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

}
