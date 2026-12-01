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

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Socket read or write lock with room for one io_uring completion. The thread
 * doing I/O holds the lock until it observes the result and any cancel acknowledgement.
 */
@SuppressWarnings("serial") // Internal socket locks are never serialized.
final class UringSocketLock extends ReentrantLock {
    static final long PENDING = Long.MIN_VALUE;

    private static final VarHandle RESULT;
    private static final VarHandle CANCEL_ACKNOWLEDGED;
    private static final VarHandle CANCEL_REQUESTED;
    static {
        try {
            var lookup = MethodHandles.lookup();
            RESULT = lookup.findVarHandle(UringSocketLock.class, "result", long.class);
            CANCEL_ACKNOWLEDGED = lookup.findVarHandle(UringSocketLock.class, "cancelAcknowledged", boolean.class);
            CANCEL_REQUESTED = lookup.findVarHandle(UringSocketLock.class, "cancelRequested", boolean.class);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private long result;
    private boolean cancelAcknowledged;
    private boolean cancelRequested;

    // Intrusive owner-local FIFO. The waiter fills the operation while mounted
    // on the owner and holds the direction lock until native retirement.
    UringSocketLock next;
    ByteBuffer buffer;
    int fd;
    long address;
    int length;

    // Written by the waiter before submission and read by the owner while
    // deciding whether to materialize the SQE.
    private UringSocketIO.Endpoint socket;
    boolean read;
    private long deadline;

    // Only the ring owner accesses ownerToken while the operation is active.
    long ownerToken;
    // Owner-only receive state. The readiness hint survives release of the read lock.
    boolean socketNonempty;
    boolean usedPollFirst;

    // Used by the cancellation queue and cleared before acknowledging the cancel.
    UringSocketLock cancelNext;

    // Set before publication to request MSG_DONTWAIT on a pre-interrupted thread.
    boolean immediate;
    // Set on a read lock at channel construction if the descriptor or listener was inherited.
    boolean inherited;
    private boolean inUse;

    void prepare(UringSocketIO.Endpoint socket, boolean read, long deadline) {
        assert isHeldByCurrentThread() && !inUse && ownerToken == 0;
        inUse = true;
        this.socket = socket;
        this.read = read;
        this.deadline = deadline;
        // The waiter owns these fields until the submit slot is published.
        cancelRequested = false;
        cancelAcknowledged = false;
        result = PENDING;
    }

    void requestCancel() {
        CANCEL_REQUESTED.setOpaque(this, true);
    }

    boolean shouldCancel() {
        // An advisory early check. A racing cancellation also has its own queue entry.
        return (boolean) CANCEL_REQUESTED.getOpaque(this) || socket.uringCancelled(read)
                || (deadline != 0 && deadline - System.nanoTime() <= 0);
    }

    long result() {
        return (long) RESULT.getVolatile(this);
    }

    boolean cancelAcknowledged() {
        return (boolean) CANCEL_ACKNOWLEDGED.getVolatile(this);
    }

    // Capture the waiter before publishing either predicate: publication can
    // let it return, unlock, and hand this direction to a different thread.
    void finish(long value) {
        Thread thread = getOwner();
        assert thread != null;
        RESULT.setVolatile(this, value);
        LockSupport.unpark(thread);
    }

    void acknowledgeCancel() {
        Thread thread = getOwner();
        assert thread != null;
        CANCEL_ACKNOWLEDGED.setVolatile(this, true);
        LockSupport.unpark(thread);
    }

    void clear() {
        buffer = null;
        socket = null;
        inUse = false;
    }
}
