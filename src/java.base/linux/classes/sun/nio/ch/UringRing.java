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
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;

import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

import static sun.nio.ch.UringNative.*;

/**
 * Owner-only view of the Linux io_uring ABI. The kernel owns SQ head and CQ
 * tail. This thread owns SQ tail and CQ head. Each shared counter pairs a
 * release store by its writer with an acquire load by its reader.
 */
final class UringRing {
    private static final VarHandle COUNTER = JAVA_INT.varHandle();
    private static final boolean ADDRESS_32 = ValueLayout.ADDRESS.byteSize() == Integer.BYTES;
    private static final boolean BIG_ENDIAN = ByteOrder.nativeOrder() == ByteOrder.BIG_ENDIAN;
    private static final boolean POLL_FIRST = Boolean.parseBoolean(
            System.getProperty("jdk.nio.uring.blockingSocket.pollFirst", "true"));
    private static final long WAKE_TOKEN = Long.MIN_VALUE;
    static final long EPOLL_TOKEN = Long.MIN_VALUE + 1;
    static final long CANCEL_TOKEN = -1;

    private final long handle;
    private final Arena arena;
    private final MemorySegment sq;
    private final MemorySegment cq;
    private final MemorySegment sqes;
    private final long wakeBufferAddress;
    private final int fd;
    private final int wakeFd;
    private final long sqHeadOffset;
    private final long sqTailOffset;
    private final long sqFlagsOffset;
    private final long sqDroppedOffset;
    private final int sqEntries;
    private final int sqMask;
    private final long cqHeadOffset;
    private final long cqTailOffset;
    private final long cqOverflowOffset;
    private final long cqesOffset;
    private final int cqMask;
    private final boolean taskrunFlag;
    private final int sendFlags;
    private final int dontWait;

    private boolean pollFirst;
    private int sqTail;
    private int publishedSqTail;
    private int cqHead;
    private int publishedCqHead;
    private boolean wakeArmed;
    private boolean shortSubmit;

    private int completionFlags;
    private long completionOffset;
    private boolean retractedCompletion;
    private boolean retiring;
    private int retractedHead;
    private int retractedTail;

    static UringRing create(int entries, int completions, int wakeFd) throws IOException {
        long[] mapping = new long[MAPPING_LENGTH];
        Arena arena = Arena.ofShared();
        long handle = 0;
        try {
            handle = UringNative.create(entries, completions, mapping);
            return new UringRing(handle, arena, mapping, wakeFd);
        } catch (Throwable t) {
            try {
                arena.close();
            } finally {
                if (handle != 0) {
                    UringNative.close(handle);
                }
            }
            throw t;
        }
    }

    @SuppressWarnings("restricted")
    private UringRing(long handle, Arena arena, long[] mapping, int wakeFd) {
        this.handle = handle;
        this.arena = arena;
        sq = MemorySegment.ofAddress(mapping[MAP_SQ_ADDRESS])
                .reinterpret(mapping[MAP_SQ_LENGTH], arena, null);
        cq = MemorySegment.ofAddress(mapping[MAP_CQ_ADDRESS])
                .reinterpret(mapping[MAP_CQ_LENGTH], arena, null);
        sqes = MemorySegment.ofAddress(mapping[MAP_SQES_ADDRESS])
                .reinterpret(mapping[MAP_SQES_LENGTH], arena, null);
        // A single private buffer lasts through all eventfd reads and is
        // released only after the final read has retired.
        wakeBufferAddress = arena.allocate(JAVA_LONG).address();
        fd = (int) mapping[MAP_FD];
        this.wakeFd = wakeFd;
        sqHeadOffset = mapping[MAP_SQ_HEAD];
        sqTailOffset = mapping[MAP_SQ_TAIL];
        sqFlagsOffset = mapping[MAP_SQ_FLAGS];
        sqDroppedOffset = mapping[MAP_SQ_DROPPED];
        sqEntries = (int) mapping[MAP_SQ_ENTRIES];
        sqMask = sqEntries - 1;
        cqHeadOffset = mapping[MAP_CQ_HEAD];
        cqTailOffset = mapping[MAP_CQ_TAIL];
        cqOverflowOffset = mapping[MAP_CQ_OVERFLOW];
        cqesOffset = mapping[MAP_CQES];
        cqMask = (int) mapping[MAP_CQ_ENTRIES] - 1;
        taskrunFlag = (mapping[MAP_SETUP_FLAGS] & SETUP_TASKRUN_FLAG) != 0;
        pollFirst = POLL_FIRST && taskrunFlag;
        sendFlags = (int) mapping[MAP_SEND_FLAGS];
        dontWait = (int) mapping[MAP_MSG_DONTWAIT];

        // The kernel reads but never writes the identity array or the SQEs.
        // Keep fixed fields zero and write the variable fields on each use.
        long sqArray = mapping[MAP_SQ_ARRAY];
        for (int i = 0; i < sqEntries; i++) {
            sq.set(JAVA_INT, sqArray + (long) i * Integer.BYTES, i);
            long sqe = sqeOffset(i);
            sqes.set(JAVA_LONG, sqe + SQE_OFF, 0L);
            sqes.set(JAVA_LONG, sqe + SQE_RESERVED, 0L);
            sqes.set(JAVA_LONG, sqe + SQE_RESERVED + Long.BYTES, 0L);
            sqes.set(JAVA_LONG, sqe + SQE_RESERVED + 2 * Long.BYTES, 0L);
        }
    }

    boolean wakePending() {
        return wakeArmed;
    }

    int pending() {
        return sqTail - (int) COUNTER.getAcquire(sq, sqHeadOffset);
    }

    // Distinguish a suffix left by enter from SQEs staged in the current pass.
    boolean hasUnconsumedSubmissions() {
        return publishedSqTail != (int) COUNTER.getAcquire(sq, sqHeadOffset);
    }

    boolean hasSocketIOSpace() {
        // Reserve one SQ slot each for wake rearm and cancellation. Consumed
        // SQEs are reusable even while their operations wait for socket I/O.
        return pending() < sqEntries - 2;
    }

    void addSocketIO(boolean write, int socketFd, long address, int length, long token,
                     UringSocketLock completion) {
        assert hasSocketIOSpace();
        if (ADDRESS_32) {
            address &= 0xffff_ffffL;
        }
        int flags = (write ? sendFlags : 0) | (completion.immediate ? dontWait : 0);
        // A pre-interrupted probe must try the socket immediately. Inherited
        // sockets may have SO_RCVLOWAT above one and data below that threshold.
        completion.usedPollFirst = pollFirst && !write && !completion.socketNonempty
                && !completion.immediate && !completion.inherited;
        int ioprio = completion.usedPollFirst ? RECVSEND_POLL_FIRST : 0;
        addSqe(write ? OP_SEND : OP_RECV, ioprio, socketFd, address, length, flags, token);
    }

    boolean addCancel(long targetToken, long controlToken) {
        if (pending() >= sqEntries - 1) {
            return false;
        }
        addSqe(OP_ASYNC_CANCEL, 0, -1, targetToken, 0, 0, controlToken);
        return true;
    }

    boolean addEpollWatch(int epfd) {
        if (!hasSocketIOSpace()) {
            return false;
        }
        // POLL_ADD's poll32_events uses swapped 16-bit halves on big-endian.
        addSqe(OP_POLL_ADD, 0, epfd, 0, 0, BIG_ENDIAN ? 1 << 16 : 1, EPOLL_TOKEN);
        return true;
    }

    private void armWake() {
        addSqe(OP_READ, 0, wakeFd, wakeBufferAddress, Long.BYTES, 0, WAKE_TOKEN);
        wakeArmed = true;
    }

    private long sqeOffset(int position) {
        return (long) (position & sqMask) * SQE_BYTES;
    }

    private void addSqe(int opcode, int ioprio, int socketFd, long addr, int len, int flags, long token) {
        long sqe = sqeOffset(sqTail);
        sqes.set(JAVA_INT, sqe, BIG_ENDIAN ? (opcode << 24) | ioprio : opcode | (ioprio << 16));
        sqes.set(JAVA_INT, sqe + SQE_FD, socketFd);
        sqes.set(JAVA_LONG, sqe + SQE_ADDR, addr);
        sqes.set(JAVA_INT, sqe + SQE_LEN, len);
        sqes.set(JAVA_INT, sqe + SQE_FLAGS, flags);
        sqes.set(JAVA_LONG, sqe + SQE_TOKEN, token);
        // Commit the owner-local entry only after all mapped writes succeed.
        sqTail++;
    }

    private void publishSqTail() {
        if (sqTail != publishedSqTail) {
            COUNTER.setRelease(sq, sqTailOffset, sqTail);
            publishedSqTail = sqTail;
        }
    }

    private void checkRing() throws IOException {
        // On a NODROP ring the SQ_CQ_OVERFLOW flag reports a backlog, while
        // the CQ overflow counter records completions that were actually lost.
        if ((int) COUNTER.getAcquire(sq, sqDroppedOffset) != 0
                || (int) COUNTER.getAcquire(cq, cqOverflowOffset) != 0) {
            throw new IOException("io_uring dropped an SQE or CQE");
        }
    }

    int enter(boolean wait) throws IOException {
        checkRing();
        if (!wakeArmed) {
            armWake();
        }
        publishSqTail();

        // The kernel SQ head accounts for partial submission. Unconsumed SQEs
        // remain in place and must be retried before the owner sleeps.
        int submit = pending();
        int flags = (int) COUNTER.getAcquire(sq, sqFlagsOffset);
        if (shortSubmit || (flags & SQ_CQ_OVERFLOW) != 0) {
            // A short submission can return before GETEVENTS runs. After the
            // owner drains the visible CQ, drive deferred work and overflow
            // without submitting the same suffix again or waiting for I/O.
            shortSubmit = false;
            return UringNative.enter(fd, 0, 0);
        }
        boolean needsEnter = submit != 0 || (flags & SQ_TASKRUN) != 0;
        if (!needsEnter) {
            if (!wait && taskrunFlag) {
                return 0;
            }
            if (wait) {
                if (cqHead != completionTail()) {
                    return 0;
                }
                return UringNative.enter(fd, 0, -1);
            }
        }
        int submitted = UringNative.enter(fd, submit, 0);
        shortSubmit = submitted < submit;
        return submitted;
    }

    boolean hasCompletions(int tail) {
        return cqHead != tail;
    }

    int completionTail() {
        return (int) COUNTER.getAcquire(cq, cqTailOffset);
    }

    /**
     * Advance to the next reportable completion. Call the accessors before
     * advancing again or flushing the CQ head.
     */
    boolean pollCompletion(int tail) throws IOException {
        while (cqHead != tail) {
            long cqe = cqesOffset + (long) (cqHead++ & cqMask) * CQE_BYTES;
            completionFlags = cq.get(JAVA_INT, cqe + CQE_FLAGS);
            if ((completionFlags & CQE_MORE) != 0) {
                if (!retiring) {
                    throw new IOException("Unexpected multishot io_uring completion");
                }
                continue;
            }
            if (cq.get(JAVA_LONG, cqe) != WAKE_TOKEN) {
                completionOffset = cqe;
                retractedCompletion = false;
                return true;
            }
            wakeArmed = false;
            if (!retiring) {
                int result = cq.get(JAVA_INT, cqe + CQE_RESULT);
                if (result != Long.BYTES) {
                    throw new IOException("io_uring eventfd read failed: " + errorString(result));
                }
            }
        }

        while (retractedHead != retractedTail) {
            long sqe = sqeOffset(retractedHead++);
            if (sqes.get(JAVA_LONG, sqe + SQE_TOKEN) != WAKE_TOKEN) {
                completionOffset = sqe;
                completionFlags = 0;
                retractedCompletion = true;
                return true;
            }
            wakeArmed = false;
        }
        return false;
    }

    long completionToken() {
        return retractedCompletion ? sqes.get(JAVA_LONG, completionOffset + SQE_TOKEN)
                : cq.get(JAVA_LONG, completionOffset);
    }

    int completionResult() {
        return retractedCompletion ? cancelledResult()
                : cq.get(JAVA_INT, completionOffset + CQE_RESULT);
    }

    boolean socketNonempty() {
        return (completionFlags & CQE_SOCK_NONEMPTY) != 0;
    }

    void disablePollFirst() {
        pollFirst = false;
    }

    void flushCompletions() {
        if (cqHead != publishedCqHead) {
            COUNTER.setRelease(cq, cqHeadOffset, cqHead);
            publishedCqHead = cqHead;
        }
    }

    void beginRetirement() {
        retiring = true;
        // With no SQPOLL thread and no enter in progress, the SQ head marks
        // exactly which SQEs were consumed. Retract the remainder in place.
        retractedHead = (int) COUNTER.getAcquire(sq, sqHeadOffset);
        retractedTail = sqTail;
        sqTail = retractedHead;
        publishSqTail();
    }

    void retire() throws IOException {
        // A cancellation result alone does not retire a buffer. Drive the
        // ring until the outstanding data and wake CQEs are visible.
        UringNative.retire(fd);
    }

    void close() {
        if (wakeArmed) {
            throw new IllegalStateException("io_uring eventfd read has not retired");
        }
        try {
            arena.close();
        } finally {
            UringNative.close(handle);
        }
    }
}
