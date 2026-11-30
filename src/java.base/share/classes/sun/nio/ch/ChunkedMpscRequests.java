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

import jdk.internal.vm.annotation.Contended;

/**
 * Submit and cancellation queues for the producers of an io_uring owner.
 * A producer claims its submit ticket before publishing, so submits are
 * materialized in ticket order. Cancellations are published independently.
 */
final class ChunkedMpscRequests {
    static final long NONE = -1;
    static final byte SUBMIT = 1;
    static final byte ABORT = 2;

    private static final int SHIFT = 10;
    private static final int SIZE = 1 << SHIFT;
    private static final int MASK = SIZE - 1;

    // The upper bit freezes a segment at its last tail. Ticket values never wrap.
    private static final long TAIL_MASK = Long.MAX_VALUE;
    private static final int MAX_CAPACITY = 1 << 30;
    private static final long FROZEN = Long.MIN_VALUE;

    private static final VarHandle ACTIVE;
    private static final VarHandle TAIL_STATE;
    private static final VarHandle PRODUCER_LIMIT;
    private static final VarHandle HEAD;
    private static final VarHandle NEXT;
    private static final VarHandle CANCEL_INBOX;
    private static final VarHandle KIND = MethodHandles.arrayElementVarHandle(byte[].class);
    static {
        try {
            MethodHandles.Lookup lookup = MethodHandles.lookup();
            ACTIVE = lookup.findVarHandle(ChunkedMpscRequests.class, "active", Segment.class);
            TAIL_STATE = lookup.findVarHandle(Segment.class, "tailState", long.class);
            PRODUCER_LIMIT = lookup.findVarHandle(Segment.class, "producerLimit", long.class);
            HEAD = lookup.findVarHandle(ChunkedMpscRequests.class, "head", long.class);
            NEXT = lookup.findVarHandle(Segment.class, "next", Segment.class);
            CANCEL_INBOX = lookup.findVarHandle(ChunkedMpscRequests.class, "cancelInbox",
                                               UringSocketLock.class);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private static final class Page {
        final byte[] kind;
        final UringSocketLock[] completion;
        final ByteBuffer[] buffer;
        final int[] fd;
        final int[] opcode;
        final long[] address;
        final int[] length;

        Page(int size) {
            kind = new byte[size];
            completion = new UringSocketLock[size];
            buffer = new ByteBuffer[size];
            fd = new int[size];
            opcode = new int[size];
            address = new long[size];
            length = new int[size];
        }
    }

    private static final class Segment {
        final int capacity;
        final int indexMask;
        final Page[] pages;
        final Segment previous;
        volatile Segment next;
        // Producers CAS the tail on every claim. Keep segment metadata and
        // the infrequently refreshed capacity check off that cache line.
        @Contended
        volatile long tailState;
        @Contended
        long producerLimit;

        Segment(int capacity, Segment previous) {
            this.capacity = capacity;
            this.producerLimit = capacity;
            this.indexMask = capacity - 1;
            this.previous = previous;
            this.tailState = previous == null ? 0 : NONE;
            int pageSize = Math.min(SIZE, capacity);
            pages = new Page[(indexMask >>> SHIFT) + 1];
            for (int i = 0; i < pages.length; i++) {
                pages[i] = new Page(pageSize);
            }
        }

        Page page(long ticket) {
            return pages[((int) ticket & indexMask) >>> SHIFT];
        }
    }

    private volatile Segment active;
    @Contended("consumer")
    private long head;
    @Contended("consumer")
    private Segment consumerSegment;

    @Contended
    private volatile UringSocketLock cancelInbox;
    @Contended("consumer")
    private UringSocketLock cancelHead;

    ChunkedMpscRequests() {
        this.active = new Segment(SIZE, null);
        this.consumerSegment = active;
    }

    int capacity() {
        return active.capacity;
    }

    private Segment segment(long ticket) {
        // A producer with an old ticket can commit into its original segment.
        // Retaining earlier segments uses fewer than twice the current capacity.
        Segment segment = active;
        Segment previous;
        while ((previous = segment.previous) != null && ticket < (previous.tailState & TAIL_MASK)) {
            segment = previous;
        }
        return segment;
    }

    private void finishGrowth(Segment segment, long frozenState) {
        Segment next = segment.next;
        assert next != null && frozenState < 0;
        TAIL_STATE.compareAndSet(next, NONE, frozenState & ~FROZEN);
        ACTIVE.compareAndSet(this, segment, next);
    }

    private void tryGrow(Segment segment, long tail) {
        if (segment.next == null) {
            if (segment.capacity == MAX_CAPACITY) {
                throw new OutOfMemoryError("io_uring submit queue capacity exhausted");
            }
            // A producer delayed while allocating cannot stop another
            // producer from installing a successor and freezing this segment.
            Segment next = new Segment(segment.capacity * 2, segment);
            NEXT.compareAndSet(segment, null, next);
        }

        // Once frozen, any producer can activate the prepared successor.
        long frozenState = tail | FROZEN;
        if (tail - (long) HEAD.getAcquire(this) >= segment.capacity
                && TAIL_STATE.compareAndSet(segment, tail, frozenState)) {
            finishGrowth(segment, frozenState);
        }
    }

    /** Claims a submit ticket, growing the queue as needed. */
    long tryClaimSubmit() {
        for (;;) {
            Segment segment = active;
            long tail = segment.tailState;
            if (tail < 0) {
                finishGrowth(segment, tail);
                continue;
            }
            if (tail == TAIL_MASK) {
                throw new OutOfMemoryError("io_uring submit queue tickets exhausted");
            }
            long limit = (long) PRODUCER_LIMIT.getAcquire(segment);
            if (tail >= limit) {
                long observedHead = (long) HEAD.getAcquire(this);
                if (tail - observedHead >= segment.capacity) {
                    tryGrow(segment, tail);
                    continue;
                }
                // Only this slow path reads the consumer's sequence. Publishing
                // the refreshed limit also publishes the owner's slot clears.
                long nextLimit = Math.min(observedHead, TAIL_MASK - segment.capacity)
                        + segment.capacity;
                if (!PRODUCER_LIMIT.compareAndSet(segment, limit, nextLimit)) {
                    continue;
                }
            }
            if (TAIL_STATE.compareAndSet(segment, tail, tail + 1)) {
                return tail;
            }
        }
    }

    /** Publishes one cancel per operation, without allocating or claiming a submit ticket. */
    void publishCancel(UringSocketLock completion) {
        assert completion.cancelNext == null;
        // If the head is removed and reused before the CAS, it still denotes
        // the current head. Producers never read a predecessor's links.
        UringSocketLock previous;
        do {
            previous = cancelInbox;
            completion.cancelNext = previous;
        } while (!CANCEL_INBOX.compareAndSet(this, previous, completion));
    }

    // Consumer only. Detach the inbox as a whole, then reverse it for FIFO.
    UringSocketLock peekCancel() {
        if (cancelHead == null && cancelInbox != null) {
            UringSocketLock completion = (UringSocketLock) CANCEL_INBOX.getAndSet(this, null);
            while (completion != null) {
                UringSocketLock next = completion.cancelNext;
                completion.cancelNext = cancelHead;
                cancelHead = completion;
                completion = next;
            }
        }
        return cancelHead;
    }

    // The owner must detach the mailbox before acknowledging it for reuse.
    void removeCancel() {
        UringSocketLock completion = cancelHead;
        assert completion != null;
        cancelHead = completion.cancelNext;
        completion.cancelNext = null;
    }

    // The kind publishes all parallel slot arrays to the owner's acquire read.
    void commitSubmit(long ticket, UringSocketLock completion, ByteBuffer buffer,
                      int fd, int opcode, long address, int length) {
        Segment segment = segment(ticket);
        Page page = segment.page(ticket);
        int offset = offset(segment, ticket);
        page.completion[offset] = completion;
        page.buffer[offset] = buffer;
        page.fd[offset] = fd;
        page.opcode[offset] = opcode;
        page.address[offset] = address;
        page.length[offset] = length;
        KIND.setRelease(page.kind, offset, SUBMIT);
    }

    void abortSubmit(long ticket) {
        Segment segment = segment(ticket);
        KIND.setRelease(segment.page(ticket).kind, offset(segment, ticket), ABORT);
    }

    // Consumer only. A producer can hold the first ticket while later tickets
    // are already committed, so a missing publication is distinct from empty.
    long peek() {
        long ticket = head;
        // A published slot is sufficient. Consult the producers' tail only
        // when the slot is empty and the consumer may need to cross segments.
        for (;;) {
            Segment segment = consumerSegment;
            if ((byte) KIND.getAcquire(segment.page(ticket).kind, offset(segment, ticket)) != 0) {
                return ticket;
            }
            Segment next = segment.next;
            if (next == null) {
                return NONE;
            }
            long state = segment.tailState;
            if (state >= 0 || (state & TAIL_MASK) != ticket) {
                return NONE;
            }
            if (next.tailState == NONE) {
                return NONE;
            }
            consumerSegment = next;
        }
    }

    boolean isEmpty() {
        return (active.tailState & TAIL_MASK) == head && cancelHead == null && cancelInbox == null;
    }

    private static int offset(Segment segment, long ticket) {
        return (int) ticket & segment.indexMask & MASK;
    }

    byte kind(long ticket) {
        Segment segment = consumerSegment;
        // peek acquired this slot. Only the owner can clear it now.
        return segment.page(ticket).kind[offset(segment, ticket)];
    }

    UringSocketLock completion(long ticket) {
        Segment segment = consumerSegment;
        return segment.page(ticket).completion[offset(segment, ticket)];
    }

    ByteBuffer buffer(long ticket) {
        Segment segment = consumerSegment;
        return segment.page(ticket).buffer[offset(segment, ticket)];
    }

    int fd(long ticket) {
        Segment segment = consumerSegment;
        return segment.page(ticket).fd[offset(segment, ticket)];
    }

    int opcode(long ticket) {
        Segment segment = consumerSegment;
        return segment.page(ticket).opcode[offset(segment, ticket)];
    }

    long address(long ticket) {
        Segment segment = consumerSegment;
        return segment.page(ticket).address[offset(segment, ticket)];
    }

    int length(long ticket) {
        Segment segment = consumerSegment;
        return segment.page(ticket).length[offset(segment, ticket)];
    }

    void remove(long ticket) {
        assert ticket == head;
        Segment segment = consumerSegment;
        Page page = segment.page(ticket);
        int offset = offset(segment, ticket);
        page.completion[offset] = null;
        page.buffer[offset] = null;
        page.kind[offset] = 0;
        HEAD.setRelease(this, ticket + 1);
    }
}
