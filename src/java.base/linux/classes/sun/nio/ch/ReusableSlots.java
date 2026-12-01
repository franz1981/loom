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

import java.nio.ByteBuffer;
import java.util.Arrays;

/**
 * Owner-confined table that retains each original request and its buffer until
 * the kernel can no longer access the buffer. Original tokens are positive.
 */
final class ReusableSlots {
    private static final int SHIFT = 10;
    private static final int SIZE = 1 << SHIFT;
    private static final int MASK = SIZE - 1;

    private static final class SlotPage {
        final UringSocketLock[] completion = new UringSocketLock[SIZE];
        final ByteBuffer[] buffer = new ByteBuffer[SIZE];
        final long[] generation = new long[SIZE];
    }

    private static final class IntChunkStack {
        private int[][] pages = new int[1][];
        private int pageCount;
        private int size;

        void ensureCapacity(int capacity) {
            int requiredPages = ((capacity - 1) >>> SHIFT) + 1;
            if (requiredPages > pages.length) {
                pages = Arrays.copyOf(pages, pages.length * 2);
            }
            while (pageCount < requiredPages) {
                pages[pageCount] = new int[SIZE];
                pageCount++;
            }
        }

        void push(int value) {
            int index = size++;
            pages[index >>> SHIFT][index & MASK] = value;
        }

        int pop() {
            int index = --size;
            return pages[index >>> SHIFT][index & MASK];
        }

        boolean isEmpty() {
            return size == 0;
        }
    }

    private SlotPage[] pages = new SlotPage[1];
    private final IntChunkStack free = new IntChunkStack();
    private final int max;
    private final int indexBits;
    private final int indexMask;
    private final long maxGeneration;
    private int next;

    ReusableSlots() {
        this(Integer.MAX_VALUE);
    }

    ReusableSlots(int max) {
        if (max < 1) {
            throw new IllegalArgumentException("Invalid slot capacity: " + max);
        }
        this.max = max;
        indexBits = Integer.SIZE - Integer.numberOfLeadingZeros(max - 1);
        indexMask = (int) ((1L << indexBits) - 1);
        maxGeneration = Long.MAX_VALUE >>> indexBits;
    }

    private long token(int index, long generation) {
        return (generation << indexBits) | index;
    }

    /** Returns zero if the token index space has been exhausted. */
    long acquire(UringSocketLock completion, ByteBuffer buffer) {
        assert completion != null && buffer != null;
        int index;
        if (free.isEmpty()) {
            if (next == max) {
                return 0;
            }
            index = next;
            int pageIndex = index >>> SHIFT;
            if (pageIndex == pages.length) {
                pages = Arrays.copyOf(pages, pages.length * 2);
            }
            if (pages[pageIndex] == null) {
                // Releasing every admitted index must be possible without allocation.
                free.ensureCapacity(index + 1);
                pages[pageIndex] = new SlotPage();
            }
            next++;
        } else {
            index = free.pop();
        }

        SlotPage page = pages[index >>> SHIFT];
        int offset = index & MASK;
        page.completion[offset] = completion;
        page.buffer[offset] = buffer;
        long generation = ++page.generation[offset];
        return token(index, generation);
    }

    private SlotPage livePage(long token) {
        int index = (int) token & indexMask;
        if (token <= 0 || index >= next) {
            return null;
        }
        SlotPage page = pages[index >>> SHIFT];
        int offset = index & MASK;
        if (page.generation[offset] != (token >>> indexBits) || page.completion[offset] == null) {
            return null;
        }
        return page;
    }

    UringSocketLock lookup(long token) {
        SlotPage page = livePage(token);
        int offset = (int) token & indexMask & MASK;
        return page == null ? null : page.completion[offset];
    }

    ByteBuffer buffer(long token) {
        SlotPage page = livePage(token);
        int offset = (int) token & indexMask & MASK;
        return page == null ? null : page.buffer[offset];
    }

    void release(long token) {
        SlotPage page = livePage(token);
        if (page == null) {
            throw new IllegalStateException("Invalid slot token: " + token);
        }

        int index = (int) token & indexMask;
        int offset = index & MASK;
        page.completion[offset] = null;
        page.buffer[offset] = null;
        if (page.generation[offset] < maxGeneration) {
            free.push(index);
        }
    }
}
