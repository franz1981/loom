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

/** Linux io_uring setup, syscalls and resource release. */
final class UringNative {
    // io_uring UAPI constants and offsets, checked by the native setup code.
    static final int OP_ASYNC_CANCEL = 14;
    static final int OP_READ = 22;
    static final int OP_SEND = 26;
    static final int OP_RECV = 27;
    static final int RECVSEND_POLL_FIRST = 1;
    static final int SETUP_TASKRUN_FLAG = 1 << 9;
    static final int SQ_CQ_OVERFLOW = 1 << 1;
    static final int SQ_TASKRUN = 1 << 2;
    static final int CQE_MORE = 1 << 1;
    static final int CQE_SOCK_NONEMPTY = 1 << 2;

    static final int SQE_BYTES = 64;
    static final int SQE_FD = 4;
    static final int SQE_OFF = 8;
    static final int SQE_ADDR = 16;
    static final int SQE_LEN = 24;
    static final int SQE_FLAGS = 28;
    static final int SQE_TOKEN = 32;
    static final int SQE_RESERVED = 40;
    static final int CQE_BYTES = 16;
    static final int CQE_RESULT = 8;
    static final int CQE_FLAGS = 12;

    // Setup result. Queue fields are offsets relative to their mapped region.
    static final int MAP_FD = 0;
    static final int MAP_WAKE_FD = 1;
    static final int MAP_SQ_HEAD = 2;
    static final int MAP_SQ_TAIL = 3;
    static final int MAP_SQ_FLAGS = 4;
    static final int MAP_SQ_DROPPED = 5;
    static final int MAP_SQ_ARRAY = 6;
    static final int MAP_SQES_ADDRESS = 7;
    static final int MAP_SQ_ENTRIES = 8;
    static final int MAP_CQ_HEAD = 9;
    static final int MAP_CQ_TAIL = 10;
    static final int MAP_CQ_OVERFLOW = 11;
    static final int MAP_CQES = 12;
    static final int MAP_CQ_ENTRIES = 13;
    static final int MAP_SETUP_FLAGS = 14;
    static final int MAP_SEND_FLAGS = 15;
    static final int MAP_SQ_ADDRESS = 16;
    static final int MAP_SQ_LENGTH = 17;
    static final int MAP_CQ_ADDRESS = 18;
    static final int MAP_CQ_LENGTH = 19;
    static final int MAP_SQES_LENGTH = 20;
    static final int MAP_MSG_DONTWAIT = 21;
    static final int MAPPING_LENGTH = 22;

    static final int AGAIN = 1;
    static final int INTERRUPTED = 2;
    static final int CANCELLED = 3;
    static final int RESET = 4;
    static final int NOT_FOUND = 5;
    static final int ALREADY = 6;
    static final int BROKEN_PIPE = 7;
    private static final int BAD_FD = 8;
    private static final int NOT_CONNECTED = 9;
    private static final int TIMED_OUT = 10;
    private static final int INVALID = 11;
    private static final int NOT_SUPPORTED = 12;
    private static final int ERRNO_LENGTH = 13;
    private static final int[] ERRNOS;

    private UringNative() { }

    private static native void init(int[] errnos);
    static native long create(int entries, int completions, long[] mapping) throws IOException;

    static native int enter(int fd, int submit, long waitNanos) throws IOException;
    static native void signal(int wakeFd) throws IOException;
    static native void retire(int fd) throws IOException;

    // The caller must prevent concurrent signaling and retire the socket and wake SQEs.
    static native void close(long handle);

    static boolean rejectsRecvHint(int result) {
        return result == ERRNOS[INVALID] || result == ERRNOS[NOT_SUPPORTED];
    }

    static int cancelledResult() {
        return ERRNOS[CANCELLED];
    }

    static int errnoKind(int result) {
        for (int kind = 1; kind < ERRNOS.length; kind++) {
            if (ERRNOS[kind] == result) {
                return kind;
            }
        }
        return 0;
    }

    static String errorString(int result) {
        return switch (errnoKind(result)) {
            case AGAIN -> "Resource temporarily unavailable";
            case INTERRUPTED -> "Interrupted system call";
            case CANCELLED -> "Operation canceled";
            case RESET -> "Connection reset by peer";
            case NOT_FOUND -> "No such file or directory";
            case ALREADY -> "Operation already in progress";
            case BROKEN_PIPE -> "Broken pipe";
            case BAD_FD -> "Bad file descriptor";
            case NOT_CONNECTED -> "Transport endpoint is not connected";
            case TIMED_OUT -> "Connection timed out";
            default -> "Unexpected io_uring result " + result;
        };
    }

    static {
        IOUtil.load();
        ERRNOS = new int[ERRNO_LENGTH];
        init(ERRNOS);
    }
}
