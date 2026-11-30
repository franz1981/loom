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

#include <errno.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/eventfd.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <unistd.h>

#include "jni.h"
#include "jni_util.h"
#include "jlong.h"
#include "sun_nio_ch_UringNative.h"

#define ABI(name) sun_nio_ch_UringNative_ ## name

/*
 * Minimal Linux io_uring UAPI. The build host may have headers that
 * predate io_uring even when the resulting JDK runs on a newer kernel.
 */
#if defined(__i386__) || (defined(__x86_64__) && !defined(__ILP32__)) || \
    defined(__arm__) || defined(__aarch64__) || defined(__powerpc__) || \
    defined(__s390__) || defined(__riscv) || defined(__loongarch__)
#ifndef __NR_io_uring_setup
#define __NR_io_uring_setup 425
#endif
#ifndef __NR_io_uring_enter
#define __NR_io_uring_enter 426
#endif
#ifndef __NR_io_uring_register
#define __NR_io_uring_register 427
#endif
#endif

#if defined(__NR_io_uring_setup) && defined(__NR_io_uring_enter) && \
    defined(__NR_io_uring_register)

#define IORING_OFF_SQ_RING              0
#define IORING_OFF_CQ_RING              0x8000000
#define IORING_OFF_SQES                 0x10000000
#define IORING_SETUP_CQSIZE             (1U << 3)
#define IORING_SETUP_SINGLE_ISSUER      (1U << 12)
#define IORING_SETUP_DEFER_TASKRUN      (1U << 13)
#define IORING_FEAT_SINGLE_MMAP         (1U << 0)
#define IORING_FEAT_NODROP              (1U << 1)
#define IORING_FEAT_FAST_POLL           (1U << 5)
#define IORING_FEAT_EXT_ARG             (1U << 8)
#define IORING_ENTER_GETEVENTS          (1U << 0)
#define IORING_ENTER_EXT_ARG            (1U << 3)
#define IORING_ASYNC_CANCEL_ALL         (1U << 0)
#define IORING_ASYNC_CANCEL_ANY         (1U << 2)
#define IORING_REGISTER_PROBE           8
#define IORING_REGISTER_SYNC_CANCEL     24
#define IO_URING_OP_SUPPORTED           (1U << 0)
#define PROBE_OPS                       32

typedef struct {
    uint32_t head, tail, mask, entries, flags, dropped, array, reserved;
    uint64_t user_addr;
} SqOffsets;

typedef struct {
    uint32_t head, tail, mask, entries, overflow, cqes, flags, reserved;
    uint64_t user_addr;
} CqOffsets;

typedef struct {
    uint32_t sq_entries, cq_entries, flags, sq_thread_cpu, sq_thread_idle;
    uint32_t features, wq_fd, reserved[3];
    SqOffsets sq_off;
    CqOffsets cq_off;
} RingParams;

typedef struct {
    uint8_t opcode, flags;
    uint16_t ioprio;
    int32_t fd;
    uint64_t off, addr;
    uint32_t len, op_flags;
    uint64_t user_data;
    uint64_t unused[3];
} Sqe;

typedef struct {
    uint64_t user_data;
    int32_t res;
    uint32_t flags;
} Cqe;

typedef struct {
    uint8_t op, reserved;
    uint16_t flags;
    uint32_t reserved2;
} ProbeOp;

typedef struct {
    uint8_t last_op, ops_len;
    uint16_t reserved;
    uint32_t reserved2[3];
    ProbeOp ops[PROBE_OPS];
} Probe;

typedef struct {
    int64_t sec, nsec;
} KernelTimespec;

typedef struct {
    uint64_t sigmask;
    uint32_t sigmask_size, reserved;
    uint64_t ts;
} WaitArg;

typedef struct {
    uint64_t addr;
    int32_t fd;
    uint32_t flags;
    KernelTimespec timeout;
    uint64_t reserved[4];
} SyncCancel;

_Static_assert(sizeof(RingParams) == 120, "io_uring_params");
_Static_assert(sizeof(Sqe) == ABI(SQE_BYTES), "io_uring_sqe");
_Static_assert(offsetof(Sqe, opcode) == 0, "io_uring_sqe.opcode");
_Static_assert(offsetof(Sqe, ioprio) == 2, "io_uring_sqe.ioprio");
_Static_assert(offsetof(Sqe, fd) == ABI(SQE_FD), "io_uring_sqe.fd");
_Static_assert(offsetof(Sqe, off) == ABI(SQE_OFF), "io_uring_sqe.off");
_Static_assert(offsetof(Sqe, addr) == ABI(SQE_ADDR), "io_uring_sqe.addr");
_Static_assert(offsetof(Sqe, len) == ABI(SQE_LEN), "io_uring_sqe.len");
_Static_assert(offsetof(Sqe, op_flags) == ABI(SQE_FLAGS), "io_uring_sqe operation flags");
_Static_assert(offsetof(Sqe, user_data) == ABI(SQE_TOKEN), "io_uring_sqe.user_data");
_Static_assert(offsetof(Sqe, unused) == ABI(SQE_RESERVED), "io_uring_sqe reserved fields");
_Static_assert(sizeof(Cqe) == ABI(CQE_BYTES), "io_uring_cqe");
_Static_assert(offsetof(Cqe, user_data) == 0, "io_uring_cqe.user_data");
_Static_assert(offsetof(Cqe, res) == ABI(CQE_RESULT), "io_uring_cqe.res");
_Static_assert(offsetof(Cqe, flags) == ABI(CQE_FLAGS), "io_uring_cqe.flags");
_Static_assert(sizeof(ProbeOp) == 8, "io_uring_probe_op");
_Static_assert(offsetof(Probe, ops) == 16, "io_uring_probe");
_Static_assert(sizeof(WaitArg) == 24, "io_uring_getevents_arg");
_Static_assert(sizeof(SyncCancel) == 64, "io_uring_sync_cancel_reg");

typedef struct {
    int fd, wake_fd;
    char *sq_map, *cq_map;
    size_t sq_map_size, cq_map_size, sqes_size;
    void *sqes;
} Ring;

static void destroy(Ring *ring) {
    if (ring->sqes != NULL) {
        munmap(ring->sqes, ring->sqes_size);
    }
    if (ring->cq_map != NULL && ring->cq_map != ring->sq_map) {
        munmap(ring->cq_map, ring->cq_map_size);
    }
    if (ring->sq_map != NULL) {
        munmap(ring->sq_map, ring->sq_map_size);
    }
    if (ring->fd >= 0) {
        close(ring->fd);
    }
    if (ring->wake_fd >= 0) {
        close(ring->wake_fd);
    }
    free(ring);
}

static int setup(int entries, int completions, RingParams *params) {
    const uint32_t attempts[] = {
        IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN |
            ABI(SETUP_TASKRUN_FLAG),
        IORING_SETUP_SINGLE_ISSUER,
        0
    };

    for (size_t i = 0; i < sizeof(attempts) / sizeof(attempts[0]); i++) {
        memset(params, 0, sizeof(*params));
        params->flags = IORING_SETUP_CQSIZE | attempts[i];
        params->cq_entries = completions;
        int fd = (int)syscall(__NR_io_uring_setup, entries, params);
        if (fd >= 0 || errno != EINVAL) {
            return fd;
        }
    }
    return -1;
}

static int registerSyncCancel(int fd) {
    SyncCancel cancel = {
        .fd = -1,
        .flags = IORING_ASYNC_CANCEL_ANY | IORING_ASYNC_CANCEL_ALL,
        .timeout = { .sec = 0, .nsec = 1000000 }
    };
    return (int)syscall(__NR_io_uring_register, fd, IORING_REGISTER_SYNC_CANCEL,
                        &cancel, 1);
}

static int probe(int fd, uint32_t features) {
    const uint32_t required =
        IORING_FEAT_NODROP | IORING_FEAT_FAST_POLL | IORING_FEAT_EXT_ARG;
    if ((features & required) != required) {
        errno = ENOTSUP;
        return -1;
    }

    Probe probe = {0};
    if (syscall(__NR_io_uring_register, fd, IORING_REGISTER_PROBE, &probe,
                PROBE_OPS) < 0) {
        return -1;
    }

    const uint8_t ops[] = {
        ABI(OP_RECV), ABI(OP_SEND), ABI(OP_READ), ABI(OP_ASYNC_CANCEL)
    };
    for (size_t i = 0; i < sizeof(ops) / sizeof(ops[0]); i++) {
        uint8_t op = ops[i];
        if (op >= probe.ops_len || (probe.ops[op].flags & IO_URING_OP_SUPPORTED) == 0) {
            errno = ENOTSUP;
            return -1;
        }
    }

    if (registerSyncCancel(fd) < 0 && errno != ENOENT) {
        return -1;
    }

    int result;
    do {
        result = (int)syscall(__NR_io_uring_enter, fd, 0, 0,
                              IORING_ENTER_GETEVENTS, NULL, 0);
    } while (result < 0 && errno == EINTR);
    return result;
}

static void *mapRing(int fd, size_t size, off_t offset) {
    void *address = mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, offset);
    return address == MAP_FAILED ? NULL : address;
}

static bool ringSizeValid(uint32_t entries) {
    return entries >= 4 && (entries & (entries - 1)) == 0;
}

static bool offsetValid(uint32_t offset, size_t size, size_t width) {
    return offset <= size - width && offset % width == 0;
}

static bool mapQueues(Ring *ring, const RingParams *params) {
    const SqOffsets *sq = &params->sq_off;
    const CqOffsets *cq = &params->cq_off;
    const size_t counter = sizeof(uint32_t);
    uint64_t sq_size = sq->array + (uint64_t)params->sq_entries * counter;
    uint64_t cq_size = cq->cqes + (uint64_t)params->cq_entries * sizeof(Cqe);
    uint64_t sqes_size = (uint64_t)params->sq_entries * sizeof(Sqe);
    if (!ringSizeValid(params->sq_entries) || !ringSizeValid(params->cq_entries) ||
        params->cq_entries < params->sq_entries ||
        sq_size > SIZE_MAX || cq_size > SIZE_MAX || sqes_size > SIZE_MAX ||
        sq->array % counter != 0 || cq->cqes % sizeof(uint64_t) != 0 ||
        !offsetValid(sq->head, sq_size, counter) ||
        !offsetValid(sq->tail, sq_size, counter) ||
        !offsetValid(sq->mask, sq_size, counter) ||
        !offsetValid(sq->flags, sq_size, counter) ||
        !offsetValid(sq->dropped, sq_size, counter) ||
        !offsetValid(cq->head, cq_size, counter) ||
        !offsetValid(cq->tail, cq_size, counter) ||
        !offsetValid(cq->mask, cq_size, counter) ||
        !offsetValid(cq->overflow, cq_size, counter)) {
        errno = EINVAL;
        return false;
    }

    ring->sq_map_size = sq_size;
    ring->cq_map_size = cq_size;
    ring->sqes_size = sqes_size;
    bool single = (params->features & IORING_FEAT_SINGLE_MMAP) != 0;
    if (single && ring->cq_map_size > ring->sq_map_size) {
        ring->sq_map_size = ring->cq_map_size;
    }
    ring->sq_map = mapRing(ring->fd, ring->sq_map_size, IORING_OFF_SQ_RING);
    if (ring->sq_map == NULL) {
        return false;
    }
    ring->cq_map = single ? ring->sq_map :
        mapRing(ring->fd, ring->cq_map_size, IORING_OFF_CQ_RING);
    if (ring->cq_map == NULL) {
        return false;
    }
    ring->sqes = mapRing(ring->fd, ring->sqes_size, IORING_OFF_SQES);
    if (ring->sqes == NULL) {
        return false;
    }

    if (*(const uint32_t *)(ring->sq_map + sq->mask) != params->sq_entries - 1 ||
        *(const uint32_t *)(ring->cq_map + cq->mask) != params->cq_entries - 1) {
        errno = EINVAL;
        return false;
    }
    return true;
}

static int enter(int fd, uint32_t submit, int64_t wait_nanos) {
    int result;
    if (wait_nanos > 0) {
        KernelTimespec timeout = {
            .sec = wait_nanos / 1000000000,
            .nsec = wait_nanos % 1000000000
        };
        WaitArg arg = { .ts = (uintptr_t)&timeout };
        result = (int)syscall(__NR_io_uring_enter, fd, submit, 1,
                              IORING_ENTER_GETEVENTS | IORING_ENTER_EXT_ARG,
                              &arg, sizeof(arg));
    } else {
        result = (int)syscall(__NR_io_uring_enter, fd, submit, 0,
                              IORING_ENTER_GETEVENTS, NULL, 0);
    }

    if (result < 0 && (errno == EINTR || errno == EAGAIN ||
                       errno == EBUSY || errno == ETIME)) {
        return 0;
    }
    return result;
}

JNIEXPORT jlong JNICALL
Java_sun_nio_ch_UringNative_create(JNIEnv *env, jclass clazz,
                                  jint entries, jint completions, jlongArray mapping) {
    if (entries < 4 || completions < entries ||
        (*env)->GetArrayLength(env, mapping) != ABI(MAPPING_LENGTH)) {
        JNU_ThrowIllegalArgumentException(env, "Invalid io_uring setup");
        return 0;
    }

    Ring *ring = calloc(1, sizeof(*ring));
    if (ring == NULL) {
        JNU_ThrowOutOfMemoryError(env, "io_uring");
        return 0;
    }
    ring->wake_fd = -1;

    RingParams params;
    ring->fd = setup(entries, completions, &params);
    const char *failure = "io_uring_setup";
    int error;
    if (ring->fd < 0) {
        goto failed;
    }
    failure = "io_uring feature probe";
    if (probe(ring->fd, params.features) != 0) {
        goto failed;
    }
    failure = "io_uring mmap";
    if (!mapQueues(ring, &params)) {
        goto failed;
    }
    failure = "io_uring eventfd";
    ring->wake_fd = eventfd(0, EFD_CLOEXEC);
    if (ring->wake_fd < 0) {
        goto failed;
    }

    const jlong values[ABI(MAPPING_LENGTH)] = {
        [ABI(MAP_FD)] = ring->fd,
        [ABI(MAP_WAKE_FD)] = ring->wake_fd,
        [ABI(MAP_SQ_HEAD)] = params.sq_off.head,
        [ABI(MAP_SQ_TAIL)] = params.sq_off.tail,
        [ABI(MAP_SQ_FLAGS)] = params.sq_off.flags,
        [ABI(MAP_SQ_DROPPED)] = params.sq_off.dropped,
        [ABI(MAP_SQ_ARRAY)] = params.sq_off.array,
        [ABI(MAP_SQES_ADDRESS)] = (uintptr_t)ring->sqes,
        [ABI(MAP_SQ_ENTRIES)] = params.sq_entries,
        [ABI(MAP_CQ_HEAD)] = params.cq_off.head,
        [ABI(MAP_CQ_TAIL)] = params.cq_off.tail,
        [ABI(MAP_CQ_OVERFLOW)] = params.cq_off.overflow,
        [ABI(MAP_CQES)] = params.cq_off.cqes,
        [ABI(MAP_CQ_ENTRIES)] = params.cq_entries,
        [ABI(MAP_SETUP_FLAGS)] = params.flags,
        [ABI(MAP_SEND_FLAGS)] = MSG_NOSIGNAL,
        [ABI(MAP_SQ_ADDRESS)] = (uintptr_t)ring->sq_map,
        [ABI(MAP_SQ_LENGTH)] = ring->sq_map_size,
        [ABI(MAP_CQ_ADDRESS)] = (uintptr_t)ring->cq_map,
        [ABI(MAP_CQ_LENGTH)] = ring->cq_map_size,
        [ABI(MAP_SQES_LENGTH)] = ring->sqes_size,
        [ABI(MAP_MSG_DONTWAIT)] = MSG_DONTWAIT
    };
    (*env)->SetLongArrayRegion(env, mapping, 0, ABI(MAPPING_LENGTH), values);
    if ((*env)->ExceptionCheck(env)) {
        destroy(ring);
        return 0;
    }
    return ptr_to_jlong(ring);

failed:
    error = errno;
    destroy(ring);
    errno = error;
    JNU_ThrowIOExceptionWithLastError(env, failure);
    return 0;
}

JNIEXPORT jint JNICALL
Java_sun_nio_ch_UringNative_enter(JNIEnv *env, jclass clazz,
                                 jint fd, jint submit, jlong wait_nanos) {
    int result = enter(fd, submit, wait_nanos);
    if (result < 0) {
        JNU_ThrowIOExceptionWithLastError(env, "io_uring_enter");
        return 0;
    }
    return result;
}

JNIEXPORT void JNICALL
Java_sun_nio_ch_UringNative_retire(JNIEnv *env, jclass clazz, jint fd) {
    int cancel_error = 0;
    if (registerSyncCancel(fd) < 0 && errno != ENOENT && errno != EALREADY &&
        errno != EINTR && errno != ETIME && errno != EAGAIN) {
        cancel_error = errno;
    }
    if (enter(fd, 0, 1000000L) < 0) {
        JNU_ThrowIOExceptionWithLastError(env, "io_uring retirement enter");
    } else if (cancel_error != 0) {
        errno = cancel_error;
        JNU_ThrowIOExceptionWithLastError(env, "io_uring retirement cancellation");
    }
}

JNIEXPORT void JNICALL
Java_sun_nio_ch_UringNative_close(JNIEnv *env, jclass clazz, jlong handle) {
    destroy(jlong_to_ptr(handle));
}

#else

JNIEXPORT jlong JNICALL
Java_sun_nio_ch_UringNative_create(JNIEnv *env, jclass clazz,
                                  jint entries, jint completions, jlongArray mapping) {
    JNU_ThrowIOException(env, "io_uring syscalls unavailable on this architecture");
    return 0;
}

#endif

JNIEXPORT void JNICALL
Java_sun_nio_ch_UringNative_signal(JNIEnv *env, jclass clazz, jint fd) {
    const uint64_t value = 1;
    ssize_t n;
    do {
        n = write(fd, &value, sizeof(value));
    } while (n < 0 && errno == EINTR);

    if (n != sizeof(value)) {
        if (n >= 0) {
            errno = EIO;
        }
        JNU_ThrowIOExceptionWithLastError(env, "io_uring eventfd write");
    }
}

JNIEXPORT void JNICALL
Java_sun_nio_ch_UringNative_init(JNIEnv *env, jclass clazz, jintArray errnos) {
    const jint values[ABI(ERRNO_LENGTH)] = {
        [ABI(AGAIN)] = -EAGAIN,
        [ABI(INTERRUPTED)] = -EINTR,
        [ABI(CANCELLED)] = -ECANCELED,
        [ABI(RESET)] = -ECONNRESET,
        [ABI(NOT_FOUND)] = -ENOENT,
        [ABI(ALREADY)] = -EALREADY,
        [ABI(BROKEN_PIPE)] = -EPIPE,
        [ABI(BAD_FD)] = -EBADF,
        [ABI(NOT_CONNECTED)] = -ENOTCONN,
        [ABI(TIMED_OUT)] = -ETIMEDOUT,
        [ABI(INVALID)] = -EINVAL,
        [ABI(NOT_SUPPORTED)] = -EOPNOTSUPP
    };
    (*env)->SetIntArrayRegion(env, errnos, 0, ABI(ERRNO_LENGTH), values);
}
