/*
 * Copyright (c) 2018, 2026, Oracle and/or its affiliates. All rights reserved.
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
 * @summary Checks retirement and admission of the Linux io_uring socket owner
 * @requires (os.family == "linux")
 * @modules java.base/sun.nio.ch:open
 * @library /test/lib
 * @run main/othervm -ea -Djdk.nio.uring.blockingSocket=true
 *                   -Djdk.nio.uring.blockingSocket.owners=1 UringSocketOwner failure
 * @run main/othervm -ea -Djdk.nio.uring.blockingSocket=true
 *                   -Djdk.nio.uring.blockingSocket.owners=1 UringSocketOwner shutdown
 * @run main/othervm -ea -Djdk.nio.uring.blockingSocket=true
 *                   -Djdk.nio.uring.blockingSocket.owners=1 UringSocketOwner idle-failure
 */

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.lang.reflect.Method;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import jtreg.SkippedException;

public class UringSocketOwner {
    private static final Duration WAIT = Duration.ofSeconds(15);
    private static final InetAddress LOOPBACK = InetAddress.getLoopbackAddress();

    private record Owner(Object instance, VarHandle active, Thread thread) {
        static Owner get() throws Exception {
            Class<?> service = Class.forName("sun.nio.ch.UringSocketIO$Service");
            var ownersField = service.getDeclaredField("OWNERS");
            ownersField.setAccessible(true);
            Object owner = ((Object[]) ownersField.get(null))[0];
            Class<?> type = owner.getClass();
            var lookup = MethodHandles.privateLookupIn(type, MethodHandles.lookup());
            var active = lookup.findVarHandle(type, "inFlight", int.class);
            var thread = lookup.findVarHandle(type, "thread", Thread.class);
            return new Owner(owner, active, (Thread) thread.get(owner));
        }

        void awaitPending(Thread reader) throws Exception {
            long start = System.nanoTime();
            while (System.nanoTime() - start < WAIT.toNanos()) {
                if (!reader.isAlive()) {
                    throw new AssertionError("Reader terminated before entering io_uring");
                }
                if (isPending(reader)) {
                    // The socket has no data and the owner has entered io_uring.
                    // Check again so a transient SQE followed by EAGAIN cannot pass.
                    Thread.sleep(100);
                    if (isPending(reader)) {
                        return;
                    }
                }
                Thread.sleep(5);
            }
            throw new AssertionError("No pending io_uring read");
        }

        private boolean isPending(Thread reader) {
            return (int) active.getOpaque(instance) == 1
                    && hasFrame(reader, "sun.nio.ch.UringSocketIO", "tryIO")
                    && hasFrame(thread, "sun.nio.ch.UringRing", "enter");
        }

        void stop(boolean fail) throws Exception {
            if (fail) {
                Method method = instance.getClass().getDeclaredMethod("fail", Throwable.class);
                method.setAccessible(true);
                method.invoke(instance, new IOException("injected ring failure"));
            } else {
                Method method = instance.getClass().getDeclaredMethod("stop");
                method.setAccessible(true);
                method.invoke(instance);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        // The service is available only to virtual threads using the built-in scheduler.
        var service = Class.forName("sun.nio.ch.UringSocketIO");
        var enabled = service.getDeclaredMethod("enabled");
        enabled.setAccessible(true);
        var probe = new FutureTask<Boolean>(() -> (boolean) enabled.invoke(null));
        Thread.startVirtualThread(probe);
        if (!probe.get(WAIT.toMillis(), TimeUnit.MILLISECONDS)) {
            throw new SkippedException("io_uring blocking socket service unavailable");
        }

        Owner owner = Owner.get();
        if (args[0].equals("idle-failure")) {
            stopWithOnlyWakeRead(owner);
            return;
        }
        boolean fail = args[0].equals("failure");
        try (var listener = new ServerSocket(0, 10, LOOPBACK)) {
            if (fail) {
                cancelBeforeSubmission(owner, listener);
            }
            interruptPendingRead(owner, listener);
            stopWithPendingRead(owner, listener, fail);
            readAfterStopFails(listener);
        }
    }

    private static void stopWithOnlyWakeRead(Owner owner) throws Exception {
        var ringField = owner.instance().getClass().getDeclaredField("ring");
        ringField.setAccessible(true);
        Object ring = ringField.get(owner.instance());
        var arenaField = ring.getClass().getDeclaredField("arena");
        arenaField.setAccessible(true);
        var arena = (Arena) arenaField.get(ring);

        await(() -> hasFrame(owner.thread(), "sun.nio.ch.UringNative", "enter"),
                "owner waiting for the eventfd read");
        if ((int) owner.active().getOpaque(owner.instance()) != 0) {
            throw new AssertionError("Expected an owner with no socket operations");
        }
        // Failure closes admission without sending an eventfd notification.
        owner.stop(true);
        if (!owner.thread().join(WAIT) || arena.scope().isAlive()) {
            throw new AssertionError("Owner did not retire its wake read and close");
        }
    }

    private static void cancelBeforeSubmission(Owner owner, ServerSocket listener)
            throws Exception {
        Object instance = owner.instance();
        Class<?> type = instance.getClass();
        var ownerLookup = MethodHandles.privateLookupIn(type, MethodHandles.lookup());
        Class<?> queueType = Class.forName("sun.nio.ch.ChunkedMpscRequests");
        Object queue = ownerLookup.findVarHandle(type, "requests", queueType).get(instance);
        var queueLookup = MethodHandles.privateLookupIn(queueType, MethodHandles.lookup());
        var segmentType = Class.forName("sun.nio.ch.ChunkedMpscRequests$Segment");
        var segment = queueLookup.findVarHandle(queueType, "active", segmentType).getVolatile(queue);
        var segmentLookup = MethodHandles.privateLookupIn(segmentType, MethodHandles.lookup());
        var tail = segmentLookup.findVarHandle(segmentType, "tailState", long.class);
        var nativeCancels = ownerLookup.findVarHandle(type, "nextCancelToken", long.class);
        long before = (long) nativeCancels.getOpaque(instance);

        try (var socket = connect(listener); var peer = listener.accept()) {
            if (!(boolean) invoke(instance, "beginPublish")) {
                throw new AssertionError("Owner admission closed");
            }
            var read = new FutureTask<Integer>(() -> socket.getInputStream().read());
            try {
                long ticket = (long) invoke(queue, "tryClaimSubmit");
                if (ticket < 0) {
                    throw new AssertionError("Could not create a queue publication hole");
                }
                try {
                    Thread reader = Thread.startVirtualThread(read);
                    await(() -> (long) tail.getVolatile(segment) == ticket + 2,
                            "read submission behind the publication hole");
                    // The second submit is in the same segment. Wait for its release
                    // publication before inspecting the completion retained in it.
                    Method readKind = queueType.getDeclaredMethod("kind", long.class);
                    readKind.setAccessible(true);
                    long end = System.nanoTime() + WAIT.toNanos();
                    while ((byte) readKind.invoke(queue, ticket + 1) == 0) {
                        if (System.nanoTime() - end >= 0) {
                            throw new AssertionError("Read submission was not published");
                        }
                        Thread.sleep(1);
                    }
                    Method getCompletion = queueType.getDeclaredMethod("completion", long.class);
                    getCompletion.setAccessible(true);
                    Object completion = getCompletion.invoke(queue, ticket + 1);
                    Class<?> mailbox = completion.getClass();
                    var ack = MethodHandles.privateLookupIn(mailbox, MethodHandles.lookup())
                            .findVarHandle(mailbox, "cancelAcknowledged", boolean.class);
                    reader.interrupt();
                    await(() -> (boolean) ack.getVolatile(completion),
                            "cancel acknowledged while an earlier submit is unpublished");
                } finally {
                    Method abort = queueType.getDeclaredMethod("abortSubmit", long.class);
                    abort.setAccessible(true);
                    abort.invoke(queue, ticket);
                    invoke(instance, "notifyOwner");
                }
            } finally {
                invoke(instance, "endPublish");
            }
            SocketException e = socketFailure(read);
            if (!"Closed by interrupt".equals(e.getMessage())
                    || (long) nativeCancels.getOpaque(instance) != before) {
                throw new AssertionError("Expected cancellation without a native submit", e);
            }
        }
    }

    private static void interruptPendingRead(Owner owner, ServerSocket listener) throws Exception {
        try (var socket = connect(listener); var peer = listener.accept()) {
            var interrupted = new AtomicBoolean();
            var read = new FutureTask<Integer>(() -> {
                try {
                    return socket.getInputStream().read();
                } finally {
                    interrupted.set(Thread.currentThread().isInterrupted());
                }
            });
            Thread reader = Thread.startVirtualThread(read);
            owner.awaitPending(reader);

            reader.interrupt();
            SocketException e = socketFailure(read);
            if (!socket.isClosed() || !interrupted.get()
                    || !"Closed by interrupt".equals(e.getMessage())) {
                throw new AssertionError("Interrupt did not close the socket and preserve status", e);
            }
        }
    }

    private static void stopWithPendingRead(Owner owner, ServerSocket listener, boolean fail)
            throws Exception {
        try (var socket = connect(listener); var peer = listener.accept()) {
            var read = new FutureTask<Integer>(() -> socket.getInputStream().read());
            Thread reader = Thread.startVirtualThread(read);
            owner.awaitPending(reader);

            owner.stop(fail);
            SocketException e = socketFailure(read);
            if (!e.getMessage().contains("io_uring")) {
                throw new AssertionError("Expected io_uring failure at retirement", e);
            }
            if (!owner.thread().join(WAIT)) {
                throw new AssertionError("Owner did not retire its pending read and close");
            }
        }
    }

    private static void readAfterStopFails(ServerSocket listener) throws Exception {
        try (var socket = connect(listener); var peer = listener.accept()) {
            peer.getOutputStream().write(0x5a);
            var read = new FutureTask<Integer>(() -> socket.getInputStream().read());
            Thread.startVirtualThread(read);
            if (!socketFailure(read).getMessage().contains("io_uring")) {
                throw new AssertionError("Expected stopped io_uring owner to report failure");
            }
        }
    }

    private static Socket connect(ServerSocket listener) throws IOException {
        return new Socket(LOOPBACK, listener.getLocalPort());
    }

    private static SocketException socketFailure(FutureTask<Integer> read) throws Exception {
        try {
            throw new AssertionError("Unexpected read result: "
                    + read.get(WAIT.toMillis(), TimeUnit.MILLISECONDS));
        } catch (ExecutionException e) {
            if (e.getCause() instanceof SocketException expected) {
                return expected;
            }
            throw e;
        }
    }

    private static Object invoke(Object receiver, String name) throws Exception {
        Method method = receiver.getClass().getDeclaredMethod(name);
        method.setAccessible(true);
        return method.invoke(receiver);
    }

    private static void await(BooleanSupplier condition, String description)
            throws InterruptedException {
        long start = System.nanoTime();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() - start >= WAIT.toNanos()) {
                throw new AssertionError("Timed out waiting for " + description);
            }
            Thread.sleep(5);
        }
    }

    private static boolean hasFrame(Thread thread, String type, String method) {
        for (StackTraceElement frame : thread.getStackTrace()) {
            if (frame.getClassName().equals(type) && frame.getMethodName().equals(method)) {
                return true;
            }
        }
        return false;
    }
}
