/*
 * Copyright (c) 2026, Oracle and/or its affiliates. All rights reserved.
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
 * @summary Exercise single-buffer blocking SocketChannel operations on virtual threads
 *          with and without the Linux io_uring backend
 * @requires vm.continuations & os.family == "linux"
 * @modules java.base/sun.nio.ch:+open
 *          java.base/jdk.internal.access
 *          java.base/jdk.internal.vm
 * @library /test/lib
 * @run junit/othervm -esa -Djdk.virtualThreadScheduler.useMpsc=true -Djdk.pollerMode=4
 *                   -Djdk.virtualThreadScheduler.parallelism=1 -Djdk.nio.uring.blockingSocket=false
 *                   UringSocketChannel
 * @run junit/othervm -esa -Djdk.virtualThreadScheduler.useMpsc=true -Djdk.pollerMode=4
 *                   -Djdk.virtualThreadScheduler.parallelism=1 -Djdk.nio.uring.blockingSocket=true
 *                   -Djdk.nio.uring.blockingSocket.sqEntries=4 -Djdk.nio.uring.blockingSocket.cqEntries=8
 *                   UringSocketChannel
 */

import java.io.Closeable;
import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.lang.ref.WeakReference;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.AsynchronousCloseException;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.Pipe;
import java.nio.channels.SocketChannel;
import java.util.concurrent.Callable;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

import jdk.internal.access.SharedSecrets;
import jdk.internal.vm.Continuation;
import sun.nio.ch.LocalPoller;
import jdk.test.lib.Utils;
import jdk.test.lib.util.ForceGC;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.*;

class UringSocketChannel {
    private static final long TIMEOUT_MILLIS = Utils.adjustTimeout(15_000);
    private static final byte DATA = 0x2A;
    private static final byte SENTINEL = (byte) 0x8B;
    private static RingProbe ring;

    @BeforeAll
    static void probeRing() throws Exception {
        ring = start(RingProbe::onCarrier).result();
        System.out.println(ring == null ? "Checking epoll readiness" : "Checking native carrier SQEs");
    }

    @Test
    void mixedReadinessAndCompletions() throws Exception {
        Pipe pipe = Pipe.open();
        try (var source = pipe.source(); var sink = pipe.sink();
             var selector = Selector.open(); var pair = Connection.open()) {
            source.configureBlocking(false);
            source.register(selector, SelectionKey.OP_READ);
            var reader = start(() -> pair.channel().read(ByteBuffer.allocate(1)));
            awaitPending(reader);
            var selecting = start(() -> selector.select());
            await(selecting, () -> hasFrame(selecting.thread(), "sun.nio.ch.EPollSelectorImpl", "doSelect"));
            assertEquals(1, sink.write(ByteBuffer.wrap(new byte[] { DATA })));
            assertEquals(1, selecting.result());
            writeByte(pair.peer());
            assertEquals(1, reader.result());
        }
    }

    @Test
    void pinnedSocketReadUsesSystemPoller() throws Exception {
        try (var pair = Connection.open()) {
            var reading = start(() -> {
                Continuation.pin();
                try {
                    return pair.channel().read(ByteBuffer.allocate(1));
                } finally {
                    Continuation.unpin();
                }
            });
            await(reading, () -> hasFrame(reading.thread(), "sun.nio.ch.Poller", "poll")
                    && reading.thread().getState() == Thread.State.WAITING);
            if (ring != null) {
                assertEquals(0, ring.inFlightCount());
            }
            writeByte(pair.peer());
            assertEquals(1, reading.result());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void readIntoSlice(boolean direct) throws Exception {
        ByteBuffer storage = direct ? ByteBuffer.allocateDirect(24) : ByteBuffer.allocate(24);
        try (var pair = Connection.open()) {
            SocketChannel channel = pair.channel();
            var task = start(() -> readAndCheckSlice(channel, storage));
            awaitPending(task);
            LockSupport.unpark(task.thread());
            LockSupport.unpark(task.thread());
            awaitPending(task);
            writeByte(pair.peer());
            task.result();
        }
    }

    @Test
    void confinedBuffer() throws Exception {
        try (var pair = Connection.open()) {
            SocketChannel channel = pair.channel();
            var task = start(() -> {
                try (Arena arena = Arena.ofConfined()) {
                    return readAndCheckSlice(channel, arena.allocate(24).asByteBuffer());
                }
            });
            awaitPending(task);
            writeByte(pair.peer());
            task.result();
        }
    }

    @Test
    void invalidSegmentBuffers() throws Exception {
        try (var pair = Connection.open(); Arena confined = Arena.ofConfined()) {
            ByteBuffer wrongOwner = confined.allocate(24).asByteBuffer();
            Arena shared = Arena.ofShared();
            ByteBuffer closed = shared.allocate(24).asByteBuffer();
            shared.close();

            start(() -> {
                SocketChannel channel = pair.channel();
                assertThrows(WrongThreadException.class, () -> channel.read(wrongOwner));
                assertThrows(WrongThreadException.class, () -> channel.write(wrongOwner));
                assertThrows(IllegalStateException.class, () -> channel.read(closed));
                assertThrows(IllegalStateException.class, () -> channel.write(closed));
                assertEquals(0, wrongOwner.position());
                assertEquals(0, closed.position());
                return null;
            }).result();
        }
    }

    @Test
    void zeroLengthAndReadOnly() throws Exception {
        try (var pair = Connection.open()) {
            SocketChannel channel = pair.channel();
            start(() -> {
                ByteBuffer empty = ByteBuffer.allocateDirect(5).position(5);
                assertEquals(0, channel.read(empty));
                assertEquals(0, channel.write(empty));
                assertEquals(5, empty.position());
                ByteBuffer readOnly = ByteBuffer.allocate(3).asReadOnlyBuffer();
                assertThrows(IllegalArgumentException.class, () -> channel.read(readOnly));
                assertThrows(IllegalArgumentException.class, () -> channel.read(readOnly.position(3)));
                return null;
            }).result();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void writeFromReadOnlySlice(boolean direct) throws Exception {
        ByteBuffer storage = direct ? ByteBuffer.allocateDirect(9) : ByteBuffer.allocate(9);
        storage.put(5, DATA);
        ByteBuffer source = storage.position(2).slice().asReadOnlyBuffer().position(3).limit(4);
        try (var pair = Connection.open()) {
            assertEquals(1, start(() -> pair.channel().write(source)).result());
            assertEquals(4, source.position());
            assertEquals(DATA, readBytes(pair.peer(), 1).get());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void partialWrite(boolean direct) throws Exception {
        try (var pair = Connection.open()) {
            SocketChannel channel = pair.channel();
            channel.setOption(StandardSocketOptions.SO_SNDBUF, 4096);
            int size = 512 * 1024;
            ByteBuffer source = direct ? ByteBuffer.allocateDirect(size) : ByteBuffer.allocate(size);
            int initialPosition = 7;
            source.position(initialPosition).limit(source.capacity() - 3);
            for (int i = initialPosition; i < source.limit(); i++) {
                source.put(i, (byte) i);
            }

            int remaining = source.remaining();
            int n = start(() -> channel.write(source)).result();
            assertTrue(n > 0 && n < remaining, "expected a partial write, got " + n);
            assertEquals(initialPosition + n, source.position());
            ByteBuffer received = readBytes(pair.peer(), n);
            for (int i = 0; i < n; i++) {
                assertEquals((byte) (initialPosition + i), received.get(i));
            }
        }
    }

    @Test
    void closeWhileReading() throws Exception {
        try (var pair = Connection.open()) {
            SocketChannel channel = pair.channel();
            var task = start(() -> {
                var dst = ByteBuffer.allocateDirect(10).position(3);
                assertThrowsExactly(AsynchronousCloseException.class, () -> channel.read(dst));
                assertEquals(3, dst.position());
                return null;
            });
            awaitPending(task);
            channel.close();
            task.result();
        }
    }

    @Test
    void interruptWhileReading() throws Exception {
        try (var pair = Connection.open()) {
            SocketChannel channel = pair.channel();
            var task = start(() -> {
                var dst = ByteBuffer.allocate(10).position(3);
                assertThrowsExactly(ClosedByInterruptException.class, () -> channel.read(dst));
                assertTrue(Thread.currentThread().isInterrupted());
                assertEquals(3, dst.position());
                return null;
            });
            awaitPending(task);
            task.thread().interrupt();
            task.result();
            assertFalse(channel.isOpen());
        }
    }

    @Test
    void shutdownInputWithSharedBuffer() throws Exception {
        try (Arena arena = Arena.ofShared(); var pair = Connection.open()) {
            SocketChannel channel = pair.channel();
            ByteBuffer dst = arena.allocate(16).asByteBuffer().position(3);
            dst.put(3, SENTINEL);
            var task = start(() -> channel.read(dst));
            awaitPending(task);
            if (ring != null) {
                assertThrows(IllegalStateException.class, arena::close,
                             "the shared arena is held until the original operation completes");
            }
            channel.shutdownInput();
            assertEquals(-1, task.result());
            assertTrue(channel.isOpen());
            assertEquals(3, dst.position());
            assertEquals(SENTINEL, dst.get(3));
            if (ring != null) {
                assertEquals(0, ring.inFlightCount(), "the original ring request must already be retired");
            }
            // Resource cleanup now closes the arena successfully.
        }
    }

    @Test
    void releasedCompletionsDropReferences() throws Exception {
        try (var pair = Connection.open()) {
            for (boolean shutdown : new boolean[] { false, true }) {
                var refs = readToCompletion(pair, shutdown);
                // Keep the channel open and its read lock idle during collection.
                assertTrue(ForceGC.waitFor(() -> refs.buffer().refersTo(null)
                        && refs.waiter().refersTo(null), TIMEOUT_MILLIS),
                        "completed read retained its direct buffer or virtual thread");
                assertTrue(pair.channel().isOpen());
            }
        }
    }

    private record ReadReferences(WeakReference<ByteBuffer> buffer, WeakReference<Thread> waiter) { }

    private static ReadReferences readToCompletion(Connection pair, boolean shutdown) throws Exception {
        var buffer = ByteBuffer.allocateDirect(1);
        var task = start(() -> pair.channel().read(buffer));
        awaitPending(task);
        if (shutdown) {
            pair.channel().shutdownInput();
            assertEquals(-1, task.result());
        } else {
            writeByte(pair.peer());
            assertEquals(1, task.result());
        }
        task.thread().join();
        return new ReadReferences(new WeakReference<>(buffer), new WeakReference<>(task.thread()));
    }

    @Test
    void shutdownOutputWhileWriting() throws Exception {
        try (var pair = Connection.open()) {
            SocketChannel channel = pair.channel();
            channel.setOption(StandardSocketOptions.SO_SNDBUF, 4096);
            var task = start(() -> {
                var src = ByteBuffer.allocateDirect(64 * 1024);
                assertThrows(ClosedChannelException.class, () -> {
                    for (;;) {
                        src.position(3);
                        assertTrue(channel.write(src) > 0);
                    }
                });
                assertEquals(3, src.position());
                return null;
            });
            awaitPending(task);
            channel.shutdownOutput();
            task.result();
            assertTrue(channel.isOpen());
        }
    }

    @Test
    void nonBlockingOperations() throws Exception {
        try (var pair = Connection.open()) {
            SocketChannel channel = pair.channel();
            channel.configureBlocking(false);
            start(() -> {
                assertEquals(0, channel.read(ByteBuffer.allocateDirect(2)));
                assertEquals(1, channel.write(ByteBuffer.wrap(new byte[] { DATA })));
                return null;
            }).result();
            assertEquals(DATA, readBytes(pair.peer(), 1).get());
            writeByte(pair.peer());
            start(() -> {
                ByteBuffer dst = ByteBuffer.allocateDirect(2);
                long start = System.nanoTime();
                while (channel.read(dst) == 0) {
                    assertTrue(System.nanoTime() - start < TimeUnit.MILLISECONDS.toNanos(TIMEOUT_MILLIS),
                               "non-blocking read never observed the byte");
                    Thread.sleep(5);
                }
                assertEquals(1, dst.position());
                assertEquals(DATA, dst.get(0));
                return null;
            }).result();
        }
    }

    private static Void readAndCheckSlice(SocketChannel channel, ByteBuffer storage) throws IOException {
        for (int i = 0; i < storage.capacity(); i++) {
            storage.put(i, SENTINEL);
        }
        ByteBuffer dst = storage.duplicate().position(2).slice().position(3).limit(12);
        assertEquals(1, channel.read(dst));
        assertEquals(4, dst.position());
        assertEquals(12, dst.limit());
        for (int i = 0; i < storage.capacity(); i++) {
            assertEquals(i == 5 ? DATA : SENTINEL, storage.get(i));
        }
        return null;
    }

    private static void writeByte(SocketChannel peer) throws IOException {
        assertEquals(1, peer.write(ByteBuffer.wrap(new byte[] { DATA })));
    }

    private static ByteBuffer readBytes(SocketChannel peer, int length) throws Exception {
        var task = new FutureTask<>(() -> {
            ByteBuffer dst = ByteBuffer.allocate(length);
            while (dst.hasRemaining()) {
                assertTrue(peer.read(dst) > 0);
            }
            return dst.flip();
        });
        Thread.ofPlatform().daemon().start(task);
        return task.get(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
    }

    private static void awaitPending(Task<?> task) throws Exception {
        Thread thread = task.thread();
        if (ring == null) {
            await(task, () -> hasFrame(thread, "sun.nio.ch.Poller", "poll"));
        } else {
            BooleanSupplier pending = () -> ring.hasPendingOperation(thread);
            await(task, pending);
            // Catch a transient SQE followed by EAGAIN and a readiness wait.
            Thread.sleep(50);
            await(task, pending);
        }
    }

    private static void await(Task<?> task, BooleanSupplier pending) throws Exception {
        long start = System.nanoTime();
        while (!pending.getAsBoolean()) {
            if (task.future().isDone()) {
                task.result();
                fail("I/O returned before blocking");
            }
            assertTrue(System.nanoTime() - start < TimeUnit.MILLISECONDS.toNanos(TIMEOUT_MILLIS),
                       "I/O did not enter the expected wait path: " + task.thread());
            Thread.sleep(5);
        }
    }

    private static boolean hasFrame(Thread thread, String owner, String method) {
        for (StackTraceElement frame : thread.getStackTrace()) {
            if (frame.getClassName().equals(owner) && frame.getMethodName().equals(method)) {
                return true;
            }
        }
        return false;
    }

    private record RingProbe(Object owner, Thread thread, VarHandle inFlight) {
        static RingProbe onCarrier() throws ReflectiveOperationException {
            Thread thread = SharedSecrets.getJavaLangAccess().currentCarrierThread();
            var poller = ((LocalPoller.Carrier) thread).localPoller();
            if (!poller.getClass().getSimpleName().equals("UringLocalPoller")) {
                return null;
            }
            var ownerLookup = MethodHandles.privateLookupIn(poller.getClass(), MethodHandles.lookup());
            var ringType = Class.forName("sun.nio.ch.UringRing");
            Object ring = ownerLookup.findVarHandle(poller.getClass(), "ring", ringType).get(poller);
            if (ring == null) {
                return null;  // kernel or sandbox declined io_uring
            }
            var lookup = MethodHandles.privateLookupIn(ringType, MethodHandles.lookup());
            assertEquals(4, (int) lookup.findVarHandle(ringType, "sqEntries", int.class).get(ring));
            assertEquals(8, 1 + (int) lookup.findVarHandle(ringType, "cqMask", int.class).get(ring));
            return new RingProbe(poller, thread, ownerLookup.findVarHandle(poller.getClass(), "inFlight", int.class));
        }

        boolean hasPendingOperation(Thread waiter) {
            return inFlightCount() == 1
                    && hasFrame(waiter, "sun.nio.ch.UringSocketIO", "tryIO")
                    && hasFrame(thread, "sun.nio.ch.UringRing", "enter");
        }

        int inFlightCount() {
            return (int) inFlight.getOpaque(owner);
        }
    }

    private record Task<T>(Thread thread, FutureTask<T> future) {
        T result() throws Exception {
            return future.get(TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
        }
    }

    private static <T> Task<T> start(Callable<T> action) {
        var task = new FutureTask<>(action);
        return new Task<>(Thread.startVirtualThread(task), task);
    }

    private record Connection(SocketChannel channel, SocketChannel peer) implements Closeable {
        static Connection open() throws IOException {
            try (var listener = ServerSocketChannel.open()) {
                listener.setOption(StandardSocketOptions.SO_RCVBUF, 4096);
                listener.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
                SocketChannel channel = SocketChannel.open(listener.getLocalAddress());
                try {
                    return new Connection(channel, listener.accept());
                } catch (Throwable e) {
                    channel.close();
                    throw e;
                }
            }
        }

        @Override
        public void close() throws IOException {
            try (channel; peer) { }
        }
    }
}
