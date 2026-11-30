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
 * @summary Verify ring sizing and socket-local receive hints across virtual-thread handoffs
 * @requires os.family == "linux"
 * @modules java.base/sun.nio.ch:open
 * @library /test/lib
 * @run main/othervm -XX:ActiveProcessorCount=8 -Djdk.virtualThreadScheduler.parallelism=2
 *      -Djdk.nio.uring.blockingSocket=true UringReceiveHint 8 256 8192 true
 * @run main/othervm -XX:ActiveProcessorCount=1 -Djdk.nio.uring.blockingSocket=true
 *      -Djdk.nio.uring.blockingSocket.sqEntries=4 -Djdk.nio.uring.blockingSocket.cqEntries=4
 *      UringReceiveHint 1 4 4 true
 * @run main/othervm -Djdk.nio.uring.blockingSocket=true -Djdk.nio.uring.blockingSocket.owners=3
 *      -Djdk.nio.uring.blockingSocket.sqEntries=8 -Djdk.nio.uring.blockingSocket.cqEntries=16
 *      -Djdk.nio.uring.blockingSocket.pollFirst=false UringReceiveHint 3 8 16 false
 */

import java.lang.invoke.MethodHandles;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import jtreg.SkippedException;

public class UringReceiveHint {
    public static void main(String[] args) throws Throwable {
        var field = Class.forName("sun.nio.ch.UringSocketIO$Service").getDeclaredField("OWNERS");
        field.setAccessible(true);
        Object[] owners = (Object[]) field.get(null);
        if (owners == null) {
            throw new SkippedException("io_uring socket backend unavailable");
        }
        check(owners.length == Integer.parseInt(args[0]), "owner count");
        for (Object owner : owners) {
            Object ring = get(owner, "ring");
            check((int) get(ring, "sqEntries") == Integer.parseInt(args[1]), "SQ size");
            check((int) get(ring, "cqMask") + 1 == Integer.parseInt(args[2]), "CQ size");
        }

        try (var listener = ServerSocketChannel.open()) {
            listener.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
            try (var client = SocketChannel.open(listener.getLocalAddress()); var peer = listener.accept()) {
                Object lock = get(client, "readLock");
                int fd = (int) get(client, "fdVal");
                Object owner = owners[Math.floorMod(fd ^ (fd >>> 16), owners.length)];
                Object ring = get(owner, "ring");
                check((boolean) get(ring, "pollFirst")
                        == (Boolean.parseBoolean(args[3]) && (boolean) get(ring, "taskrunFlag")), "initial hint");
                // One TCP write, multiple one-byte reads on different virtual threads.
                var payload = ByteBuffer.wrap(new byte[] {1, 2, 3});
                while (payload.hasRemaining()) {
                    peer.write(payload);
                }
                // Establish how much data is already queued before the first read.
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (client.socket().getInputStream().available() != 3) {
                    check(System.nanoTime() - deadline < 0, "three bytes queued");
                    Thread.sleep(1);
                }
                boolean nonempty = false;
                for (int i = 1; i <= 4; i++) {
                    if (i == 4) {
                        // The third read drained the socket. Poll-first may be used again.
                        peer.write(ByteBuffer.wrap(new byte[] {4}));
                    }
                    check(readByte(client) == i, "received byte " + i);
                    // A kernel that rejects the hint retries this receive without it.
                    boolean expectHint = (boolean) get(ring, "pollFirst") && !nonempty;
                    check((boolean) get(lock, "usedPollFirst") == expectHint,
                            "receive policy on byte " + i);
                    nonempty = (boolean) get(lock, "socketNonempty");
                    if ((boolean) get(ring, "taskrunFlag")) {
                        check(nonempty == (i < 3), "kernel receive-queue hint on byte " + i);
                    }
                    if (i == 1 && owners.length == 1) {
                        // Both sockets use this ring. The first socket still has two queued bytes.
                        try (var second = SocketChannel.open(listener.getLocalAddress());
                             var secondPeer = listener.accept()) {
                            secondPeer.write(ByteBuffer.wrap(new byte[] {7}));
                            check(readByte(second) == 7, "received byte on second socket");
                            Object secondLock = get(second, "readLock");
                            check((boolean) get(secondLock, "usedPollFirst") == (boolean) get(ring, "pollFirst"),
                                    "first receive on second socket uses its own hint");
                            check(!(boolean) get(secondLock, "socketNonempty"), "second socket drained");
                            check((boolean) get(lock, "socketNonempty") == nonempty,
                                    "second completion preserves first socket's hint");
                        }
                    }
                }
                check(!nonempty, "last byte drained the socket");
                checkRejectedHint(owner, client);
            }
        }
    }

    private static int readByte(SocketChannel channel) throws Exception {
        var result = new FutureTask<Integer>(() -> {
            var one = ByteBuffer.allocate(1);
            return channel.read(one) == 1 ? (int) one.get(0) : -1;
        });
        Thread.startVirtualThread(result);
        return result.get(10, TimeUnit.SECONDS);
    }

    private static void checkRejectedHint(Object owner, SocketChannel channel) throws Throwable {
        var service = Class.forName("sun.nio.ch.UringSocketIO");
        var endpoint = Class.forName("sun.nio.ch.UringSocketIO$Endpoint");
        var method = service.getDeclaredMethod("translate", owner.getClass(), endpoint,
                boolean.class, long.class, long.class, boolean.class);
        method.setAccessible(true);
        var translate = MethodHandles.lookup().unreflect(method).bindTo(owner).bindTo(channel);
        var retry = service.getDeclaredField("RETRY_WITHOUT_HINT");
        retry.setAccessible(true);
        long rejected = retry.getLong(null);
        check((int) translate.invoke(true, 0L, rejected, true) == 0, "interrupt before hint retry");
        try {
            translate.invoke(true, System.nanoTime() - 1, rejected, false);
            throw new AssertionError("expired read retried");
        } catch (SocketTimeoutException expected) { }
        channel.shutdownInput();
        check((int) translate.invoke(true, 0L, rejected, false) == 0, "shutdown before hint retry");
    }

    private static Object get(Object object, String name) throws ReflectiveOperationException {
        var field = object.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(object);
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }
}
