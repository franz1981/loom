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
 * @summary Exercise virtual-thread socket streams with the io_uring backend requested
 * @requires vm.continuations & os.family == "linux"
 * @library /test/lib
 * @run junit/othervm -esa -Djdk.virtualThreadScheduler.useMpsc=true -Djdk.pollerMode=4
 *                   -Djdk.virtualThreadScheduler.parallelism=4 -Djdk.nio.uring.blockingSocket=true
 *                   -Djdk.nio.uring.blockingSocket.sqEntries=4 -Djdk.nio.uring.blockingSocket.cqEntries=8
 *                   UringSocketStreams
 */

import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.util.Arrays;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

import jdk.test.lib.thread.VThreadRunner;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class UringSocketStreams {
    @Test
    void repeatedUnparkAndPartialIO() throws Exception {
        byte[] data = new byte[512 * 1024 + 17];
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) (i ^ (i >>> 8));
        }
        try (var connection = new BlockingSocketOps.Connection();
             var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var reader = connection.socket1();
            var writer = connection.socket2();
            writer.setSendBufferSize(8192);
            try (var unparker = Executors.newSingleThreadScheduledExecutor()) {
                Future<byte[]> result = executor.submit(() -> {
                    Thread target = Thread.currentThread();
                    var wakeups = unparker.scheduleWithFixedDelay(
                            () -> LockSupport.unpark(target), 0, 100, TimeUnit.MICROSECONDS);
                    try {
                        var in = reader.getInputStream();
                        assertEquals(0, in.read(new byte[0]));
                        byte[] received = new byte[data.length];
                        int pos = 0;
                        while (pos < received.length) {
                            int n = in.read(received, pos, Math.min(777, received.length - pos));
                            assertTrue(n > 0);
                            pos += n;
                        }
                        assertEquals(-1, in.read());
                        return received;
                    } finally {
                        wakeups.cancel(false);
                        reader.close();
                    }
                });
                VThreadRunner.run(() -> {
                    writer.getOutputStream().write(new byte[0]);
                    writer.getOutputStream().write(data);
                    writer.shutdownOutput();
                });
                assertArrayEquals(data, result.get());
            }
        }
    }

    @Test
    void preInterruptedThreadCanTransferAvailableData() throws Exception {
        try (var connection = new BlockingSocketOps.Connection()) {
            var client = connection.socket1();
            var peer = connection.socket2();
            peer.getOutputStream().write(0x4a);
            var input = client.getInputStream();
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (input.available() == 0) {
                assertTrue(System.nanoTime() - until < 0);
                Thread.sleep(1);
            }
            VThreadRunner.run(() -> {
                Thread.currentThread().interrupt();
                try {
                    assertEquals(0x4a, input.read());
                    client.getOutputStream().write(0x5b);
                } finally {
                    assertTrue(Thread.interrupted());
                }
            });
            assertEquals(0x5b, peer.getInputStream().read());
            VThreadRunner.run(() -> {
                Thread.currentThread().interrupt();
                try {
                    assertThrows(SocketException.class, input::read);
                } finally {
                    assertTrue(Thread.interrupted());
                }
            });
        }
    }

    @Test
    void timeoutAndReuse() throws Exception {
        VThreadRunner.run(() -> {
            try (var first = new BlockingSocketOps.Connection();
                 var second = new BlockingSocketOps.Connection()) {
                first.socket1().setSoTimeout(20);
                for (int i = 0; i < 8; i++) {
                    assertThrows(SocketTimeoutException.class, first.socket1().getInputStream()::read);
                    second.socket1().getOutputStream().write(i);
                    assertEquals(i, second.socket2().getInputStream().read());
                    first.socket2().getOutputStream().write(100 + i);
                    first.socket1().setSoTimeout(10_000);
                    assertEquals(100 + i, first.socket1().getInputStream().read());
                    first.socket1().setSoTimeout(20);
                }
            }
        });
    }

    @Test
    void reset() throws Exception {
        VThreadRunner.run(() -> {
            try (var connection = new BlockingSocketOps.Connection()) {
                connection.socket2().setSoLinger(true, 0);
                connection.socket2().close();
                var in = connection.socket1().getInputStream();
                assertThrows(SocketException.class, in::read);
                assertThrows(SocketException.class, in::read);
            }
        });
    }

    @Test
    void mixedClose() throws Exception {
        try (var connection = new BlockingSocketOps.Connection()) {
            var socket = connection.socket1();
            socket.setSendBufferSize(8192);
            var out = socket.getOutputStream();
            var in = socket.getInputStream();
            // Keep the platform reader inside a timed native poll while closing.
            socket.setSoTimeout(120_000);
            var reader = new FutureTask<Void>(() -> {
                assertThrows(SocketException.class, in::read);
                return null;
            });
            var platform = Thread.ofPlatform().daemon().start(reader);
            while (Arrays.stream(platform.getStackTrace())
                    .noneMatch(f -> f.getClassName().equals("sun.nio.ch.Net")
                            && f.getMethodName().equals("poll"))) {
                if (reader.isDone()) {
                    reader.get();
                    fail("Platform read returned before close");
                }
                Thread.sleep(1);
            }
            var writerTask = new FutureTask<Void>(() -> {
                var buf = new byte[1024 * 1024];
                assertThrows(SocketException.class, () -> {
                    for (;;) {
                        out.write(buf);
                    }
                });
                return null;
            });
            var writer = Thread.startVirtualThread(writerTask);
            while (writer.getState() != Thread.State.WAITING) {
                if (writerTask.isDone()) {
                    writerTask.get();
                    fail("Virtual write returned before close");
                }
                Thread.sleep(1);
            }
            socket.close();
            reader.get();
            writerTask.get();
        }
    }
}
