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
 * @summary A blocking read can consume queued data below an inherited socket's receive low-water mark
 * @requires os.family == "linux"
 * @library /test/lib
 * @modules java.base/java.io:open java.base/sun.nio.ch:open
 * @run main/othervm/native -Djdk.nio.uring.blockingSocket=true UringInheritedRead
 */

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.concurrent.FutureTask;

import jdk.test.lib.Utils;
import jtreg.SkippedException;

public class UringInheritedRead {
    private static final int BYTE = 0x5a;

    private static native void setReceiveLowWater(int fd, int value) throws IOException;

    public static void main(String[] args) throws Exception {
        if (args.length != 0) {
            echo();
            return;
        }
        var enabled = Class.forName("sun.nio.ch.UringSocketIO").getDeclaredMethod("enabled");
        enabled.setAccessible(true);
        var probe = new FutureTask<Boolean>(() -> (boolean) enabled.invoke(null));
        Thread.startVirtualThread(probe);
        if (!probe.get()) {
            throw new SkippedException("io_uring blocking socket I/O is unavailable");
        }
        System.loadLibrary("InheritedChannel");
        check(false);
        check(true);
    }

    private static void check(boolean inheritListener) throws Exception {
        String[] options = { "-cp", System.getProperty("test.class.path"),
                "-Djdk.nio.uring.blockingSocket=true", "-Djdk.nio.uring.blockingSocket.pollFirst=true" };
        try (var server = ServerSocketChannel.open()) {
            setReceiveLowWater(Util.getFD(server), 8);
            server.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
            try (var client = SocketChannel.open(server.getLocalAddress())) {
                client.socket().getOutputStream().write(BYTE);
                if (inheritListener) {
                    Launcher.launchWithServerSocketChannel(UringInheritedRead.class.getName(), server, options, "echo");
                } else {
                    try (var accepted = server.accept()) {
                        Launcher.launchWithSocketChannel(UringInheritedRead.class.getName(), accepted, options, "echo");
                    }
                }
                client.socket().setSoTimeout((int) Utils.adjustTimeout(10_000));
                if (client.socket().getInputStream().read() != BYTE) {
                    throw new AssertionError("Missing reply, inheritListener=" + inheritListener);
                }
            }
        }
    }

    private static void echo() throws Exception {
        try (var inherited = System.inheritedChannel();
             var socket = inherited instanceof ServerSocketChannel server ? server.accept() : (SocketChannel) inherited) {
            var task = new FutureTask<Void>(() -> {
                var buffer = ByteBuffer.allocate(1);
                if (socket.read(buffer) != 1 || buffer.get(0) != BYTE) {
                    throw new AssertionError("Missing queued byte");
                }
                buffer.flip();
                while (buffer.hasRemaining()) {
                    socket.write(buffer);
                }
                return null;
            });
            Thread.startVirtualThread(task);
            task.get();
        }
    }
}
