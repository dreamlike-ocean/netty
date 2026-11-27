/*
 * Copyright 2026 The Netty Project
 *
 * The Netty Project licenses this file to you under the Apache License,
 * version 2.0 (the "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */
package io.netty.channel.uring;

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelOption;
import io.netty.channel.IoEvent;
import io.netty.channel.IoHandle;
import io.netty.channel.IoHandler;
import io.netty.channel.IoHandlerContext;
import io.netty.channel.IoHandlerFactory;
import io.netty.channel.IoRegistration;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.unix.Errors.NativeIoException;
import io.netty.channel.unix.IntegerUnixChannelOption;
import io.netty.util.NetUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.reflect.Field;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

public class PollInTest {

    // Linux socket options and flags from asm-generic/socket.h and linux/net_tstamp.h.
    private static final IntegerUnixChannelOption SO_TIMESTAMPING =
            new IntegerUnixChannelOption("SO_TIMESTAMPING", 1, 37);
    private static final int SOF_TIMESTAMPING_TX_SOFTWARE = 1 << 1;
    private static final int SOF_TIMESTAMPING_SOFTWARE = 1 << 4;

    @Test
    @Timeout(30)
    public void retransmissionTimeoutClosesChannelWithoutRead() throws Exception {
        assumeTrue(IoUring.isAvailable());
        CompletableFuture<Throwable> error = new CompletableFuture<>();
        MultiThreadIoEventLoopGroup group = new MultiThreadIoEventLoopGroup(1, IoUringIoHandler.newFactory());
        try (ServerSocket listener = new ServerSocket(0, 1, NetUtil.LOCALHOST4)) {
            IoUringSocketChannel client = (IoUringSocketChannel) new Bootstrap().group(group)
                    .channel(IoUringSocketChannel.class)
                    .option(ChannelOption.AUTO_READ, false)
                    .option(IoUringChannelOption.TCP_USER_TIMEOUT, 1000)
                    .handler(new ChannelInboundHandlerAdapter() {
                        @Override
                        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
                            error.complete(cause);
                        }
                    }).connect(listener.getLocalSocketAddress()).sync().channel();
            try (Socket peer = listener.accept()) {
                // Sign only the sender's packets after the handshake so the peer drops the data without an ACK.
                try {
                    client.socket.setTcpMd5Sig(peer.getLocalAddress(), new byte[] {1});
                } catch (NativeIoException e) {
                    assumeTrue(!e.getMessage().contains("Protocol not available"), e.getMessage());
                    throw e;
                }
                client.writeAndFlush(client.alloc().buffer(1).writeByte(1)).sync();
                assertInstanceOf(NativeIoException.class, error.get(10, SECONDS));
                assertTrue(client.closeFuture().await(10, SECONDS));
            } finally {
                client.close().syncUninterruptibly();
            }
        } finally {
            group.shutdownGracefully(0, 1, SECONDS).syncUninterruptibly();
        }
    }

    @Test
    @Timeout(30)
    public void txTimestampDoesNotSignalReadableDataOrHalfClosure() throws Exception {
        assumeTrue(IoUring.isAvailable());
        CompletableFuture<Integer> pollInResult = new CompletableFuture<>();
        CompletableFuture<Integer> pollRdHupResult = new CompletableFuture<>();
        IoHandlerFactory factory = executor -> new RecordingIoUringIoHandler(
                IoUringIoHandler.newFactory().newHandler(executor), event -> {
                    // AbstractIoUringChannel tags POLLIN with 1 and its separate POLLRDHUP poll with 3.
                    if (event.opcode() == Native.IORING_OP_POLL_ADD) {
                        if (event.userData() == 1) {
                            pollInResult.complete(event.res());
                        } else if (event.userData() == 3) {
                            pollRdHupResult.complete(event.res());
                        }
                    }
                });
        MultiThreadIoEventLoopGroup group = new MultiThreadIoEventLoopGroup(1, factory);
        try (ServerSocket listener = new ServerSocket(0, 1, NetUtil.LOCALHOST4)) {
            Channel client = new Bootstrap().group(group).channel(IoUringSocketChannel.class)
                    .handler(new ChannelInboundHandlerAdapter())
                    .connect(listener.getLocalSocketAddress()).sync().channel();
            try (Socket peer = listener.accept()) {
                // Leave the POLLIN request armed, but withdraw the read before the timestamp arrives.
                client.eventLoop().submit(() -> client.config().setAutoRead(false)).sync();
                // The peer stays open without sending data. Only the sender's error queue receives a TX timestamp.
                assertTrue(client.config().setOption(SO_TIMESTAMPING,
                        SOF_TIMESTAMPING_TX_SOFTWARE | SOF_TIMESTAMPING_SOFTWARE));
                client.writeAndFlush(client.alloc().buffer(1).writeByte(1)).sync();
                peer.setSoTimeout(10000);
                assertEquals(1, peer.getInputStream().read());
                int res = pollInResult.get(10, SECONDS);
                assertEquals(Native.POLLERR, res);
                assertEquals(Native.POLLERR, pollRdHupResult.get(10, SECONDS).intValue());
                client.eventLoop().submit(() -> {
                    assertFalse(booleanField(AbstractIoUringChannel.class, client, "socketHasMoreData"));
                    assertFalse(booleanField(IoUringRecvByteAllocatorHandle.class,
                            client.unsafe().recvBufAllocHandle(), "rdHupReceived"));
                    return null;
                }).sync();

                peer.shutdownOutput();
                client.read();
                assertTrue(client.closeFuture().await(10, SECONDS), "the peer's FIN was detected");
            } finally {
                client.close().syncUninterruptibly();
            }
        } finally {
            group.shutdownGracefully(0, 1, SECONDS).syncUninterruptibly();
        }
    }

    private static boolean booleanField(Class<?> type, Object target, String name) throws ReflectiveOperationException {
        Field field = type.getDeclaredField(name);
        field.setAccessible(true);
        return field.getBoolean(target);
    }

    private static final class RecordingIoUringIoHandler implements IoHandler {
        private final IoHandler delegate;
        private final Consumer<IoUringIoEvent> recorder;

        RecordingIoUringIoHandler(IoHandler delegate, Consumer<IoUringIoEvent> recorder) {
            this.delegate = delegate;
            this.recorder = recorder;
        }

        @Override
        public void initialize() {
            delegate.initialize();
        }

        @Override
        public int run(IoHandlerContext context) {
            return delegate.run(context);
        }

        @Override
        public void prepareToDestroy() {
            delegate.prepareToDestroy();
        }

        @Override
        public void destroy() {
            delegate.destroy();
        }

        @Override
        public IoRegistration register(IoHandle handle) throws Exception {
            IoUringIoHandle ioHandle = (IoUringIoHandle) handle;
            return delegate.register(new IoUringIoHandle() {
                @Override
                public void handle(IoRegistration registration, IoEvent event) {
                    ioHandle.handle(registration, event);
                    recorder.accept((IoUringIoEvent) event);
                }

                @Override
                public void registered() {
                    ioHandle.registered();
                }

                @Override
                public void unregistered() {
                    ioHandle.unregistered();
                }

                @Override
                public void close() throws Exception {
                    ioHandle.close();
                }
            });
        }

        @Override
        public void wakeup() {
            delegate.wakeup();
        }

        @Override
        public boolean isCompatible(Class<? extends IoHandle> handleType) {
            return delegate.isCompatible(handleType);
        }
    }
}
