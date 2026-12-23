package com.github.monkeywie.proxyee.handler;

import io.netty.channel.*;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.websocketx.*;
import io.netty.handler.flow.FlowControlHandler;
import io.netty.util.internal.logging.InternalLogger;
import io.netty.util.internal.logging.InternalLoggerFactory;

import java.nio.channels.ClosedChannelException;
import java.util.function.Function;

public class WebsocketProxyHandler extends SimpleChannelInboundHandler<Object> {

    private final static InternalLogger log = InternalLoggerFactory.getInstance(WebsocketProxyHandler.class);

    private final WebSocketClientHandshaker handshaker;
    private final Function<String, ChannelFuture> browserUpgrade;
    private ChannelPromise handshakeFuture;

    public WebsocketProxyHandler(WebSocketClientHandshaker handshaker) {
        this(handshaker, null);
    }

    WebsocketProxyHandler(WebSocketClientHandshaker handshaker,
                          Function<String, ChannelFuture> browserUpgrade) {
        this.handshaker = handshaker;
        this.browserUpgrade = browserUpgrade;
    }

    public ChannelFuture handshakeFuture() {
        return handshakeFuture;
    }

    @Override
    public void handlerAdded(ChannelHandlerContext ctx) {
        handshakeFuture = ctx.newPromise();
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) {
        handshaker.handshake(ctx.channel()).addListener(sent -> {
            if (!sent.isSuccess()) {
                handshakeFuture.tryFailure(sent.cause());
                ctx.close();
            }
        });
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, Object msg) throws Exception {
        FullHttpResponse response = (FullHttpResponse) msg;
        if (response.headers().getAll(HttpHeaderNames.SEC_WEBSOCKET_PROTOCOL).size() > 1) {
            throw new WebSocketHandshakeException("Multiple WebSocket subprotocols selected");
        }

        handshaker.finishHandshake(ctx.channel(), response);
        if (browserUpgrade == null) {
            ctx.pipeline().remove(this);
            handshakeFuture.trySuccess();
            return;
        }

        // A server can send its first frame in the same read as the 101 response.
        // Hold those frames until the browser has its WebSocket encoder installed.
        ctx.channel().config().setAutoRead(false);
        FlowControlHandler pendingFrames = new FlowControlHandler();
        ctx.pipeline().addBefore(ctx.name(), "awaitBrowserUpgrade", pendingFrames);

        ChannelFuture upgrade = browserUpgrade.apply(handshaker.actualSubprotocol());
        upgrade.addListener((ChannelFutureListener) result -> {
            // Resume on the upstream event loop before changing its pipeline.
            ctx.executor().execute(() -> completeHandshake(ctx, result, pendingFrames));
        });
    }

    private void completeHandshake(ChannelHandlerContext ctx,
                                   ChannelFuture browserResult,
                                   FlowControlHandler pendingFrames) {
        if (handshakeFuture.isDone()) {
            return;
        }

        if (!browserResult.isSuccess()) {
            handshakeFuture.tryFailure(browserResult.cause());
            ctx.close();
            return;
        }

        ctx.pipeline().remove(this);
        log.debug("WebSocket handshake complete for {}:{} (subprotocol selected: {})",
                handshaker.uri().getHost(),
                handshaker.uri().getPort(),
                handshaker.actualSubprotocol() != null);

        handshakeFuture.trySuccess();
        ctx.pipeline().remove(pendingFrames);
        ctx.channel().config().setAutoRead(true);
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        handshakeFuture.tryFailure(cause);
        ctx.close();
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) throws Exception {
        if (!handshakeFuture.isDone()) {
            handshakeFuture.tryFailure(new ClosedChannelException());
        }
        super.channelInactive(ctx);
    }
}
