package com.github.monkeywie.proxyee.handler;

import com.github.monkeywie.proxyee.intercept.HttpProxyInterceptPipeline;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.handler.codec.DecoderResult;
import io.netty.handler.codec.http.*;
import io.netty.handler.codec.http2.HttpConversionUtil;
import io.netty.handler.codec.http.websocketx.CloseWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketFrame;
import io.netty.util.ReferenceCountUtil;

public class HttpProxyClientHandler extends ChannelInboundHandlerAdapter {

    private final Channel clientChannel;
    private final HttpProxyServerHandler serverHandler;

    public HttpProxyClientHandler(Channel clientChannel) {
        this(clientChannel, clientChannel.pipeline().get(HttpProxyServerHandler.class));
    }

    HttpProxyClientHandler(Channel clientChannel, HttpProxyServerHandler serverHandler) {
        this.clientChannel = clientChannel;
        this.serverHandler = serverHandler;
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
        //客户端channel已关闭则不转发了
        if (!clientChannel.isActive() || serverHandler == null) {
            ReferenceCountUtil.release(msg);
            ctx.close();
            return;
        }

        if (msg instanceof HttpMessage) {
            for (HttpConversionUtil.ExtensionHeaderNames name : HttpConversionUtil.ExtensionHeaderNames.values()) {
                ((HttpMessage) msg).headers().remove(name.text());
            }
        }

        // The same connection can carry multiple HTTP requests, each with its own interceptors.
        HttpProxyInterceptPipeline interceptPipeline = serverHandler.getInterceptPipeline();
        if (msg instanceof HttpResponse) {
            DecoderResult decoderResult = ((HttpResponse) msg).decoderResult();
            Throwable cause = decoderResult.cause();
            if (cause != null) {
                ReferenceCountUtil.release(msg);
                this.exceptionCaught(ctx, cause);
                return;
            }

            interceptPipeline.afterResponse(clientChannel, ctx.channel(), (HttpResponse) msg);
        } else if (msg instanceof HttpContent) {
            interceptPipeline.afterResponse(clientChannel, ctx.channel(), (HttpContent) msg);
        } else if (msg instanceof WebSocketFrame) {
            if (msg instanceof CloseWebSocketFrame) {
                try {
                    interceptPipeline.websocketResponse(clientChannel, ctx.channel(), (WebSocketFrame) msg);
                } finally {
                    interceptPipeline.websocketClose();
                }
                return;
            }

            interceptPipeline.websocketResponse(clientChannel, ctx.channel(), (WebSocketFrame) msg);
        } else {
            clientChannel.writeAndFlush(msg);
        }
    }

    @Override
    public void channelUnregistered(ChannelHandlerContext ctx) throws Exception {
        ctx.channel().close();
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) throws Exception {
        ctx.channel().close();
        clientChannel.close();

        if (serverHandler != null) {
            serverHandler.getExceptionHandle().afterCatch(clientChannel, ctx.channel(), cause);
        }
    }
}
