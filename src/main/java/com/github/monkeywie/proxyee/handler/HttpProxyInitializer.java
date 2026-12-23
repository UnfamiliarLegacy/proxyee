package com.github.monkeywie.proxyee.handler;

import com.github.monkeywie.proxyee.server.HttpProxyServerConfig;
import com.github.monkeywie.proxyee.util.ProtoUtil.RequestProto;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.handler.codec.http.HttpContentDecompressor;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.websocketx.WebSocketFrameAggregator;
import io.netty.handler.proxy.ProxyHandler;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslHandler;

/**
 * HTTP代理，转发解码后的HTTP报文
 */
public class HttpProxyInitializer extends ChannelInitializer {

    private final Channel clientChannel;
    private final HttpProxyServerHandler serverHandler;
    private final RequestProto requestProto;
    private final ProxyHandler proxyHandler;
    private final WebsocketProxyHandler wsHandler;

    public HttpProxyInitializer(Channel clientChannel,
                                RequestProto requestProto,
                                ProxyHandler proxyHandler,
                                WebsocketProxyHandler wsHandler) {
        // Capture the handler on the browser event loop, before registering the upstream.
        this.clientChannel = clientChannel;
        this.serverHandler = clientChannel.pipeline().get(HttpProxyServerHandler.class);
        this.requestProto = requestProto;
        this.proxyHandler = proxyHandler;
        this.wsHandler = wsHandler;
    }

    @Override
    protected void initChannel(Channel ch) throws Exception {
        if (serverHandler == null || !clientChannel.isActive()) {
            ch.close();
            return;
        }

        if (proxyHandler != null) {
            ch.pipeline().addLast(proxyHandler);
        }

        HttpProxyServerConfig serverConfig = serverHandler.getServerConfig();
        if (requestProto.getSsl()) {
            final SslContext clientSslContext = wsHandler == null
                    ? serverConfig.getClientSslCtx()
                    : serverConfig.getClientSslCtxHttp1();
            final SslHandler sslHandler = clientSslContext
                    .newHandler(ch.alloc(), requestProto.getHost(), requestProto.getPort());

            ch.pipeline().addLast("ssl", sslHandler);
            if (wsHandler == null) {
                ch.pipeline().addLast("protocol", new HttpProxyClientProtocolHandler(
                        sslHandler, true, serverConfig));
            } else {
                HttpProxyClientProtocolHandler.addHttp1Codec(ch.pipeline(), serverConfig);
            }
        } else {
            HttpProxyClientProtocolHandler.addHttp1Codec(ch.pipeline(), serverConfig);
        }

        if (this.wsHandler != null) {
            ch.pipeline().addLast("decompress", new HttpContentDecompressor());
            ch.pipeline().addLast("aggregator", new HttpObjectAggregator(1024 * 1024 * 8));
            ch.pipeline().addLast("wsCompression", WebsocketCompressionHandler.INSTANCE);
            ch.pipeline().addLast("wsAggregator",
                    new WebSocketFrameAggregator(serverConfig.getWsDecoderConfig().maxFramePayloadLength()));
            ch.pipeline().addLast("wsHandler", this.wsHandler);
        }

        ch.pipeline().addLast("proxyClientHandle", new HttpProxyClientHandler(clientChannel, serverHandler));

        // The browser may have disconnected while this pipeline was being initialized.
        if (!clientChannel.isActive()) {
            ch.close();
        }
    }
}
