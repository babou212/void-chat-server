package org.voidchat.gateway.connection

import org.springframework.web.reactive.socket.WebSocketHandler
import org.springframework.web.reactive.socket.server.RequestUpgradeStrategy
import org.springframework.web.reactive.socket.server.support.HandshakeWebSocketService
import org.springframework.web.server.ServerWebExchange
import reactor.core.publisher.Mono

/** The framework's handshake, after [checkHandshake]: a refused handshake is answered with its status and no upgrade. */
class GatewayWebSocketService(
    upgradeStrategy: RequestUpgradeStrategy,
) : HandshakeWebSocketService(upgradeStrategy) {
    override fun handleRequest(
        exchange: ServerWebExchange,
        handler: WebSocketHandler,
    ): Mono<Void> =
        checkHandshake(exchange.request.headers).fold(
            ifLeft = { refusal ->
                exchange.response.setStatusCode(refusal.status)
                exchange.response.setComplete()
            },
            ifRight = { super.handleRequest(exchange, handler) },
        )
}
