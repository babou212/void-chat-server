package org.voidchat.edge

import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.http.MediaType
import org.springframework.web.reactive.function.server.RequestPredicate
import org.springframework.web.reactive.function.server.RouterFunction
import org.springframework.web.reactive.function.server.ServerResponse
import org.springframework.web.reactive.function.server.bodyValueAndAwait
import org.springframework.web.reactive.function.server.coRouter
import org.voidchat.protocol.gateway.GatewayAddressDto

/** Where clients ask for the WebSocket gateway's address. */
const val GATEWAY_ADDRESS_PATH = "/api/v1/gateway"

/**
 * `GET /api/v1/gateway`, edge's one route of its own: the public WebSocket address from configuration, open to
 * everyone. Only on the API host: on the auth host every path is identity's. WebSocket traffic itself never passes
 * through edge.
 */
@Configuration(proxyBeanMethods = false)
class GatewayAddress {
    @Bean
    fun gatewayAddressRouter(properties: EdgeProperties): RouterFunction<ServerResponse> {
        val address = GatewayAddressDto(properties.gatewayUrl.toString())
        val onApiHost = RequestPredicate { request -> hostKindOf(request.uri().host, properties.authHost) == HostKind.API }
        return coRouter {
            GET(GATEWAY_ADDRESS_PATH, onApiHost) {
                ServerResponse.ok().contentType(MediaType.APPLICATION_JSON).bodyValueAndAwait(address)
            }
        }
    }
}
