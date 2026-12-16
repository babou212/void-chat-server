package org.voidchat.mvcsample

import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.voidchat.common.testing.ChassisContract

/** The REST chassis contract, against the servlet sample on a real port: it must answer as the reactive chassis does. */
@SpringBootTest(classes = [MvcSampleApplication::class], webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ServletChassisContractTest
    @Autowired
    constructor(
        @LocalServerPort port: Int,
    ) : ChassisContract() {
        override val baseUrl: String = "http://localhost:$port"

        companion object {
            @DynamicPropertySource
            @JvmStatic
            fun infra(registry: DynamicPropertyRegistry) = registerInfra(registry)
        }
    }
