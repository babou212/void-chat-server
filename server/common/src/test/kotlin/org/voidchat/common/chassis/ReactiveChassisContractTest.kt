package org.voidchat.common.chassis

import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.voidchat.common.testing.ChassisContract

/** The REST chassis contract, against the reactive chassis test service on a real port. */
@SpringBootTest(classes = [ChassisTestApplication::class], webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ReactiveChassisContractTest
    @Autowired
    constructor(
        @LocalServerPort port: Int,
    ) : ChassisContract() {
        override val baseUrl: String = "http://localhost:$port"
    }
