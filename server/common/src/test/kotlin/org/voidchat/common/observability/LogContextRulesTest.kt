package org.voidchat.common.observability

import kotlin.test.Test
import kotlin.test.assertEquals

/** The user id a log line names, without a request. */
class LogContextRulesTest {
    @Test
    fun `a user's subject is logged as its id, a service's client id and no caller as nothing`() {
        assertEquals("4242", logUserIdOf("4242"))
        assertEquals(null, logUserIdOf("svc-guild"))
        assertEquals(null, logUserIdOf("007"))
        assertEquals(null, logUserIdOf(null))
    }
}
