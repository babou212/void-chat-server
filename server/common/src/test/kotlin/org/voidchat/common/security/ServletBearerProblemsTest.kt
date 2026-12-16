package org.voidchat.common.security

import kotlin.test.Test
import kotlin.test.assertEquals

class ServletBearerProblemsTest {
    @Test
    fun `the resource_metadata parameter is dropped, wherever it is`() {
        assertEquals(
            listOf(
                "Bearer",
                """Bearer error="invalid_token", error_description="Expired"""",
                """Bearer error="invalid_token"""",
            ),
            listOf(
                """Bearer resource_metadata="http://host/.well-known/oauth-protected-resource"""",
                """Bearer error="invalid_token", error_description="Expired", resource_metadata="http://host/x"""",
                """Bearer resource_metadata="http://host/x", error="invalid_token"""",
            ).map(::withoutResourceMetadata),
        )
    }

    @Test
    fun `a challenge without it is kept as it is`() {
        val challenges =
            listOf("Bearer", """Bearer error="insufficient_scope", error_description="The request requires higher privileges"""")

        assertEquals(challenges, challenges.map(::withoutResourceMetadata))
    }
}
