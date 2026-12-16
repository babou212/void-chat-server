package org.voidchat.e2e

import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.TestInstance
import java.net.http.HttpClient

/**
 * A test class with a spine of its own, started before its first test and stopped after its last, every service with
 * [settings] on top of its own. JUnit runs test classes one at a time, so one spine runs at once, and a class may kill
 * one of its nodes without harming the others. Later tickets add their end-to-end cases as subclasses.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
abstract class SpineTest(
    settings: Map<String, String> = emptyMap(),
) {
    protected val spine: Spine = runBlocking { Spine.start(settings) }

    /** An HTTP client as the apps use, over HTTP/1.1, which is what the services speak without TLS. */
    protected val http: HttpClient = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build()

    @AfterAll
    fun stopSpine() = http.use { spine.close() }
}
