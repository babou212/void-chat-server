package org.voidchat.common.testing

import java.util.concurrent.ConcurrentHashMap
import kotlin.reflect.KClass

/**
 * Which containers each test class was given. Two classes in one Gradle run must have been given the same ones;
 * this records what they saw so the second can compare. A test observing the effect under test, hence mutable.
 */
object ContainerSightings {
    private val seen = ConcurrentHashMap<KClass<*>, List<String>>()

    /** Records the current [TestInfra] container ids for [testClass] and returns every sighting so far. */
    fun record(testClass: KClass<*>): Map<KClass<*>, List<String>> {
        seen[testClass] = listOf(TestInfra.postgres, TestInfra.kafka, TestInfra.redis).map { it.containerId }
        return seen.toMap()
    }
}
