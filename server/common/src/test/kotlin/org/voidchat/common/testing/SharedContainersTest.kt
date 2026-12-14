package org.voidchat.common.testing

import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.Order
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals

/**
 * A second test class, ordered after TestInfraTest (see junit-platform.properties): it must be given the containers
 * TestInfraTest was given. If TestInfraTest did not run first in this JVM (a filtered run, or test classes split
 * across forks) there is nothing to compare, and the test is skipped rather than passed.
 */
@Order(2)
class SharedContainersTest {
    @Test
    fun `gets the same containers as TestInfraTest did earlier in this run`() {
        val sightings = ContainerSightings.record(SharedContainersTest::class)

        assumeTrue(TestInfraTest::class in sightings, "TestInfraTest did not run before this class in this JVM")
        assertEquals(1, sightings.values.toSet().size, "Test classes were given different containers: $sightings")
    }
}
