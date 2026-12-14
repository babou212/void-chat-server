package org.voidchat.common.testing

import org.testcontainers.containers.GenericContainer

/**
 * Runs [block] with [container] paused (`docker pause`): its process is frozen and its connections hang without
 * being closed, which is what an unresponsive broker or database looks like to a client. The container is
 * resumed afterwards, also when [block] throws.
 *
 * The [TestInfra] containers are shared, so a test that pauses one must not run alongside other test classes.
 * JUnit runs test classes one at a time unless parallel execution is switched on.
 */
inline fun <A> whilePaused(
    container: GenericContainer<*>,
    block: () -> A,
): A {
    container.dockerClient.pauseContainerCmd(container.containerId).exec()
    // `use` resumes it however block ends, and keeps block's failure if resuming fails too.
    return AutoCloseable { container.dockerClient.unpauseContainerCmd(container.containerId).exec() }.use { block() }
}
