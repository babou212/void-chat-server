package org.voidchat.buildlogic

import kotlin.test.Test
import kotlin.test.assertEquals

/** The servlet-container verdict and the search for the shortest chain that brings one, on hand-built graphs. */
class NoServletContainerRulesTest {
    private fun node(
        group: String,
        name: String,
    ) = GraphNode("$group:$name", group, name)

    private val root = GraphNode("project :server:sample", "", "sample")
    private val tomcat = node("org.apache.tomcat.embed", "tomcat-embed-core")

    @Test
    fun `Tomcat's core, Jetty's server and servlet modules and Undertow's servlet module are servlet containers`() {
        val containers =
            listOf(
                tomcat,
                node("org.eclipse.jetty", "jetty-server"),
                node("org.eclipse.jetty.ee10", "jetty-ee10-servlet"),
                node("io.undertow", "undertow-servlet"),
            )
        val others =
            listOf(
                node("org.apache.tomcat.embed", "tomcat-embed-el"),
                node("org.eclipse.jetty", "jetty-util"),
                node("io.undertow", "undertow-core"),
                node("org.eclipse.jettyx", "jetty-server"),
                node("io.netty", "netty-codec-http"),
            )

        assertEquals(containers, containers.filter(::isServletContainer))
        assertEquals(emptyList(), others.filter(::isServletContainer))
    }

    @Test
    fun `a container reached two ways is reported once, by its shortest chain`() {
        val starter = node("org.springframework.boot", "spring-boot-starter-tomcat")
        val library = node("com.example", "library")
        val middle = node("com.example", "middle")
        val graph =
            mapOf(
                root to listOf(library, starter),
                library to listOf(middle),
                middle to listOf(tomcat),
                starter to listOf(tomcat),
            )

        assertEquals(listOf(Brought(listOf(root, starter, tomcat))), forbiddenIn(graph, root, ::isServletContainer))
    }

    @Test
    fun `a cycle ends the search, and the root itself is never reported`() {
        val a = node("com.example", "a")
        val b = node("com.example", "b")
        val graph = mapOf(root to listOf(a), a to listOf(b), b to listOf(a, root))

        assertEquals(emptyList(), forbiddenIn(graph, root, ::isServletContainer))
        assertEquals(emptyList(), forbiddenIn(graph, root) { it == root })
        assertEquals(listOf(Brought(listOf(root, a, b))), forbiddenIn(graph, root) { it == b })
    }

    @Test
    fun `a clean graph has nothing to report`() {
        val netty = node("io.netty", "netty-codec-http")

        assertEquals(emptyList(), forbiddenIn(mapOf(root to listOf(netty)), root, ::isServletContainer))
    }
}
