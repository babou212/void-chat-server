package org.voidchat.buildlogic

import org.gradle.api.DefaultTask
import org.gradle.api.GradleException
import org.gradle.api.artifacts.result.ResolvedComponentResult
import org.gradle.api.artifacts.result.ResolvedDependencyResult
import org.gradle.api.file.RegularFileProperty
import org.gradle.api.provider.Property
import org.gradle.api.tasks.Input
import org.gradle.api.tasks.OutputFile
import org.gradle.api.tasks.TaskAction

/** A component of a dependency graph: a project or a module, by its display name, group and name. */
data class GraphNode(
    val displayName: String,
    val group: String,
    val name: String,
)

/** A forbidden module and the shortest chain of components that brought it, from the project down. */
data class Brought(
    val path: List<GraphNode>,
) {
    /** The forbidden module itself. */
    val module: GraphNode get() = path.last()

    override fun toString() = "${module.displayName}, brought by ${path.joinToString(" -> ") { it.displayName }}"
}

/**
 * True for the artifacts of a servlet container: Tomcat's core, any server or servlet module of Jetty, and
 * Undertow's servlet module.
 */
fun isServletContainer(node: GraphNode): Boolean =
    (node.group == "org.apache.tomcat.embed" && node.name == "tomcat-embed-core") ||
        (node.group.isJettyGroup() && (SERVER in node.name || SERVLET in node.name)) ||
        (node.group == "io.undertow" && node.name == "undertow-servlet")

/**
 * Every component of [graph] that [isForbidden] accepts, each with the shortest path that reaches it from [root], in
 * breadth-first order. [graph] maps each component to the components it depends on. Pure, so the task only resolves
 * and reports.
 */
fun forbiddenIn(
    graph: Map<GraphNode, List<GraphNode>>,
    root: GraphNode,
    isForbidden: (GraphNode) -> Boolean,
): List<Brought> = breadthFirst(graph, listOf(listOf(root)), setOf(root), emptyList(), isForbidden)

private tailrec fun breadthFirst(
    graph: Map<GraphNode, List<GraphNode>>,
    frontier: List<List<GraphNode>>,
    seen: Set<GraphNode>,
    found: List<Brought>,
    isForbidden: (GraphNode) -> Boolean,
): List<Brought> {
    if (frontier.isEmpty()) return found
    val next =
        frontier
            .flatMap { path -> graph[path.last()].orEmpty().map { path + it } }
            .filter { it.last() !in seen }
            .distinctBy { it.last() }
    val forbidden = next.filter { isForbidden(it.last()) }.map(::Brought)
    return breadthFirst(graph, next, seen + next.map { it.last() }, found + forbidden, isForbidden)
}

private fun String.isJettyGroup(): Boolean = this == JETTY || startsWith("$JETTY.")

private const val JETTY = "org.eclipse.jetty"
private const val SERVER = "server"
private const val SERVLET = "servlet"

/**
 * Fails the build when a servlet container is on the runtime classpath it is given ([isServletContainer]). Every
 * WebFlux service runs on Netty; a servlet container that slips in (through a starter, or a library that brings
 * Tomcat) makes Spring Boot start a servlet application instead, without any compile error to say so. The message
 * names each container module and the chain of dependencies that brought it.
 */
abstract class NoServletContainerCheck : DefaultTask() {
    /** The root of the resolved runtime classpath, as `configurations.runtimeClasspath` resolves it. */
    @get:Input
    abstract val rootComponent: Property<ResolvedComponentResult>

    /** Lists what was found, one module per line; empty when the classpath is clean. */
    @get:OutputFile
    abstract val report: RegularFileProperty

    @TaskAction
    fun check() {
        val root = rootComponent.get()
        val found = forbiddenIn(graphOf(root), root.toNode(), ::isServletContainer)
        report.get().asFile.writeText(found.joinToString(separator = "\n", postfix = "\n"))
        if (found.isNotEmpty()) {
            throw GradleException(
                "A WebFlux service must not have a servlet container on its runtime classpath " +
                    "(see voidchat.spring-service.gradle.kts):\n" +
                    found.joinToString(separator = "\n") { "  $it" },
            )
        }
    }

    /**
     * Each component reachable from [root] with the components it depends on. Constraints (such as the Boot BOM's) are
     * left out: they only align versions, and would otherwise look like the shortest path to everything.
     */
    private fun graphOf(root: ResolvedComponentResult): Map<GraphNode, List<GraphNode>> = collect(listOf(root), emptyMap())

    private tailrec fun collect(
        pending: List<ResolvedComponentResult>,
        graph: Map<GraphNode, List<GraphNode>>,
    ): Map<GraphNode, List<GraphNode>> {
        val current = pending.firstOrNull() ?: return graph
        val node = current.toNode()
        if (node in graph) return collect(pending.drop(1), graph)
        val dependencies =
            current.dependencies
                .filterIsInstance<ResolvedDependencyResult>()
                .filterNot { it.isConstraint }
                .map { it.selected }
        return collect(pending.drop(1) + dependencies, graph + (node to dependencies.map { it.toNode() }))
    }

    private fun ResolvedComponentResult.toNode(): GraphNode =
        GraphNode(id.displayName, moduleVersion?.group.orEmpty(), moduleVersion?.name.orEmpty())
}
