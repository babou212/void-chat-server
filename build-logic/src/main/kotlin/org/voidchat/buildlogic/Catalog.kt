package org.voidchat.buildlogic

import org.gradle.api.Project
import org.gradle.api.artifacts.MinimalExternalModuleDependency
import org.gradle.api.artifacts.VersionCatalog
import org.gradle.api.artifacts.VersionCatalogsExtension
import org.gradle.api.provider.Provider
import org.gradle.kotlin.dsl.getByType

/** The root project's `gradle/libs.versions.toml`, as seen from a precompiled script plugin. */
internal val Project.catalog: VersionCatalog
    get() = extensions.getByType<VersionCatalogsExtension>().named("libs")

/** A library from the catalog by alias; a missing alias is a mistake in the build, so it fails configuration. */
internal fun VersionCatalog.lib(alias: String): Provider<MinimalExternalModuleDependency> =
    findLibrary(alias).orElseThrow { IllegalStateException("No library '$alias' in gradle/libs.versions.toml") }

/** A version from the catalog by alias, failing configuration the same way when it is missing. */
internal fun VersionCatalog.version(alias: String): String =
    findVersion(alias)
        .map { it.requiredVersion }
        .orElseThrow { IllegalStateException("No version '$alias' in gradle/libs.versions.toml") }
