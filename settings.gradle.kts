pluginManagement {
    includeBuild("build-logic")
    repositories {
        gradlePluginPortal()
        mavenCentral()
    }
}

plugins {
    // Downloads the JDK 25 toolchain when the machine does not have one.
    id("org.gradle.toolchains.foojay-resolver-convention") version "1.0.0"
}

dependencyResolutionManagement {
    repositoriesMode = RepositoriesMode.FAIL_ON_PROJECT_REPOS
    repositories {
        mavenCentral()
    }
}

rootProject.name = "void-chat-server"

include(
    ":shared:proto",
    ":shared:protocol",
    ":shared:protocol-mappers",
    ":server:common",
    ":server:canary",
    ":server:mvc-sample",
    ":server:edge",
    ":server:fanout",
    ":server:gateway",
    ":server:e2e",
)
