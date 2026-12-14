import org.jetbrains.kotlin.gradle.dsl.JvmTarget
import org.voidchat.buildlogic.catalog
import org.voidchat.buildlogic.lib

plugins {
    `java-library`
    id("org.jetbrains.kotlin.jvm")
    id("org.jlleitschuh.gradle.ktlint")
}

group = "org.voidchat"

kotlin {
    jvmToolchain(25)
    compilerOptions {
        jvmTarget = JvmTarget.JVM_25
        freeCompilerArgs.addAll(
            // Libraries still annotated with JSR-305 get strict nullability. Spring 7's JSpecify annotations are
            // enforced by Kotlin 2 without a flag.
            "-Xjsr305=strict",
        )
    }
}

// The Boot BOM only aligns versions; it ships no code. It is `implementation`, so each module resolves the same
// versions without imposing Spring's choices on whatever depends on it. Coroutines are not here: shared/* modules
// are pure code, and VOID-034 allows shared/permissions nothing beyond the standard library and Arrow. Services
// get coroutines from voidchat.spring-service, server/common declares them itself.
val bom = dependencies.platform(catalog.lib("spring-boot-bom"))

dependencies {
    implementation(bom)
    api(catalog.lib("arrow-core"))

    testImplementation(catalog.lib("kotlin-test"))
    testImplementation(catalog.lib("junit-jupiter"))
    testRuntimeOnly(catalog.lib("junit-platform-launcher"))
}

// Test fixtures do not inherit from main's configurations, so they get the BOM and Arrow themselves.
plugins.withId("java-test-fixtures") {
    dependencies {
        "testFixturesImplementation"(bom)
        "testFixturesApi"(catalog.lib("arrow-core"))
    }
}

tasks.withType<Test>().configureEach {
    useJUnitPlatform()
    testLogging {
        events("failed", "skipped")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    }
}

ktlint {
    filter {
        // Generated sources (protobuf, Spring AOT) are not ours to format. Compared by directory rather than by a
        // "/build/" substring, so a checkout that itself sits under a build directory is still linted.
        val buildDir = layout.buildDirectory.get().asFile
        exclude { it.file.startsWith(buildDir) }
    }
}
