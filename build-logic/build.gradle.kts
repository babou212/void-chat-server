plugins {
    `kotlin-dsl`
    alias(libs.plugins.ktlint)
}

dependencies {
    implementation(plugin(libs.plugins.kotlin.jvm))
    implementation(plugin(libs.plugins.kotlin.spring))
    implementation(plugin(libs.plugins.kotlin.serialization))
    implementation(plugin(libs.plugins.spring.boot))
    implementation(plugin(libs.plugins.ktlint))
    implementation(plugin(libs.plugins.protobuf))
    implementation(plugin(libs.plugins.buf))
}

// kotlin-dsl generates accessors and plugin classes under build/; only lint what is written by hand.
ktlint {
    filter {
        val buildDir = layout.buildDirectory.get().asFile
        exclude { it.file.startsWith(buildDir) }
    }
}

// The main source set's format task ignores that filter for kotlin-dsl's generated sources and would rewrite them,
// so it is off: the check still fails on a violation in the plugins, which are then fixed by hand.
tasks.named("ktlintMainSourceSetFormat") {
    enabled = false
}

/** A plugin alias from the catalog as the Maven coordinates of its marker artifact. */
fun plugin(alias: Provider<PluginDependency>): Provider<String> = alias.map { "${it.pluginId}:${it.pluginId}.gradle.plugin:${it.version}" }

// Unit tests of the plugins' pure rules, such as the servlet-container verdict, without a Gradle build.
dependencies {
    testImplementation(platform(libs.spring.boot.bom))
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.kotlin.test)
    testRuntimeOnly(libs.junit.platform.launcher)
}

tasks.test {
    useJUnitPlatform()
}

// Functional tests: real Gradle builds of a small fixture project that applies the convention plugins.
val functionalTest: SourceSet = sourceSets.create("functionalTest")

gradlePlugin {
    testSourceSets(functionalTest)
}

dependencies {
    "functionalTestImplementation"(gradleTestKit())
    "functionalTestImplementation"(platform(libs.spring.boot.bom))
    "functionalTestImplementation"(libs.junit.jupiter)
    "functionalTestImplementation"(libs.kotlin.test)
    "functionalTestRuntimeOnly"(libs.junit.platform.launcher)
}

val functionalTestTask =
    tasks.register<Test>("functionalTest") {
        description = "Builds a fixture project with the convention plugins applied."
        group = LifecycleBasePlugin.VERIFICATION_GROUP
        testClassesDirs = functionalTest.output.classesDirs
        classpath = functionalTest.runtimeClasspath
        useJUnitPlatform()
        // The fixture builds run on this JVM, so it must be the JDK the conventions ask for.
        javaLauncher = javaToolchains.launcherFor { languageVersion = JavaLanguageVersion.of(25) }
        val catalog = layout.projectDirectory.file("../gradle/libs.versions.toml")
        val fixture = layout.projectDirectory.dir("src/functionalTest/fixture")
        inputs.file(catalog).withPathSensitivity(PathSensitivity.RELATIVE)
        inputs.dir(fixture).withPathSensitivity(PathSensitivity.RELATIVE)
        systemProperty("voidchat.catalog", catalog.asFile.path)
        systemProperty("voidchat.fixture", fixture.asFile.path)
    }

tasks.check {
    dependsOn(functionalTestTask)
}
