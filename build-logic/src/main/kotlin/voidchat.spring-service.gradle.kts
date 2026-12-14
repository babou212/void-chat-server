import org.voidchat.buildlogic.catalog
import org.voidchat.buildlogic.lib

plugins {
    id("voidchat.kotlin-library")
    id("org.jetbrains.kotlin.plugin.spring")
    id("org.springframework.boot")
}

dependencies {
    implementation(project(":server:common"))
    implementation(catalog.lib("spring-boot-starter-webflux"))
    implementation(catalog.lib("spring-boot-starter-actuator"))
    implementation(catalog.lib("kotlinx-coroutines-core"))
    implementation(catalog.lib("kotlinx-coroutines-reactor"))
    implementation(catalog.lib("reactor-kotlin-extensions"))
    implementation(catalog.lib("jackson-module-kotlin"))

    testImplementation(testFixtures(project(":server:common")))
    testImplementation(catalog.lib("spring-boot-starter-test"))
    testImplementation(catalog.lib("spring-boot-starter-webflux-test"))
    testImplementation(catalog.lib("kotlinx-coroutines-test"))
}
