import org.voidchat.buildlogic.JarNamesProperty

// edge: the public entry point. It routes each path to the service that owns it, checks tokens and applies rate
// limits, and holds no business logic: no database, no Kafka and no domain types (VOID-016, VOID-017).
plugins {
    id("voidchat.spring-service")
}

dependencies {
    // Spring Cloud's BOM aligns the gateway's own modules; Boot's BOM, from the convention plugin, decides the rest.
    implementation(platform(libs.spring.cloud.bom))
    implementation(libs.spring.cloud.starter.gateway.server.webflux)
    // The rate limits' buckets, on the state Redis (VOID-017).
    implementation(libs.lettuce.core)
}

tasks.test {
    // EdgeDependenciesTest checks what edge ships: the test classpath also has the shared fixtures' Kafka and Postgres.
    jvmArgumentProviders.add(JarNamesProperty("voidchat.edge.runtime-jars", configurations.runtimeClasspath.get()))
}
