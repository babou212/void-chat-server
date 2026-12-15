import org.voidchat.buildlogic.catalog
import org.voidchat.buildlogic.lib

// A library of Spring Boot auto-configuration that services pick up by depending on it (server/common).
// kotlin-spring opens the classes Spring proxies, as it does in services.
plugins {
    id("voidchat.kotlin-library")
    id("org.jetbrains.kotlin.plugin.spring")
}

dependencies {
    implementation(catalog.lib("spring-boot-autoconfigure"))
}
