plugins {
    id("voidchat.spring-service")
}

// A WebFlux service that brings a servlet container, which noServletContainer must refuse.
dependencies {
    implementation("org.springframework.boot:spring-boot-starter-tomcat")
}
