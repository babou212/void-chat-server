dependencyResolutionManagement {
    repositories {
        mavenCentral()
    }
}

rootProject.name = "fixture"

include(":lib", ":bad", ":proto", ":server:common", ":server:app", ":runner")
