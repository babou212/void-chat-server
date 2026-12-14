plugins {
    id("voidchat.repository")
}

// build-logic is an included build, so its own tests (the convention plugin checks) only run when asked for.
tasks.named("check") {
    dependsOn(gradle.includedBuild("build-logic").task(":check"))
}
