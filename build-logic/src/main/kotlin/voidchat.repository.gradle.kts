import org.voidchat.buildlogic.ForbiddenTermsCheck

// Rules for the repository as a whole. Applied to the root project only.

plugins {
    base
}

val forbiddenTerms =
    tasks.register<ForbiddenTermsCheck>("forbiddenTerms") {
        description = "Fails if any file in the repository mentions a forbidden term."
        group = LifecycleBasePlugin.VERIFICATION_GROUP
        root = layout.projectDirectory
        sources.from(
            fileTree(layout.projectDirectory) {
                // bin/ is where Eclipse and VS Code Java compile to; it is ignored by git and rewritten while builds run.
                exclude("**/build/**", "**/bin/**", "**/.gradle/**", "**/.kotlin/**", ".git/**", ".idea/**", "**/*.jar")
            },
        )
        // Product names this codebase never refers to, in code, comments, docs or tests.
        // The brackets keep this file from matching its own pattern.
        patterns.convention(listOf("d[i]scord"))
        report = layout.buildDirectory.file("reports/forbidden-terms.txt")
    }

tasks.named("check") {
    dependsOn(forbiddenTerms)
}
