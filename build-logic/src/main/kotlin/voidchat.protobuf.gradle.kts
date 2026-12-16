import build.buf.gradle.BUF_BINARY_CONFIGURATION_NAME
import com.google.protobuf.gradle.id
import org.voidchat.buildlogic.BufBreakingTask
import org.voidchat.buildlogic.PathSystemProperty
import org.voidchat.buildlogic.catalog
import org.voidchat.buildlogic.lib
import org.voidchat.buildlogic.version

// A library of protobuf contracts: Java classes and the Kotlin DSL from src/main/proto, grpc-java's service classes and
// grpc-kotlin's coroutine stubs for every service, buf lint and format, and a breaking-change check against the main
// branch.
plugins {
    id("voidchat.kotlin-library")
    id("com.google.protobuf")
    id("build.buf")
}

dependencies {
    api(catalog.lib("protobuf-java"))
    api(catalog.lib("protobuf-kotlin"))
    // What the generated service code compiles against, and what a service needs to call or serve it.
    api(catalog.lib("grpc-protobuf"))
    api(catalog.lib("grpc-stub"))
    api(catalog.lib("grpc-kotlin-stub"))
}

protobuf {
    protoc {
        artifact = catalog.lib("protoc").get().let { "${it.module}:${it.version}" }
    }
    plugins {
        id("grpc") {
            artifact = catalog.lib("grpc-java-generator").get().let { "${it.module}:${it.version}" }
        }
        id("grpckt") {
            // grpc-kotlin's generator is a jar that protoc runs through a JVM, published under the jdk8 classifier.
            artifact = catalog.lib("grpc-kotlin-generator").get().let { "${it.module}:${it.version}:jdk8@jar" }
        }
    }
    generateProtoTasks {
        all().configureEach {
            builtins {
                id("kotlin")
            }
            plugins {
                id("grpc")
                id("grpckt")
            }
        }
    }
}

buf {
    toolVersion = catalog.version("buf-cli")
}

val protoSources = layout.projectDirectory.dir("src/main/proto")
val bufConfig = layout.projectDirectory.file("buf.yaml")
val bufExecutable = configurations.named(BUF_BINARY_CONFIGURATION_NAME)

val bufBreaking =
    tasks.register<BufBreakingTask>("bufBreakingAgainstMain") {
        group = LifecycleBasePlugin.VERIFICATION_GROUP
        description = "Fails on a breaking change to the protobuf contracts compared with main (or -Pvoidchat.buf.against)."
        val repo = layout.settingsDirectory.asFile
        val subdir =
            layout.projectDirectory.asFile
                .relativeTo(repo)
                .invariantSeparatorsPath
        val explicit = providers.gradleProperty("voidchat.buf.against")
        val mainExists =
            providers
                .exec {
                    commandLine("git", "-C", repo.path, "rev-parse", "--verify", "--quiet", "refs/heads/main")
                    isIgnoreExitValue = true
                }.result
                .map { it.exitValue == 0 }

        buf.from(bufExecutable)
        workspace = layout.projectDirectory
        config = bufConfig
        protoDir = protoSources
        repository = layout.settingsDirectory
        against = explicit.orElse(".git#branch=main,subdir=$subdir")
        // Before the first commit on main there is nothing to compare against.
        onlyIf("the main branch exists, or voidchat.buf.against is set") { explicit.isPresent || mainExists.get() }
    }

tasks.named("check") {
    dependsOn(bufBreaking)
}

// Tests can run buf on copies of the workspace, to prove the check catches what it should.
tasks.withType<Test>().configureEach {
    jvmArgumentProviders.add(PathSystemProperty("voidchat.buf", files(bufExecutable)))
    jvmArgumentProviders.add(PathSystemProperty("voidchat.protos", files(protoSources)))
    jvmArgumentProviders.add(PathSystemProperty("voidchat.bufConfig", files(bufConfig)))
}
