import com.diffplug.gradle.spotless.SpotlessExtension
import io.spring.gradle.dependencymanagement.dsl.DependencyManagementExtension
import org.gradle.api.plugins.JavaPluginExtension

plugins {
    alias(libs.plugins.spotless) apply false
    alias(libs.plugins.spring.boot) apply false
    alias(libs.plugins.spring.dependency.management) apply false
    alias(libs.plugins.protobuf) apply false
}

subprojects {
    if (name == "application") {
        apply(plugin = "java")
        apply(plugin = "org.springframework.boot")
    } else {
        apply(plugin = "java-library")
    }
    apply(plugin = "io.spring.dependency-management")
    apply(plugin = "com.diffplug.spotless")

    group = "com.sentinel.arbiter"
    version = "0.1.0-SNAPSHOT"

    configure<JavaPluginExtension> {
        toolchain {
            languageVersion.set(JavaLanguageVersion.of(21))
        }
    }

    repositories {
        mavenCentral()
    }

    ext["testcontainers.version"] = rootProject.libs.versions.testcontainers.get()

    configure<DependencyManagementExtension> {
        imports {
            mavenBom("org.springframework.boot:spring-boot-dependencies:${rootProject.libs.versions.spring.boot.get()}")
        }
    }

    dependencies {
        add("testImplementation", rootProject.libs.junit.jupiter)
    }

    tasks.withType<Test>().configureEach {
        if (name != "integrationTest") {
            useJUnitPlatform {
                excludeTags("integration")
            }
        }
    }

    tasks.register<Test>("integrationTest") {
        description = "Runs PostgreSQL Testcontainers and distributed integration tests."
        group = "verification"
        testClassesDirs = project.the<SourceSetContainer>()["test"].output.classesDirs
        classpath = project.the<SourceSetContainer>()["test"].runtimeClasspath
        useJUnitPlatform {
            includeTags("integration")
        }
        shouldRunAfter(tasks.named("test"))
    }

    tasks.withType<JavaCompile>().configureEach {
        options.compilerArgs.add("-parameters")
    }

    configure<SpotlessExtension> {
        java {
            googleJavaFormat()
            lineEndings = com.diffplug.spotless.LineEnding.UNIX
            target("src/**/*.java")
        }
    }
}
