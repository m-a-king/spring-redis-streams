plugins {
    `java-library`
    id("com.vanniktech.maven.publish") version "0.37.0"
}

group = "io.github.m-a-king"
version = "1.0.1"

tasks.withType<JavaCompile>().configureEach {
    options.release = 17
    options.compilerArgs.add("-parameters")
}

repositories {
    mavenCentral()
}

// The oldest supported versions, so nothing newer is used by accident. CI overrides them to test newer ones.
val springBootVersion = providers.gradleProperty("springBootVersion").getOrElse("4.1.2")

// Only for resolving versions here. Published as a platform it would decide the Spring versions of the application.
val versions: Configuration by configurations.creating {
    isCanBeConsumed = false
    isCanBeResolved = false
}
configurations.matching { it.name.endsWith("Classpath") || it.name == "annotationProcessor" }.configureEach {
    extendsFrom(versions)
}

dependencies {
    versions(platform("org.springframework.boot:spring-boot-dependencies:$springBootVersion"))

    api("org.springframework.data:spring-data-redis")
    implementation("org.springframework.boot:spring-boot-autoconfigure")
    implementation("org.slf4j:slf4j-api")
    compileOnly("org.jspecify:jspecify")
    // Only to tell whether the application's Lettuce connections are pooled. The application chooses its driver.
    compileOnly("io.lettuce:lettuce-core")
    annotationProcessor("org.springframework.boot:spring-boot-configuration-processor")

    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("org.springframework.boot:spring-boot-starter-data-redis")
    testImplementation("org.apache.commons:commons-pool2")
    testImplementation("org.testcontainers:testcontainers")
    testImplementation("org.testcontainers:testcontainers-junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.test {
    useJUnitPlatform()
}

tasks.jar {
    manifest {
        attributes("Automatic-Module-Name" to "io.github.m_a_king.redis.streams")
    }
    from("LICENSE") {
        into("META-INF")
    }
}

// The versions the library was built with, since the platform above is not published.
publishing {
    publications.withType<MavenPublication>().configureEach {
        versionMapping {
            allVariants {
                fromResolutionResult()
            }
        }
    }
}

mavenPublishing {
    publishToMavenCentral()
    signAllPublications()

    pom {
        name = "Spring Redis Streams"
        description = "Consumer-group subscriptions to Redis Streams for Spring Boot"
        inceptionYear = "2026"
        url = "https://github.com/m-a-king/spring-redis-streams"
        licenses {
            license {
                name = "Apache License, Version 2.0"
                url = "https://www.apache.org/licenses/LICENSE-2.0"
            }
        }
        developers {
            developer {
                id = "m-a-king"
                name = "m-a-king"
                url = "https://github.com/m-a-king"
            }
        }
        scm {
            url = "https://github.com/m-a-king/spring-redis-streams"
            connection = "scm:git:https://github.com/m-a-king/spring-redis-streams.git"
            developerConnection = "scm:git:ssh://git@github.com/m-a-king/spring-redis-streams.git"
        }
    }
}
