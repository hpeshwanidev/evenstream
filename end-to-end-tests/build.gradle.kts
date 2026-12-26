plugins {
    java
}

dependencies {
    testImplementation(project(":test-support"))
    testImplementation("org.springframework.boot:spring-boot-starter-jackson")
    testImplementation("org.postgresql:postgresql")
}

val services = listOf("payment-service", "settlement-service", "notification-service", "bank-simulator")

// The services run as real processes, so a test can kill one without warning.
tasks.test {
    services.forEach { name ->
        val jar = project(":$name").layout.buildDirectory.file("libs/$name.jar")
        dependsOn(":$name:bootJar")
        inputs.file(jar)
        systemProperty("jar.$name", jar.get().asFile.absolutePath)
    }
}
