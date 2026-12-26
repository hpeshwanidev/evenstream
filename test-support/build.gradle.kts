plugins {
    `java-library`
}

dependencies {
    api(platform(org.springframework.boot.gradle.plugin.SpringBootPlugin.BOM_COORDINATES))
    api("org.springframework.boot:spring-boot-starter-test")
    api("org.springframework.boot:spring-boot-testcontainers")
    api("org.testcontainers:testcontainers-kafka")
    api("org.testcontainers:testcontainers-postgresql")
    runtimeOnly("org.junit.platform:junit-platform-launcher")
}
