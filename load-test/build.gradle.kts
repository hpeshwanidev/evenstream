plugins {
    application
}

dependencies {
    implementation(platform(org.springframework.boot.gradle.plugin.SpringBootPlugin.BOM_COORDINATES))
    implementation("tools.jackson.core:jackson-databind")
}

application {
    mainClass = "dev.hpeshwani.evenstream.load.LoadTest"
}
