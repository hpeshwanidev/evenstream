rootProject.name = "evenstream"

include("common", "payment-service", "settlement-service", "notification-service", "bank-simulator", "test-support")

dependencyResolutionManagement {
    repositories {
        mavenCentral()
    }
}
