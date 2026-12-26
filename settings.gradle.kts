rootProject.name = "evenstream"

include("payment-service", "settlement-service", "notification-service", "bank-simulator", "test-support")

dependencyResolutionManagement {
    repositories {
        mavenCentral()
    }
}
