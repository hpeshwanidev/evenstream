rootProject.name = "evenstream"

include("common", "end-to-end-tests", "load-test", "payment-service", "settlement-service", "notification-service", "bank-simulator", "test-support")

dependencyResolutionManagement {
    repositories {
        mavenCentral()
    }
}
