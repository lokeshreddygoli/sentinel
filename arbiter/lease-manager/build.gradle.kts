dependencies {
    api(project(":common"))
    implementation(libs.spring.boot.starter.jdbc)
    implementation(libs.spring.boot.starter.data.jpa)
    implementation(libs.spring.boot.starter.validation)
    implementation(libs.micrometer.registry.prometheus)
    implementation("com.fasterxml.jackson.core:jackson-databind")
    testImplementation(libs.spring.boot.starter.test)
}
