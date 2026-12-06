dependencies {
    api(project(":common"))
    implementation(libs.spring.boot.starter.security)
    implementation(libs.spring.boot.starter.oauth2.resource.server)
    implementation(libs.spring.boot.starter.oauth2.authorization.server)
    implementation(libs.spring.boot.starter.jdbc)
    implementation(libs.spring.boot.starter.validation)
    implementation(libs.nimbus.jose.jwt)
    testImplementation(libs.spring.boot.starter.test)
    testImplementation(libs.spring.security.test)
}
