// Scenario catalog. May depend on the domain and the application's inbound ports only.
dependencies {
    api(project(":kestrel-domain"))
    api(project(":kestrel-application"))
}
