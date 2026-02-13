plugins {
    id("java")
    id("application")
}

group = "org.example"
version = "1.0-SNAPSHOT"

repositories {
    mavenCentral()
}

dependencies {
    implementation("com.fasterxml.jackson.core:jackson-databind:2.18.2")

    testImplementation(platform("org.junit:junit-bom:5.10.0"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

application {
    mainClass.set("org.example.Main")
}

tasks.test {
    useJUnitPlatform()
}

tasks.register<JavaExec>("bootRun") {
    group = "application"
    description = "Runs the app with args, compatible with ./gradlew bootRun."
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set(application.mainClass)
    standardInput = System.`in`
}