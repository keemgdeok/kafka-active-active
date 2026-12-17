plugins {
    application
}

application {
    mainClass.set("io.github.keemgdeok.kafkaactiveactive.demo.DemoMain")
}

dependencies {
    implementation(project(":"))
    implementation(project(":verification"))
}

tasks.named<JavaExec>("run") {
    workingDir = rootProject.projectDir
}

tasks.register<JavaExec>("runProducerExample") {
    group = "application"
    description = "Runs the producer example with an opt-in replication role."
    mainClass.set("io.github.keemgdeok.kafkaactiveactive.demo.ProducerExample")
    classpath = sourceSets.main.get().runtimeClasspath
    standardInput = System.`in`
    workingDir = rootProject.projectDir
}

tasks.register<JavaExec>("runDualHostVerify") {
    group = "application"
    description = "Runs the dual-host external broker verification harness."
    mainClass.set("io.github.keemgdeok.kafkaactiveactive.demo.DualHostVerifyMain")
    classpath = sourceSets.main.get().runtimeClasspath
    standardInput = System.`in`
    workingDir = rootProject.projectDir
}
