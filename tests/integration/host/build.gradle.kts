import org.gradle.api.tasks.testing.logging.TestExceptionFormat.*
import org.gradle.api.tasks.testing.logging.TestLogEvent.*

plugins {
    id("java")
}

group = "software.amazon.python.integration.tests"
version = "1.0-SNAPSHOT"

repositories {
    mavenCentral()
}

dependencies {
    testImplementation("org.checkerframework:checker-qual:3.49.0")
    testImplementation("org.junit.platform:junit-platform-commons:1.11.4")
    testImplementation("org.junit.platform:junit-platform-engine:1.11.4")
    testImplementation("org.junit.platform:junit-platform-launcher:1.11.4")
    testImplementation("org.junit.platform:junit-platform-suite-engine:1.11.4")
    testImplementation("org.junit.jupiter:junit-jupiter-api:5.11.4")
    testImplementation("org.junit.jupiter:junit-jupiter-params:5.11.4")
    testRuntimeOnly("org.junit.jupiter:junit-jupiter-engine")

    testImplementation("org.apache.commons:commons-dbcp2:2.12.0")
    testImplementation("org.postgresql:postgresql:42.7.5")
    testImplementation("com.mysql:mysql-connector-j:9.1.0")
    testImplementation("software.amazon.awssdk:rds:2.30.10")
    testImplementation("software.amazon.awssdk:ec2:2.30.10")
    testImplementation("software.amazon.awssdk:secretsmanager:2.30.10")
    testImplementation("software.amazon.awssdk:kms:2.30.10")
    testImplementation("software.amazon.awssdk:iam:2.30.10")
    testImplementation("software.amazon.awssdk:sts:2.30.10")
    // Note: all org.testcontainers dependencies should have the same version
    testImplementation("org.testcontainers:testcontainers:2.0.3")
    testImplementation("org.testcontainers:testcontainers-mysql:2.0.3")
    testImplementation("org.testcontainers:testcontainers-postgresql:2.0.3")
    testImplementation("org.testcontainers:testcontainers-toxiproxy:2.0.3")
    testImplementation("org.testcontainers:testcontainers-junit-jupiter:2.0.3")
    testImplementation("org.apache.poi:poi-ooxml:5.3.0")
    testImplementation("org.slf4j:slf4j-simple:2.0.16")
    testImplementation("com.fasterxml.jackson.core:jackson-databind:2.18.2")
}

tasks.test {
    filter.excludeTestsMatching("integration.*")
}

val usingEcrImages = System.getenv("TEST_CONTAINER_REGISTRY")?.trim().equals("ecr", ignoreCase = true)

tasks.withType<Test> {
    useJUnitPlatform()
    outputs.upToDateWhen { false }
    testLogging {
        events(PASSED, FAILED, SKIPPED)
        showStandardStreams = true
        exceptionFormat = FULL
        showExceptions = true
        showCauses = true
        showStackTraces = true
    }

    reports.junitXml.required.set(true)
    reports.html.required.set(false)

    systemProperty("java.util.logging.config.file", "${project.buildDir}/resources/test/logging-test.properties")

    // Forward CLI -D system properties whose names start with "exclude-" to the
    // forked Test task JVM. Without this, `gradle ... -Dexclude-python-3-11=true`
    // sets the property only on the gradle process; TestEnvironmentConfiguration
    // reads them inside the Test JVM and would see the defaults.
    System.getProperties().forEach { k, v ->
        val key = k.toString()
        if (key.startsWith("exclude-")) {
            systemProperty(key, v.toString())
        }
    }

    // Ryuk has no ECR Public image, and the Testcontainers startup check pulls alpine from Docker Hub,
    // so both would still hit the Docker Hub pull limit that the ECR images avoid.
    if (usingEcrImages) {
        if (System.getenv("TESTCONTAINERS_RYUK_DISABLED") == null) environment("TESTCONTAINERS_RYUK_DISABLED", "true")
        if (System.getenv("TESTCONTAINERS_CHECKS_DISABLE") == null) environment("TESTCONTAINERS_CHECKS_DISABLE", "true")
    }
}

tasks.register<Test>("test-python-3.11-mysql") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-python-3-10", "true")
        systemProperty("exclude-python-3-12", "true")
        systemProperty("exclude-python-3-13", "true")
        systemProperty("exclude-python-3-14", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-traces-telemetry", "true")
        systemProperty("exclude-metrics-telemetry", "true")
        systemProperty("exclude-pg-driver", "true")
        systemProperty("exclude-pg-engine", "true")
    }
}

tasks.register<Test>("test-python-3.11-pg") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-python-3-10", "true")
        systemProperty("exclude-python-3-12", "true")
        systemProperty("exclude-python-3-13", "true")
        systemProperty("exclude-python-3-14", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-mysql-driver", "true")
        systemProperty("exclude-mysql-engine", "true")
        systemProperty("exclude-mariadb-driver", "true")
        systemProperty("exclude-mariadb-engine", "true")
    }
}

tasks.register<Test>("test-python-3.12-mysql") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-python-3-10", "true")
        systemProperty("exclude-python-3-11", "true")
        systemProperty("exclude-python-3-13", "true")
        systemProperty("exclude-python-3-14", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-traces-telemetry", "true")
        systemProperty("exclude-metrics-telemetry", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-pg-driver", "true")
        systemProperty("exclude-pg-engine", "true")
    }
}

tasks.register<Test>("test-python-3.12-pg") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-python-3-10", "true")
        systemProperty("exclude-python-3-11", "true")
        systemProperty("exclude-python-3-13", "true")
        systemProperty("exclude-python-3-14", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-mysql-driver", "true")
        systemProperty("exclude-mysql-engine", "true")
        systemProperty("exclude-mariadb-driver", "true")
        systemProperty("exclude-mariadb-engine", "true")
    }
}

tasks.register<Test>("test-python-3.13-mysql") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-python-3-10", "true")
        systemProperty("exclude-python-3-11", "true")
        systemProperty("exclude-python-3-12", "true")
        systemProperty("exclude-python-3-14", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-traces-telemetry", "true")
        systemProperty("exclude-metrics-telemetry", "true")
        systemProperty("exclude-pg-driver", "true")
        systemProperty("exclude-pg-engine", "true")
    }
}

tasks.register<Test>("test-python-3.13-pg") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-python-3-10", "true")
        systemProperty("exclude-python-3-11", "true")
        systemProperty("exclude-python-3-12", "true")
        systemProperty("exclude-python-3-14", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-mysql-driver", "true")
        systemProperty("exclude-mysql-engine", "true")
        systemProperty("exclude-mariadb-driver", "true")
        systemProperty("exclude-mariadb-engine", "true")
    }
}

tasks.register<Test>("test-python-3.14-mysql") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-python-3-10", "true")
        systemProperty("exclude-python-3-11", "true")
        systemProperty("exclude-python-3-12", "true")
        systemProperty("exclude-python-3-13", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-traces-telemetry", "true")
        systemProperty("exclude-metrics-telemetry", "true")
        systemProperty("exclude-pg-driver", "true")
        systemProperty("exclude-pg-engine", "true")
    }
}

tasks.register<Test>("test-python-3.14-pg") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-python-3-10", "true")
        systemProperty("exclude-python-3-11", "true")
        systemProperty("exclude-python-3-12", "true")
        systemProperty("exclude-python-3-13", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-mysql-driver", "true")
        systemProperty("exclude-mysql-engine", "true")
        systemProperty("exclude-mariadb-driver", "true")
        systemProperty("exclude-mariadb-engine", "true")
    }
}

tasks.register<Test>("test-python-3.10-mysql") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-python-3-11", "true")
        systemProperty("exclude-python-3-12", "true")
        systemProperty("exclude-python-3-13", "true")
        systemProperty("exclude-python-3-14", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-traces-telemetry", "true")
        systemProperty("exclude-metrics-telemetry", "true")
        systemProperty("exclude-pg-driver", "true")
        systemProperty("exclude-pg-engine", "true")
    }
}

tasks.register<Test>("test-python-3.10-pg") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-python-3-11", "true")
        systemProperty("exclude-python-3-12", "true")
        systemProperty("exclude-python-3-13", "true")
        systemProperty("exclude-python-3-14", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-mysql-driver", "true")
        systemProperty("exclude-mysql-engine", "true")
        systemProperty("exclude-mariadb-driver", "true")
        systemProperty("exclude-mariadb-engine", "true")
    }
}

tasks.register<Test>("test-docker") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("exclude-aurora", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-performance", "true")
    }
}

tasks.register<Test>("test-aurora") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-performance", "true")
    }
}

tasks.register<Test>("test-pg-aurora") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-mysql-driver", "true")
        systemProperty("exclude-mysql-engine", "true")
        systemProperty("exclude-mariadb-driver", "true")
        systemProperty("exclude-mariadb-engine", "true")
        systemProperty("exclude-async-drivers", "true")
    }
}

tasks.register<Test>("test-mysql-aurora") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-pg-driver", "true")
        systemProperty("exclude-pg-engine", "true")
        systemProperty("exclude-async-drivers", "true")
    }
}

tasks.register<Test>("test-multi-az") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-aurora", "true")
        systemProperty("exclude-bg", "true")
    }
}

tasks.register<Test>("test-pg-multi-az") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-aurora", "true")
        systemProperty("exclude-mysql-driver", "true")
        systemProperty("exclude-mysql-engine", "true")
        systemProperty("exclude-mariadb-driver", "true")
        systemProperty("exclude-mariadb-engine", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-async-drivers", "true")
    }
}

tasks.register<Test>("test-mysql-multi-az") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-aurora", "true")
        systemProperty("exclude-pg-driver", "true")
        systemProperty("exclude-pg-engine", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-async-drivers", "true")
    }
}

tasks.register<Test>("test-pg-aurora-async") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-mysql-driver", "true")
        systemProperty("exclude-mysql-engine", "true")
        systemProperty("exclude-mariadb-driver", "true")
        systemProperty("exclude-mariadb-engine", "true")
        systemProperty("exclude-sync-drivers", "true")
    }
}

tasks.register<Test>("test-mysql-aurora-async") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-pg-driver", "true")
        systemProperty("exclude-pg-engine", "true")
        systemProperty("exclude-sync-drivers", "true")
    }
}

tasks.register<Test>("test-pg-multi-az-async") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-aurora", "true")
        systemProperty("exclude-mysql-driver", "true")
        systemProperty("exclude-mysql-engine", "true")
        systemProperty("exclude-mariadb-driver", "true")
        systemProperty("exclude-mariadb-engine", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-sync-drivers", "true")
    }
}

tasks.register<Test>("test-mysql-multi-az-async") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-aurora", "true")
        systemProperty("exclude-pg-driver", "true")
        systemProperty("exclude-pg-engine", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-sync-drivers", "true")
    }
}

tasks.register<Test>("test-autoscaling") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-autoscaling", "true")
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-mysql-driver", "true")
        systemProperty("exclude-mysql-engine", "true")
        systemProperty("exclude-bg", "true")
    }
}

tasks.register<Test>("test-kms-encryption-docker") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-kms-encryption", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-async-drivers", "true")
        systemProperty("exclude-traces-telemetry", "true")
        systemProperty("exclude-metrics-telemetry", "true")
        systemProperty("exclude-python-3-10", "true")
        systemProperty("exclude-python-3-11", "true")
        systemProperty("exclude-python-3-13", "true")
        systemProperty("exclude-python-3-14", "true")
        systemProperty("exclude-aurora", "true")
        systemProperty("exclude-secrets-manager", "true")
    }
}

tasks.register<Test>("test-kms-encryption-docker-kms") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-kms-encryption", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-async-drivers", "true")
        systemProperty("exclude-traces-telemetry", "true")
        systemProperty("exclude-metrics-telemetry", "true")
        systemProperty("exclude-python-3-10", "true")
        systemProperty("exclude-python-3-11", "true")
        systemProperty("exclude-python-3-13", "true")
        systemProperty("exclude-python-3-14", "true")
        systemProperty("exclude-aurora", "true")
        systemProperty("exclude-secrets-manager", "true")
        systemProperty("exclude-kms-localstack", "true")
    }
}

tasks.register<Test>("test-kms-encryption-aurora") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-kms-encryption", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-async-drivers", "true")
        systemProperty("exclude-traces-telemetry", "true")
        systemProperty("exclude-metrics-telemetry", "true")
        systemProperty("exclude-python-3-10", "true")
        systemProperty("exclude-python-3-11", "true")
        systemProperty("exclude-python-3-13", "true")
        systemProperty("exclude-python-3-14", "true")
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-kms-localstack", "true")
        systemProperty("exclude-instances-1", "true")
        systemProperty("exclude-instances-3", "true")
        systemProperty("exclude-instances-5", "true")
    }
}

tasks.register<Test>("test-pg-aurora-performance") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-iam", "true")
        systemProperty("exclude-secrets-manager", "true")
        systemProperty("exclude-mysql-driver", "true")
        systemProperty("exclude-mysql-engine", "true")
        systemProperty("exclude-mariadb-driver", "true")
        systemProperty("exclude-mariadb-engine", "true")
    }
}

tasks.register<Test>("test-mysql-aurora-performance") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-iam", "true")
        systemProperty("exclude-secrets-manager", "true")
        systemProperty("exclude-pg-driver", "true")
        systemProperty("exclude-pg-engine", "true")
    }
}

tasks.register<Test>("test-bgd-mysql-instance") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-pg-driver", "true")
        systemProperty("exclude-pg-engine", "true")
        systemProperty("exclude-aurora", "true")
        systemProperty("exclude-failover", "true")
        systemProperty("exclude-secrets-manager", "true")
        systemProperty("exclude-instances-2", "true")
        systemProperty("exclude-instances-3", "true")
        systemProperty("exclude-instances-5", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("test-bg-only", "true")
    }
}

tasks.register<Test>("test-bgd-mysql-aurora") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-pg-driver", "true")
        systemProperty("exclude-pg-engine", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-failover", "true")
        systemProperty("exclude-secrets-manager", "true")
        systemProperty("exclude-instances-1", "true")
        systemProperty("exclude-instances-3", "true")
        systemProperty("exclude-instances-5", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("test-bg-only", "true")

    }
}

tasks.register<Test>("test-bgd-pg-instance") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-mysql-driver", "true")
        systemProperty("exclude-mysql-engine", "true")
        systemProperty("exclude-aurora", "true")
        systemProperty("exclude-failover", "true")
        systemProperty("exclude-secrets-manager", "true")
        systemProperty("exclude-instances-2", "true")
        systemProperty("exclude-instances-3", "true")
        systemProperty("exclude-instances-5", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("test-bg-only", "true")
    }
}

tasks.register<Test>("test-bgd-pg-aurora") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-mysql-driver", "true")
        systemProperty("exclude-mysql-engine", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-failover", "true")
        systemProperty("exclude-secrets-manager", "true")
        systemProperty("exclude-instances-1", "true")
        systemProperty("exclude-instances-3", "true")
        systemProperty("exclude-instances-5", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("test-bg-only", "true")

    }
}

// One environment and one Blue/Green deployment each: a deployment switches over once.

tasks.register<Test>("test-bgd-mysql-aurora-sync") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    environment("FILTER", "test_switchover and not test_switchover_async")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-pg-driver", "true")
        systemProperty("exclude-pg-engine", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-failover", "true")
        systemProperty("exclude-secrets-manager", "true")
        systemProperty("exclude-instances-1", "true")
        systemProperty("exclude-instances-3", "true")
        systemProperty("exclude-instances-5", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-python-3-10", "true")
        systemProperty("exclude-python-3-11", "true")
        systemProperty("exclude-python-3-13", "true")
        systemProperty("exclude-python-3-14", "true")
        systemProperty("exclude-traces-telemetry", "true")
        systemProperty("exclude-metrics-telemetry", "true")
        systemProperty("exclude-async-drivers", "true")
        systemProperty("test-bg-only", "true")
    }
}

tasks.register<Test>("test-bgd-mysql-aurora-async") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    environment("FILTER", "test_switchover_async")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-pg-driver", "true")
        systemProperty("exclude-pg-engine", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-failover", "true")
        systemProperty("exclude-secrets-manager", "true")
        systemProperty("exclude-instances-1", "true")
        systemProperty("exclude-instances-3", "true")
        systemProperty("exclude-instances-5", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-python-3-10", "true")
        systemProperty("exclude-python-3-11", "true")
        systemProperty("exclude-python-3-13", "true")
        systemProperty("exclude-python-3-14", "true")
        systemProperty("exclude-traces-telemetry", "true")
        systemProperty("exclude-metrics-telemetry", "true")
        systemProperty("exclude-sync-drivers", "true")
        systemProperty("test-bg-only", "true")
    }
}

tasks.register<Test>("test-bgd-pg-aurora-sync") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    environment("FILTER", "test_switchover and not test_switchover_async")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-mysql-driver", "true")
        systemProperty("exclude-mysql-engine", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-failover", "true")
        systemProperty("exclude-secrets-manager", "true")
        systemProperty("exclude-instances-1", "true")
        systemProperty("exclude-instances-3", "true")
        systemProperty("exclude-instances-5", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-python-3-10", "true")
        systemProperty("exclude-python-3-11", "true")
        systemProperty("exclude-python-3-13", "true")
        systemProperty("exclude-python-3-14", "true")
        systemProperty("exclude-async-drivers", "true")
        systemProperty("test-bg-only", "true")
    }
}

tasks.register<Test>("test-bgd-pg-aurora-async") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    environment("FILTER", "test_switchover_async")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-mysql-driver", "true")
        systemProperty("exclude-mysql-engine", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-failover", "true")
        systemProperty("exclude-secrets-manager", "true")
        systemProperty("exclude-instances-1", "true")
        systemProperty("exclude-instances-3", "true")
        systemProperty("exclude-instances-5", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-python-3-10", "true")
        systemProperty("exclude-python-3-11", "true")
        systemProperty("exclude-python-3-13", "true")
        systemProperty("exclude-python-3-14", "true")
        systemProperty("exclude-sync-drivers", "true")
        systemProperty("test-bg-only", "true")
    }
}

// Debug

tasks.register<Test>("debug-all-environments") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.debugTests")
    doFirst {
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-bg", "true")
    }
}

tasks.register<Test>("debug-docker") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.debugTests")
    doFirst {
        systemProperty("exclude-aurora", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-performance", "true")
    }
}

tasks.register<Test>("debug-aurora") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.debugTests")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-performance", "true")
    }
}

tasks.register<Test>("debug-pg-aurora") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.debugTests")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-mysql-driver", "true")
        systemProperty("exclude-mysql-engine", "true")
    }
}

tasks.register<Test>("debug-mysql-aurora") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.debugTests")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-pg-driver", "true")
        systemProperty("exclude-pg-engine", "true")
    }
}

tasks.register<Test>("debug-autoscaling") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.debugTests")
    doFirst {
        systemProperty("test-autoscaling", "true")
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-mysql-driver", "true")
        systemProperty("exclude-mysql-engine", "true")
    }
}

tasks.register<Test>("debug-pg-aurora-performance") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.debugTests")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-iam", "true")
        systemProperty("exclude-secrets-manager", "true")
        systemProperty("exclude-mysql-driver", "true")
        systemProperty("exclude-mysql-engine", "true")
        systemProperty("exclude-mariadb-driver", "true")
        systemProperty("exclude-mariadb-engine", "true")
    }
}

tasks.register<Test>("debug-mysql-aurora-performance") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.debugTests")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-bg", "true")
        systemProperty("exclude-iam", "true")
        systemProperty("exclude-secrets-manager", "true")
        systemProperty("exclude-pg-driver", "true")
        systemProperty("exclude-pg-engine", "true")
    }
}

tasks.register<Test>("debug-multi-az") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.debugTests")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-aurora", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-bg", "true")
    }
}

tasks.register<Test>("debug-pg-multi-az") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.debugTests")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-aurora", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-mysql-driver", "true")
        systemProperty("exclude-mysql-engine", "true")
        systemProperty("exclude-bg", "true")
    }
}

tasks.register<Test>("debug-mysql-multi-az") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.debugTests")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-aurora", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-pg-driver", "true")
        systemProperty("exclude-pg-engine", "true")
        systemProperty("exclude-bg", "true")
    }
}

tasks.register<Test>("debug-bgd-pg-aurora") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.debugTests")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-mysql-driver", "true")
        systemProperty("exclude-mysql-engine", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-failover", "true")
        systemProperty("exclude-secrets-manager", "true")
        systemProperty("exclude-instances-1", "true")
        systemProperty("exclude-instances-3", "true")
        systemProperty("exclude-instances-5", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("test-bg-only", "true")
    }
}

tasks.register<Test>("debug-bgd-mysql-aurora") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.debugTests")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-pg-driver", "true")
        systemProperty("exclude-pg-engine", "true")
        systemProperty("exclude-multi-az-instance", "true")
        systemProperty("exclude-failover", "true")
        systemProperty("exclude-secrets-manager", "true")
        systemProperty("exclude-instances-1", "true")
        systemProperty("exclude-instances-3", "true")
        systemProperty("exclude-instances-5", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("test-bg-only", "true")
    }
}

tasks.register<Test>("debug-bgd-mysql-instance") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.debugTests")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-pg-driver", "true")
        systemProperty("exclude-pg-engine", "true")
        systemProperty("exclude-aurora", "true")
        systemProperty("exclude-failover", "true")
        systemProperty("exclude-secrets-manager", "true")
        systemProperty("exclude-instances-2", "true")
        systemProperty("exclude-instances-3", "true")
        systemProperty("exclude-instances-5", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("test-bg-only", "true")
    }
}

tasks.register<Test>("debug-bgd-pg-instance") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.debugTests")
    doFirst {
        systemProperty("exclude-docker", "true")
        systemProperty("exclude-performance", "true")
        systemProperty("exclude-mysql-driver", "true")
        systemProperty("exclude-mysql-engine", "true")
        systemProperty("exclude-aurora", "true")
        systemProperty("exclude-failover", "true")
        systemProperty("exclude-secrets-manager", "true")
        systemProperty("exclude-instances-2", "true")
        systemProperty("exclude-instances-3", "true")
        systemProperty("exclude-instances-5", "true")
        systemProperty("exclude-multi-az-cluster", "true")
        systemProperty("test-bg-only", "true")
    }
}
