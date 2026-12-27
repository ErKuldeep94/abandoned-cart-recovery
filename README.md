# Abandoned cart recovery — JUnit 5 validation

The fake clock starts on 23 December 2026 at 10:00 IST. The C101 trace is repeatable. JUnit execution times can vary.

## Run from source in IntelliJ IDEA

1. Extract into a new folder so the previous ValidationMain.java cannot remain in the test sources. Choose **File → Open** and select the extracted abandoned-cart/pom.xml. Open it as a Maven project.
2. Set the project SDK to JDK 17 or 21. Let Maven finish importing dependencies. The first import needs access to Maven Central.
3. Open src/test/java/recovery/RecoveryTest.java. Click the green triangle beside the class and run RecoveryTest.
4. Click the green triangle beside any @Test method to run or debug just that test. For example, invalidPushReplaysViaEmail is test 89. The class-level button runs all 94 tests.

Each @Test contains its own scenario and JUnit assertions. Set breakpoints directly on the cart edits, clock advances or assertions. The CLI runs this same suite. Shared helpers construct deterministic clocks and extract timing data.

Run a single test from the terminal with Maven.

    mvn -Dtest=RecoveryTest#invalidPushReplaysViaEmail test

## Command line

From the directory containing pom.xml, run the JUnit suite against your current source with Maven.

    mvn test

Surefire writes reports to target/surefire-reports. To run the JUnit suite against the source on macOS or Linux, use the following command.

    sh run.sh verify

## Run the packaged snapshot

Use `mvn test` for source verification. The `verify` argument belongs to the standalone JAR. Its entry point is `packaging/recovery/ValidationMain.java`, outside Maven’s source folders so IntelliJ needs no console dependency. The standalone JAR includes its own console launcher. The Maven project only needs JUnit Jupiter. It runs without Maven. Source edits do not change this JAR. Use IntelliJ or Maven to test your edits.

    java -jar recovery-junit5.jar junit --reports-dir=reports
    java -jar recovery-junit5.jar verify
    java -jar recovery-junit5.jar demo
    sh verify.sh

The last command runs the JUnit suite and eight scenario files against the packaged snapshot. All triggers are simulated. The project needs no database, Kafka broker or provider credentials.

## Architecture and test results

[End-to-end architecture](HLD.png) · [94 test results](RecoveryTest-results.csv) · [JUnit XML](TEST-recovery.RecoveryTest.xml)

Run the C101 example and the suite together with `java -jar recovery-junit5.jar all`. Use `java -jar recovery-junit5.jar pilot` for the push-only path.

<img width="871" height="796" alt="Screenshot 2026-12-26 at 9 50 01 PM" src="https://github.com/user-attachments/assets/cfe56996-49d7-42b0-8b4b-a193415499f2" />
