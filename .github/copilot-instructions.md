Purpose
-------
Give AI coding agents the minimal, repository-specific context they need to be productive with changes to this Kafka Connect SMT project.

Quick summary
-------------
- This repo builds a single Kafka Connect Single-Message Transformation (SMT) implemented in Java: the transform class is under `Src/main/java/com/alpertuncay/connect/NullByteRemover.java`.
- The service provider declaration that exposes the transform is at `src/main/resources/META-INF/services/org.apache.kafka.connect.transforms.Transformation`.
- Build with Maven using Java 17 (see `pom.xml`) and produce a JAR in `target/`.

Essential commands
------------------
- Build: `mvn -DskipTests package` (artifact: `target/null-byte-remover-smt-<version>.jar`).
- To debug integration with a Connect worker: drop the JAR into the Connect plugin path and restart the worker.

Project-specific notes for AI agents
-----------------------------------
- Single responsibility: the codebase currently contains one SMT class. Changes should prioritize minimal, well-scoped edits to `NullByteRemover` unless adding a new transform.
- SPI registration: any new transform must be added to `src/main/resources/META-INF/services/org.apache.kafka.connect.transforms.Transformation` so Connect discovers it.
- Java version: `pom.xml` config uses Java 17. Do not change the compiler target without updating the POM.
- Package and path quirk: Java sources live in `Src/main/java` (capital `S`) while resources are in `src/main/resources`. Respect existing paths when editing and adding files.
- Dependency rules: add dependencies in `pom.xml` only when necessary. Keep the artifact small and avoid introducing runtime-shaded libraries unless required by Connect compatibility.

Patterns and examples
---------------------
- SMT pattern: classes implement Kafka Connect `Transformation<ConnectRecord<?>>` and follow the Transform API. See `NullByteRemover.java` for the concrete example of record inspection and modification.
- SPI example: the services file contains the fully-qualified class name(s). When adding `com.example.NewTransform`, append that FQCN to the services file (one per line).

Developer workflows
-------------------
- Fast local check: run `mvn -DskipTests package` to validate compilation and produce the deployable JAR.
- Integration test (manual): install the JAR into a Connect worker plugin dir, configure a connector to use the SMT, and verify null-byte removal in messages.
- Tests: the repo currently has no automated tests. When adding tests, use standard Maven test lifecycle and keep test dependencies scoped to `test`.

What to watch for in PRs
------------------------
- Keep the public package `com.alpertuncay.connect` unchanged for existing transforms.
- Update `pom.xml` only to add minimal dependencies or to adjust compiler settings when justified.
- If adding transforms, include SPI changes and update README with usage where appropriate.

If something's missing
----------------------
- Ask for: target Connect worker version (for compatibility), desired CI steps, or sample connector configs to validate behavior.

Contact
-------
If you need clarification about the intended runtime environment or deployment path, ask the project owner before making large changes.
