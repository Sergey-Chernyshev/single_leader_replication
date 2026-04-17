# Known Problems and Limitations

## 1. No automated tests
- Problem: `src/test/java` is empty.
- Impact: replication semantics, config validation, and cluster update behavior are not regression-protected.
- Status: open

## 2. Runtime verification is still mostly manual
- Problem: the repository contains runnable modes and benchmark tooling, but no checked-in integration harness for a multi-node scenario.
- Impact: behavior under slow or unavailable followers must be validated manually.
- Status: open

## 3. Gradle wrapper execution may depend on writable Gradle home
- Problem: in the current sandbox, `./gradlew test` could not create a lock in `~/.gradle`.
- Impact: local verification can fail even when project sources are intact.
- Status: workaround available

Workaround:
- Run Gradle with a writable `GRADLE_USER_HOME` inside the repository or use an environment with access to the default Gradle home directory.

## 4. Local Gradle binary is not usable in the current environment
- Problem: `gradle -v` failed because `libnative-platform.dylib` could not be loaded for macOS aarch64.
- Impact: falling back from the wrapper to a system Gradle binary is not currently a reliable verification path here.
- Status: open

## 5. HW3 convergence metric mixes replication delay with polling overhead
- Problem: `BenchmarkRunner.measureConvergenceTimeMs()` measures time after an extra `CLIENT_PUT` by polling all nodes sequentially with `CLIENT_GET`, so the result includes read/poll cost and depends on whether the first polling pass already observes convergence.
- Impact: absolute `convergenceMs` values can be misleading; star can also look unusually strong when the measured write starts at the configured star center.
- Status: open
