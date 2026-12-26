# Abandoned cart recovery

Run with Java 17+ from the extracted `abandoned-cart` directory or the repository root.

```sh
java -jar recovery.jar
java -jar recovery.jar verify
```

**69 verifier checks passed.** The demo records three `WOULD_FIRE` previews for C101. The checkout trace suppresses reminder two and never creates reminder three. All outcomes are simulated. See `results.txt` for the captured run.

## Reproduce the scenarios

```sh
sh verify.sh
java -jar recovery.jar replay scenarios/reconciliation.txt
java -jar recovery.jar replay scenarios/failed-replay.txt
java -jar recovery.jar schedule 30 60 1440
java -jar recovery.jar after 30 30 60 1440
```

`verify.sh` runs the packaged verifier and eight editable timelines. Timestamped script commands use elapsed seconds. `CHECK` checks cumulative abandonment and preview counts. `EXPECT` checks the exact time, cart, slot and channel. `FAULT` injects an outcome. `RESOLVE` supplies a simulated status for the matching attempt. `REPLAY_FAILED … APPROVED` authorizes at most one extra attempt for an eligible failed execution.

The scheduler uses virtual time. Default reminder offsets are 30 minutes, one hour and one day from the last edit. Retry backoff uses seeded ±20% jitter. A worker records `SENDING` before its simulated outcome. A lost reply or expired `SENDING` lease enters `UNKNOWN`. Reconciliation records a confirmed acceptance once or allows eligible retry after a confirmed rejection. An unverifiable attempt is suppressed after a seven-day hold and flagged for manual review.

## Build and architecture

With a JDK, `sh run.sh verify` builds and tests the source. `sh run.sh package` rebuilds the JAR. The verifier reports every failure and exits nonzero if any check fails.

See [HLD.png](HLD.png) on GitHub for the production design. In the demo, cart events feed the planner, an indexed in-memory store feeds the scheduler, and the dispatcher records previews after live-cart and policy validation. The two-worker race tests the synchronized in-memory claim. PostgreSQL, Kafka and provider calls are outside the local simulation.
