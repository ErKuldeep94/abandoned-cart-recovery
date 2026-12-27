# Abandoned cart recovery

Run with Java 17+ from the extracted `abandoned-cart` directory or the repository root.

```sh
java -jar recovery.jar
java -jar recovery.jar verify
```

**94 verifier checks passed.** The demo records three `WOULD_FIRE` previews for C101. The checkout trace suppresses reminder two and never creates reminder three. All outcomes are simulated. See `results.txt` for the captured run.

## Reproduce the scenarios

```sh
sh verify.sh
java -jar recovery.jar replay scenarios/reconciliation.txt
java -jar recovery.jar replay scenarios/failed-replay.txt
java -jar recovery.jar schedule 30 60 1440
java -jar recovery.jar after 30 30 60 1440
```

`verify.sh` runs the packaged verifier and eight editable timelines. Timestamped script commands use elapsed seconds. `CHECK` checks cumulative abandonment and preview counts. `EXPECT` checks the exact time, cart, slot and channel. `FAULT` injects an outcome. `RESOLVE` supplies a simulated status for the matching attempt. `REPLAY_FAILED … APPROVED` authorizes at most one extra attempt for an eligible failed execution.

The fake clock starts at 10 AM India time on the current date. Only simulated time advances. Default reminder offsets are 30 minutes, one hour and one day from the last edit. Retry backoff uses seeded ±20% jitter. A worker records `SENDING` before its simulated outcome. A lost reply or expired `SENDING` lease enters `UNKNOWN`. Reconciliation records a confirmed acceptance once or allows eligible retry after a confirmed rejection. While an attempt is unresolved, other reminders for that shopper wait until reconciliation or their own expiry. An unverifiable attempt is suppressed after a seven-day hold and flagged for manual review.

## Build and architecture

With a JDK, `sh run.sh verify` builds and tests the source. `sh run.sh package` rebuilds the JAR. The verifier reports every failure and exits nonzero if any check fails.

See [HLD.png](HLD.png) on GitHub for the production design. In the demo, cart events feed the planner, an indexed in-memory store feeds the scheduler, and the dispatcher records previews after live-cart and policy validation. The expanded planner suppresses unclaimed executions from older cart activity. The pilot leaves them to the worker or scheduler. Both paths still verify the live cart. The verifier covers planner-first, worker-first, and delayed cart-event orderings. PostgreSQL, Kafka and provider calls are outside the local simulation.

## Two polling loops and simulated Kafka DLQs

The fake clock runs both loops on one thread. At a tie, the watcher closes expired work before the scheduler admits the next slot. Each pass takes up to 100 entries per index, then the clock drains remaining due work at the same instant.

- **RecoveryScheduler** claims due plans and requeues known retries from separate indexes. A retry backlog cannot use the plan budget.
- **RecoveryWatcher** handles expiry and lost leases. A crashed PROCESSING worker loses its token. An interrupted SENDING call becomes UNKNOWN. The Reconciler uses local status fixtures and a timeout index.
- **DeadLetterQueue** models one partition per topic in memory. Invalid cart, ready and channel records go to cart.changed.dlq, notification.ready.dlq or the corresponding channel DLQ. A bad cart snapshot holds that cart until repair. A missing ID pauses the simulated cart partition. Provider failures stay in the execution state machine.
- **Replay** is exercised directly by Verifier using replayCart and replayNotification. A corrected snapshot must match its revision and is checked against the live cart. The newest authoritative revision wins. Corrected dispatch records reenter the normal route or claim checks. The CLI replay command still reads scenario files.

Checks 75–80 cover quarantine, isolation, replay and checkout safety. Checks 81–84 cover exact retry timing, two crash states and fairness under load. The push-only pilot still claims rows directly. The demo uses typed fixtures and in-memory offsets. It does not test broker persistence, Kafka transactions, encryption or production throughput.

## Regression checks 85–94

| Checks | Behaviour verified |
| --- | --- |
| 85–86 | When Cart Service is unavailable, confirmation retries after 30, 60, 120 and 240 seconds, then every five minutes at most. Polling stops at the final expiry. |
| 87–88 | Empty active carts and conflicting snapshots for the same revision enter quarantine. An authoritative repair restores the plan. |
| 89–90 | An invalid push destination on attempt five stays excluded on approved replay. Email must be eligible or replay is refused. |
| 91–92 | The DLQ retains failed routing and claim corrections so the operator can retry with the correct generation. |
| 93–94 | A shopper keeps the same experiment assignment across edits and carts for this run. Changes to the holdout percentage apply to new shoppers. |

All state is in memory. Restarting the process resets experiment assignments and simulated history.

<img width="871" height="796" alt="Screenshot 2026-12-26 at 9 50 01 PM" src="https://github.com/user-attachments/assets/cfe56996-49d7-42b0-8b4b-a193415499f2" />


