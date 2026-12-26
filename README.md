# Abandoned cart detection and scheduling

Run offline with Java 17 or newer. The demo uses a fake clock, synthetic carts and an in-memory event loop. It stops at a WOULD_FIRE record. There is no messaging SDK, socket, provider, credential or real-time wait.

## First run

From the extracted `abandond-cart` directory, run

```sh
java -jar recovery.jar
```

The default run prints two C101 timelines and checks 54 scenarios. Use `java -jar recovery.jar demo` for the timelines alone or `java -jar recovery.jar verify` for just the checks. See `results.txt` for captured output.

### What the verifier proves

C101 changes at 10:00, 10:10, 10:15 and 10:20 India time. The final edit removes SKU102 and leaves two units of SKU101. The last edit starts a fresh inactivity window.

| Fake time (IST) | No checkout | Checkout after the second worker claim |
|---|---|---|
| Dec 23, 10:49:59 | Zero triggers | Zero triggers |
| 10:50 | cart.abandoned and PUSH | cart.abandoned and PUSH |
| 11:20 | EMAIL | SUPPRESSED, checkout already committed |
| 11:21 | Plan remains active | Purchase closes the cart |
| Dec 24, 10:20 | EMAIL | No execution |

The checkout event is still queued when the worker checks the cart. This exercises the race between the authoritative cart and the planner. Each preview prints the scheduled deadline, actual fake time, delay in seconds, channel and cart contents. The logical key combines cart ID, activity version and slot number.

## Change the timing

```sh
java -jar recovery.jar schedule 30 60 1440
java -jar recovery.jar after 30 30 60 1440
java -jar recovery.jar after 30 0 30 1410
java -jar recovery.jar pilot
java -jar recovery.jar night
```

- `schedule` takes increasing minute offsets from the last edit. The first defines inactivity. With a 10:00 edit, the default triggers at 10:30, 11:00 and 10:00 next day.
- `after` takes an inactivity threshold and then offsets from abandonment. With 30 minutes idle and delays of 30, 60 and 1,440 minutes, detection occurs at 10:30, then reminders at 11:00, 11:30 and 10:30 next day. A zero first delay fires at detection.
- `pilot` claims push work directly. The expanded path simulates ready and channel queues. `night` demonstrates a 23:00 edit. Quiet hours are outside this design.

Default channel preference is push then email for slot one, email then push for slot two, and email then SMS for later slots. SMS needs explicit permission. The first two slots expire 30 minutes after their deadlines and later ones after six hours. Expiry is exclusive. Contact limits apply across carts for one shopper, with a 30-minute minimum gap, three per rolling day and five per rolling week. Close custom offsets can therefore defer or suppress a trigger.

## Edit a timeline without rebuilding

```sh
java -jar recovery.jar replay scenarios/cart.txt
java -jar recovery.jar replay scenarios/checkout.txt
java -jar recovery.jar replay scenarios/payment.txt
java -jar recovery.jar replay scenarios/edit.txt
java -jar recovery.jar replay scenarios/two-carts.txt
java -jar recovery.jar replay scenarios/custom.txt 5 35 65
```

Each row starts with elapsed **seconds** since 10:00 IST on Dec 23, 2026. Timestamps must be nondecreasing. Blank lines and text after # are ignored. At the same second all changes run in file order, then due timers, then assertions. Earlier deadlines are processed automatically. The simulation stops at the final timestamp. Add a TICK to extend it.

```text
0    PUT C U BOOK 1
600  PUT C U BOOK 2
2399 CHECK 0 0
2400 CHECK 1 1
2400 EXPECT C 2 1 PUSH
2500 CLEAR C
90000 CHECK 1 1
```

| Command after seconds | Meaning |
|---|---|
| PUT cart user sku quantity | Set an absolute quantity, zero removes an item. Identical quantities preserve the deadline. |
| CLEAR cart / RESUME cart | Cancel the sequence. A genuine edit re-arms it. |
| CHECKOUT cart / PURCHASE cart | Block or permanently close the cart. |
| PAYMENT_FAILED cart revision | Restart only on definitive failure of the matching checkout. |
| ALLOW user [PUSH EMAIL SMS] | Replace permitted channels. No channels means opt out. |
| TICK | Advance to this time without changing a cart. |
| CHECK facts triggers | Assert cumulative abandonment and WOULD_FIRE counts across carts. |
| EXPECT cart activityVersion slot channel | Assert that exact trigger at this second. Slot numbers start at 1. |

A wrong expectation gives a line-numbered error and nonzero exit status. Try changing the first EXPECT in a copy of cart.txt from PUSH to EMAIL. The built-in checks also cover stale events, duplicate queue delivery, worker and scheduler crashes, synthetic failure outcomes, holdout, cancellation and all 1,440 edit minutes of a day.

## Source and build

With a JDK 17+ on macOS or Linux use `sh run.sh verify` to compile and test from source, `sh run.sh package` to recreate the JAR, or `sh verify.sh` to check the packaged JAR plus all six scenario files. On Windows PowerShell with a JDK use

```powershell
New-Item -ItemType Directory -Force build/classes
javac --release 17 -encoding UTF-8 -d build/classes (Get-ChildItem src/recovery/*.java).FullName
java -cp build/classes recovery.Main verify
```

Start reading at Main.example and Pipeline.tick. CartService updates authoritative snapshots. PlanningConsumer replaces the indexed deadline on newer revisions. Scheduler claims the next due plan, checks inactivity and records one abandonment per episode. RecoveryStore tracks unique executions and the next deadline. Dispatcher evaluates consent, limits and the live cart before recording a preview. Pipeline.advance drives FakeClock, which visits scheduled instants without sleeping. Pipeline.jump models downtime. Verifier contains the assertions and Scenario reads editable inputs.

This is a deterministic single-process model. Data disappears on exit. Tree sets stand in for indexed PostgreSQL polling, queues for Kafka and CDC, and serial steps for transaction boundaries. Crash tests interleave claims and lease expiry in memory. No durability, infrastructure throughput or external delivery is claimed. The preview is the end of the pipeline.
