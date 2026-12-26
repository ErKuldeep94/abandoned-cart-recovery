package recovery;

import java.time.*;
import static recovery.Model.*;

/** Event loop with two time modes. Advance visits every scheduled instant.
 * Jump simulates downtime, leaving due work untouched until the next tick. */
final class Pipeline {
    static final ZoneId ZONE = ZoneId.of("Asia/Kolkata");
    private static final java.time.format.DateTimeFormatter TIME = java.time.format.DateTimeFormatter
        .ofPattern("MMM dd HH:mm:ss", java.util.Locale.ENGLISH).withZone(ZONE);
    static String display(Instant time) { return TIME.format(time); }
    static final Instant START = Instant.parse("2026-12-23T04:30:00Z"); // 10:00 IST
    final FakeClock clock = new FakeClock(START);
    final RecoveryStore db = new RecoveryStore(clock);
    final ContactPolicy policy = new ContactPolicy();
    final CartService carts = new CartService(clock);
    final PlanningConsumer planner;
    final RecoveryScheduler scheduler;
    final Dispatcher workers;
    final RecoveryWatcher watcher;

    Pipeline() { this(Schedule.defaults()); }
    Pipeline(Schedule schedule) { this(schedule, new java.util.Random(101)); }

    Pipeline(Schedule schedule, java.util.random.RandomGenerator random) {
        workers = new Dispatcher(db, carts, policy, random);
        planner = new PlanningConsumer(db, schedule, policy, workers);
        scheduler = new RecoveryScheduler(db, carts, schedule, workers);
        watcher = new RecoveryWatcher(db, workers);
    }

    void ingest() {
        while (!db.dlq.paused() && !carts.changes.isEmpty()) planner.accept(carts.changes.removeFirst());
    }

    void tick() {
        ingest();
        do {
            watcher.runDue(); // Close expired work before admitting the next slot.
            scheduler.runDue();
            workers.drain();
        } while (db.due(db.recoveryTimers) || db.due(db.retries)
            || (workers.reconciler.nextWake() != null && !workers.reconciler.nextWake().isAfter(db.now()))
            || (!db.deadlines.isEmpty() && !db.deadlines.first().wake.isAfter(db.now())));
    }

    void jump(long seconds) { clock.moveTo(START.plusSeconds(seconds)); }

    void advance(long seconds) {
        Instant target = START.plusSeconds(seconds);
        if (target.isBefore(db.now())) throw new IllegalArgumentException("Time moved backwards");
        tick();
        while (db.now().isBefore(target)) {
            Instant next = target;
            if (!db.deadlines.isEmpty() && db.deadlines.first().wake.isBefore(next))
                next = db.deadlines.first().wake;
            if (!db.recoveryTimers.isEmpty() && db.recoveryTimers.first().wake.isBefore(next))
                next = db.recoveryTimers.first().wake;
            if (!db.retries.isEmpty() && db.retries.first().wake.isBefore(next))
                next = db.retries.first().wake;
            Instant reconciliation = workers.reconciler.nextWake();
            if (reconciliation != null && reconciliation.isBefore(next)) next = reconciliation;
            if (!next.isAfter(db.now())) throw new IllegalStateException("Time did not advance");
            clock.moveTo(next);
            tick();
        }
    }
}
