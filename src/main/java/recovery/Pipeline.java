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
    // Read the calendar once per run. Only the fake clock advances after startup.
    static final Instant START = LocalDate.now(ZONE).atTime(10, 0).atZone(ZONE).toInstant();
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
        scheduler = new RecoveryScheduler(db, carts, schedule, workers.reconciler);
        watcher = new RecoveryWatcher(db, workers.reconciler);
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
        } while (!nextWakeUp().isAfter(db.now()));
    }

    private Instant nextWakeUp() {
        return db.nextWakeUp(workers.reconciler.nextWake());
    }

    void jump(long seconds) { clock.moveTo(START.plusSeconds(seconds)); }

    void advance(long seconds) {
        Instant target = START.plusSeconds(seconds);
        if (target.isBefore(db.now())) throw new IllegalArgumentException("Time moved backwards");
        tick();
        while (db.now().isBefore(target)) {
            Instant next = nextWakeUp();
            if (target.isBefore(next)) next = target;
            if (!next.isAfter(db.now())) throw new IllegalStateException("Time did not advance");
            clock.moveTo(next);
            tick();
        }
    }
}
