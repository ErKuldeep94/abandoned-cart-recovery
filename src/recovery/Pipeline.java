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
    final Scheduler scheduler;
    final Dispatcher workers;

    Pipeline() { this(Schedule.defaults()); }
    Pipeline(Schedule schedule) { this(schedule, new java.util.Random(101)); }

    Pipeline(Schedule schedule, java.util.random.RandomGenerator random) {
        workers = new Dispatcher(db, carts, policy, random);
        planner = new PlanningConsumer(db, schedule, policy, workers);
        scheduler = new Scheduler(db, carts, schedule, workers.reconciler);
    }

    void ingest() {
        while (!carts.changes.isEmpty()) planner.accept(carts.changes.removeFirst());
    }

    void tick() {
        ingest();
        workers.runTimers(); // Expire the previous slot before claiming the next one.
        workers.reconciler.run();
        do {
            workers.runTimers();
            scheduler.runDue();
            workers.drain();
        } while ((!db.timers.isEmpty() && !db.timers.first().wake.isAfter(db.now()))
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
            if (!db.timers.isEmpty() && db.timers.first().wake.isBefore(next))
                next = db.timers.first().wake;
            Instant reconciliation = workers.reconciler.nextWake();
            if (reconciliation != null && reconciliation.isBefore(next)) next = reconciliation;
            if (!next.isAfter(db.now())) throw new IllegalStateException("Time did not advance");
            clock.moveTo(next);
            tick();
        }
    }
}
