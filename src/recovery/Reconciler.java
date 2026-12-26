package recovery;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import static recovery.Model.*;
import static recovery.RecoveryStore.*;

/** Fixture-driven status lookup. Unknown submissions are never sent again blindly. */
final class Reconciler {
    enum Outcome { ACCEPTED, REJECTED }
    private static final Duration MAX_HOLD = Duration.ofDays(7);
    private final Dispatcher dispatcher;
    private final RecoveryStore db;
    private record Pending(Execution execution, int attempt, Instant until) {}
    private final Map<Key, Pending> pending = new HashMap<>();
    private final NavigableSet<Pending> timeouts = new TreeSet<>(
        Comparator.comparing(Pending::until)
            .thenComparing(p -> p.execution.key.cart())
            .thenComparingLong(p -> p.execution.key.version())
            .thenComparingInt(p -> p.execution.key.position()));
    // The pipeline serializes submission, so at most one execution owns a shopper's hold.
    private final Map<String, Execution> outstanding = new HashMap<>();
    private final Map<String, Set<Execution>> waitingExecutions = new HashMap<>();
    private final Map<String, Plan> waitingPlans = new HashMap<>();

    Reconciler(Dispatcher dispatcher, RecoveryStore db) {
        this.dispatcher = dispatcher;
        this.db = db;
    }

    void markUnknown(Execution execution) {
        execution.token++;
        execution.state = Status.UNKNOWN;
        db.wakeAt(execution, null);
        Pending entry = new Pending(execution, execution.attempts, execution.submissionAt.plus(MAX_HOLD));
        pending.put(execution.key, entry);
        timeouts.add(entry);
        db.audit("UNKNOWN", execution.key);
    }

    boolean hasOutstanding(String shopper) {
        return outstanding.containsKey(shopper);
    }

    void startSubmission(Execution execution) {
        if (outstanding.putIfAbsent(execution.cart.user(), execution) != null)
            throw new IllegalStateException("Shopper already has an outstanding submission");
    }

    void parkExecution(Execution execution) {
        boolean added = waitingExecutions.computeIfAbsent(execution.cart.user(), key -> new HashSet<>())
            .add(execution);
        execution.state = Status.RETRY_WAIT;
        execution.token++;
        db.wakeAt(execution, execution.expires);
        if (added) db.audit("DEFER_SHOPPER", execution.key);
    }

    void forgetWaiting(Execution execution) {
        String shopper = execution.cart.user();
        Set<Execution> waiting = waitingExecutions.get(shopper);
        if (waiting == null) return;
        waiting.remove(execution);
        if (waiting.isEmpty()) waitingExecutions.remove(shopper);
    }

    void parkPlan(Plan plan, Instant expiry) {
        waitingPlans.put(plan.cart.id(), plan);
        db.schedule(plan, expiry);
        db.audit("DEFER_OVERLAP", plan.cart.id() + " slot=" + (plan.index + 1));
    }

    void forgetPlan(Plan plan) {
        waitingPlans.remove(plan.cart.id(), plan);
    }

    void release(Execution execution) {
        String shopper = execution.cart.user();
        if (!outstanding.remove(shopper, execution)) return;
        Set<Execution> waiting = waitingExecutions.remove(shopper);
        if (waiting != null) {
            for (Execution job : waiting)
                if (job.state == Status.RETRY_WAIT) db.wakeAt(job, db.now());
        }
        Plan plan = waitingPlans.remove(execution.cart.id());
        if (plan != null && db.plans.get(plan.cart.id()) == plan) db.schedule(plan, db.now());
    }

    boolean resolve(Key key, int attempt, Outcome outcome) {
        Pending entry = pending.get(key);
        if (entry == null || entry.attempt != attempt || !db.now().isBefore(entry.until)) return false;
        pending.remove(key);
        timeouts.remove(entry);
        release(entry.execution);
        if (outcome == Outcome.ACCEPTED) dispatcher.recordTrigger(entry.execution);
        else dispatcher.reject(entry.execution, Fault.RETRYABLE);
        return true;
    }

    Instant nextWake() {
        return timeouts.isEmpty() ? null : timeouts.first().until;
    }

    void run() {
        for (int i = 0; i < BATCH_SIZE && !timeouts.isEmpty() && !db.now().isBefore(timeouts.first().until); i++) {
            Pending entry = timeouts.pollFirst();
            pending.remove(entry.execution.key);
            release(entry.execution);
            db.finish(entry.execution, Status.SUPPRESSED, "unverifiable submission, manual review");
        }
    }
}
