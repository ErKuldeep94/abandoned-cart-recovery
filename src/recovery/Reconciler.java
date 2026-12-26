package recovery;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import static recovery.Model.*;
import static recovery.RecoveryStore.Execution;

/** Fixture-driven status lookup. Unknown submissions are never sent again blindly. */
final class Reconciler {
    enum Outcome { ACCEPTED, REJECTED }
    private static final Duration MAX_HOLD = Duration.ofDays(7);
    private final Dispatcher dispatcher;
    private final RecoveryStore db;
    private record Pending(Execution execution, int attempt, Instant until) {}
    private final Map<Key, Pending> pending = new HashMap<>();

    Reconciler(Dispatcher dispatcher, RecoveryStore db) {
        this.dispatcher = dispatcher;
        this.db = db;
    }

    void markUnknown(Execution execution) {
        execution.token++;
        execution.state = Status.UNKNOWN;
        db.wakeAt(execution, null);
        pending.put(execution.key, new Pending(execution, execution.attempts,
            execution.submissionAt.plus(MAX_HOLD)));
        db.audit("UNKNOWN", execution.key);
    }

    boolean hasOutstanding(String shopper) {
        return pending.values().stream().anyMatch(p -> p.execution.cart.user().equals(shopper))
            || db.active.values().stream().anyMatch(e -> e.state == Status.SENDING && e.cart.user().equals(shopper));
    }

    boolean resolve(Key key, int attempt, Outcome outcome) {
        Pending entry = pending.get(key);
        if (entry == null || entry.attempt != attempt || !db.now().isBefore(entry.until)) return false;
        pending.remove(key);
        if (outcome == Outcome.ACCEPTED) dispatcher.recordTrigger(entry.execution);
        else dispatcher.reject(entry.execution, Fault.RETRYABLE);
        return true;
    }

    Instant nextWake() {
        return pending.values().stream().map(Pending::until).min(Instant::compareTo).orElse(null);
    }

    void run() {
        var iterator = pending.values().iterator();
        while (iterator.hasNext()) {
            Pending entry = iterator.next();
            if (db.now().isBefore(entry.until)) continue;
            iterator.remove();
            db.finish(entry.execution, Status.SUPPRESSED, "unverifiable submission, manual review");
        }
    }
}
