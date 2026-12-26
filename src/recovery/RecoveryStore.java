package recovery;

import java.time.*;
import java.util.*;
import static recovery.Model.*;

/** Single-threaded local model of plans, executions and outbox records.
 * A stage runs to completion before the next simulated consumer can observe it. */
final class RecoveryStore {
    static final class Plan {
        final Cart cart;
        final boolean control;
        int index;                 // zero-based, unlike the external position
        boolean confirmed;
        Instant wake;
        long checkToken;
        Plan(Cart cart, boolean control) { this.cart = cart; this.control = control; }
    }

    static final class Execution {
        final Key key;
        final Cart cart;
        final Instant due, expires;
        final Slot slot;
        Status state = Status.PENDING;
        int generation, attempts;
        boolean replayApproved;
        Instant submissionAt;
        String preview;
        long token;
        Route route;
        Instant wake;
        final Set<Channel> excluded = new HashSet<>();

        Execution(Cart cart, int index, Slot slot, Instant expiry, Instant cutoff) {
            this.cart = cart;
            this.key = new Key(cart.id(), cart.version(), index+1);
            this.slot = slot;
            this.due = cart.editedAt().plus(slot.offset());
            Instant end = expiry;
            this.expires = end.isBefore(cutoff) ? end : cutoff;
        }
    }

    static final int BATCH_SIZE = 100;
    final DeadLetterQueue dlq = new DeadLetterQueue(this);
    boolean pilot;
    final Set<Key> pendingPush = new LinkedHashSet<>();
    final Clock clock;
    final Map<String, Plan> plans = new HashMap<>();
    final Map<Key, Execution> executions = new LinkedHashMap<>();
    final Map<String, Execution> active = new HashMap<>();
    // An execution has one wake-up: retry, worker lease, or final expiry.
    final NavigableSet<Execution> recoveryTimers = new TreeSet<>(
        Comparator.comparing((Execution e) -> e.wake).thenComparing(e -> e.key.cart())
            .thenComparingLong(e -> e.key.version()).thenComparingInt(e -> e.key.position()));
    final NavigableSet<Execution> retries = new TreeSet<>(recoveryTimers.comparator());
    boolean due(NavigableSet<Execution> index) {
        return !index.isEmpty() && !index.first().wake.isAfter(now());
    }
    void wakeAt(Execution e, Instant time) {
        if (e.wake != null && !recoveryTimers.remove(e)) retries.remove(e);
        e.wake = time != null && time.isAfter(e.expires) ? e.expires : time;
        if (e.wake != null) {
            boolean retry = e.state == Status.RETRY_WAIT && e.wake.isBefore(e.expires);
            (retry ? retries : recoveryTimers).add(e);
        }
    }
    final List<Abandonment> facts = new ArrayList<>();
    final Map<Key, Trigger> triggers = new LinkedHashMap<>();
    final List<Audit> log = new ArrayList<>();
    final Deque<Ready> ready = new ArrayDeque<>();
    final Deque<Route> routes = new ArrayDeque<>();
    // TreeSet breaks ties by cart id. A new edit removes the old entry.
    final NavigableSet<Plan> deadlines = new TreeSet<>(
        Comparator.comparing((Plan p) -> p.wake).thenComparing(p -> p.cart.id()));

    RecoveryStore(Clock clock) { this.clock = clock; }
    Instant now() { return clock.instant(); }
    void audit(String type, Object detail) { log.add(new Audit(now(), type, detail.toString())); }
    void schedule(Plan p, Instant next) {
        if (p.wake != null) deadlines.remove(p);
        p.wake = next;
        if (next != null) deadlines.add(p);
    }
    void finish(Execution e, Status status, String reason) {
        if (status==Status.EXPIRED) ++e.token;
        pendingPush.remove(e.key);
        e.state = status;
        wakeAt(e, null);
        active.remove(e.cart.id(), e);
        audit(status.name(), e.key + " " + reason);
    }
    void publish(Execution e) {
        e.state = Status.PENDING;
        wakeAt(e, e.expires);
        if (pilot) {
            pendingPush.add(e.key);
            audit("PENDING_PUSH",e.key);
            return;
        }
        ready.addLast(new Ready(e.key, e.generation));
        audit("notification.ready", e.key);
    }
}
