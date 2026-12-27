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
        int confirmationFailures;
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

    private static final Duration WORKER_LEASE = Duration.ofSeconds(60);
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
    // Earliest entry across the three indexes and the reconciler's timeout queue.
    Instant nextWakeUp(Instant reconciliation) {
        Instant next = reconciliation == null ? Instant.MAX : reconciliation;
        if (!deadlines.isEmpty() && deadlines.first().wake.isBefore(next)) next = deadlines.first().wake;
        if (!retries.isEmpty() && retries.first().wake.isBefore(next)) next = retries.first().wake;
        if (!recoveryTimers.isEmpty() && recoveryTimers.first().wake.isBefore(next)) next = recoveryTimers.first().wake;
        return next;
    }

    private void wakeAt(Execution e, Instant time) {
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
    // Callers decide eligibility. The store updates state, ownership and the timer together.
    void route(Execution e, Channel channel) {
        e.route = new Route(e.key, ++e.generation, channel);
        enqueue(e);
    }

    private void enqueue(Execution e) {
        e.state = Status.ROUTED;
        wakeAt(e, e.expires);
        routes.addLast(e.route);
        audit(DeadLetterQueue.topic(e.route.channel()), e.key + " route=" + e.generation);
    }

    void requeue(Execution e) {
        if (e.state == Status.PROCESSING) {
            ++e.token;
            audit("LEASE_RECOVERED", e.key);
        } else if (e.state != Status.RETRY_WAIT) {
            throw new IllegalStateException("Cannot requeue " + e.state);
        }
        if (pilot) publish(e);
        else enqueue(e);
    }

    Claim claim(Execution e) {
        if (pilot) {
            pendingPush.remove(e.key);
            e.route = new Route(e.key, ++e.generation, Channel.PUSH);
        }
        e.state = Status.PROCESSING;
        wakeAt(e, now().plus(WORKER_LEASE));
        return new Claim(e.route, ++e.token);
    }

    void markSending(Execution e, String preview) {
        e.state = Status.SENDING;
        e.submissionAt = now();
        e.preview = preview;
        e.attempts++;
        audit("SENDING", e.key + " simulated attempt " + e.attempts);
    }

    void markUnknown(Execution e) {
        ++e.token;
        e.state = Status.UNKNOWN;
        wakeAt(e, null);
        audit("UNKNOWN", e.key);
    }

    void waitForRetry(Execution e, Instant when) {
        ++e.token;
        e.state = Status.RETRY_WAIT;
        wakeAt(e, when);
    }

    void resumeWaiting(Execution e) {
        if (e.state == Status.RETRY_WAIT) wakeAt(e, now());
    }

    void defer(Execution e, Instant when, String reason) {
        if (!when.isBefore(e.expires)) {
            finish(e, Status.SUPPRESSED, "no time before expiry: " + reason);
            return;
        }
        waitForRetry(e, when);
        audit("RETRY_WAIT", e.key + " until=" + Pipeline.display(when) + " " + reason);
    }

    boolean expireIfDue(Execution e) {
        if (now().isBefore(e.expires)) return false;
        finish(e, Status.EXPIRED, "deadline passed");
        return true;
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
