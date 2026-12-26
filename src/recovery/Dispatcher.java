package recovery;

import java.time.*;
import java.util.*;
import static recovery.Model.*;
import static recovery.RecoveryStore.*;

/** Deterministic, serial model. Each method is a distinct interleaving point for tests.
 * No transport, credentials, sockets or real provider implementation. */
final class Dispatcher {
    private final RecoveryStore db;
    private final CartService carts;
    private final ContactPolicy policy;
    private static final long[] BACKOFF_SECONDS = {30, 120, 300, 900};
    private static final int MAX_ATTEMPTS = 5;
    private static final Duration WORKER_LEASE = Duration.ofSeconds(60);
    private static final Duration VALIDATION_RETRY = Duration.ofSeconds(30);
    private final java.util.random.RandomGenerator random;
    final Reconciler reconciler;
    final Map<Key,Deque<Fault>> faults = new HashMap<>();

    Dispatcher(RecoveryStore db, CartService carts, ContactPolicy policy, java.util.random.RandomGenerator random) {
        this.db = db;
        this.carts = carts;
        this.policy = policy;
        this.random = random;
        this.reconciler = new Reconciler(this, db);
    }

    void route(Ready message) {
        if (!db.pilot && !db.dlq.consume(DeadLetterQueue.READY, String.valueOf(message.key()), 1, message,
                !DeadLetterQueue.valid(message.key()) || message.expectedRoute() < 0 ? "Invalid ready record" : null)) return;
        Execution e = db.executions.get(message.key());
        if (e == null || e.state != Status.PENDING || e.generation != message.expectedRoute()
                || expired(e)) return;
        for (Channel ch : e.slot.priority()) {
            if (!e.excluded.contains(ch) && policy.allowed(e.cart.user(), ch)) {
                e.route = new Route(e.key, ++e.generation, ch);
                enqueue(e);
                return;
            }
        }
        db.finish(e, Status.SUPPRESSED, "no eligible channel");
    }

    private void enqueue(Execution e) {
        e.state = Status.ROUTED;
        db.wakeAt(e, e.expires);
        db.routes.addLast(e.route);
        db.audit("notification." + e.route.channel().name().toLowerCase(Locale.ROOT),
            e.key + " route=" + e.generation);
    }

    // Shares the claim lock so suppression and a worker claim cannot both win.
    synchronized void suppressSupersededUnclaimed(Cart cart) {
        Execution execution = db.active.get(cart.id());
        if (execution == null || execution.cart.version() >= cart.version()) return;
        switch (execution.state) {
            case PENDING, ROUTED, RETRY_WAIT -> {
                reconciler.forgetWaiting(execution);
                db.finish(execution, Status.SUPPRESSED, "superseded cart activity");
            }
            default -> { /* The current owner retains responsibility. */ }
        }
    }

    synchronized Claim claim(Route route) {
        return claimFrom(route.channel(), route);
    }

    synchronized Claim claimFrom(Channel source, Route route) {
        String topic = source == null ? "notification.unknown" : DeadLetterQueue.topic(source);
        if (!db.pilot && !db.dlq.consume(topic, String.valueOf(route.key()), 1, route,
                !DeadLetterQueue.valid(route.key()) || route.generation() <= 0 || source == null
                    || source != route.channel() ? "Invalid channel record" : null)) return null;
        Execution e = db.executions.get(route.key());
        if (e == null || e.state != Status.ROUTED || !route.equals(e.route) || expired(e)) return null;
        e.state = Status.PROCESSING;
        db.wakeAt(e, db.now().plus(WORKER_LEASE));
        return new Claim(route, ++e.token);
    }

    private boolean expired(Execution e) {
        if (db.now().isBefore(e.expires)) return false;
        db.finish(e, Status.EXPIRED, "deadline passed");
        return true;
    }

    private void defer(Execution e, Instant when, String reason) {
        if (!when.isBefore(e.expires)) {
            db.finish(e, Status.SUPPRESSED, "no time before expiry: " + reason);
            return;
        }
        e.state = Status.RETRY_WAIT;
        ++e.token; // The original worker no longer owns this execution.
        db.wakeAt(e, when);
        db.audit("RETRY_WAIT", e.key + " until=" + Pipeline.display(when) + " " + reason);
    }

    void requeue(Execution e) {
        if (db.pilot) db.publish(e);
        else enqueue(e);
    }

    void complete(Claim claim) {
        if (beginSubmission(claim)) finishSubmission(claim);
    }

    boolean beginSubmission(Claim claim) {
        if (claim == null) return false;
        Execution e = db.executions.get(claim.route().key());
        if (!owns(e, claim, Status.PROCESSING) || expired(e)) return false;
        String user = e.cart.user();
        if ((!db.pilot && db.dlq.blocked(e.cart.id())) || !carts.readable || policy.paused) {
            defer(e, db.now().plus(VALIDATION_RETRY), "validation or campaign pause");
            return false;
        }
        if (!carts.matches(e.cart) || !policy.allowed(user, e.route.channel())) {
            db.finish(e, Status.SUPPRESSED, "cart or policy changed");
            return false;
        }
        if (reconciler.hasOutstanding(user)) {
            reconciler.parkExecution(e);
            return false;
        }
        Instant allowedAt = policy.earliest(user, db.now());
        if (allowedAt.isAfter(db.now())) {
            defer(e, allowedAt, "contact policy");
            return false;
        }
        reconciler.startSubmission(e);
        e.attempts++;
        e.submissionAt = db.now();
        e.preview = "Hi " + user + ", your cart contains " + carts.read(e.cart.id()).items();
        e.state = Status.SENDING;
        db.audit("SENDING", e.key + " simulated attempt " + e.attempts);
        return true;
    }

    private boolean owns(Execution e, Claim claim, Status expected) {
        return e != null && e.state == expected && e.token == claim.token()
            && claim.route().equals(e.route) && db.now().isBefore(e.wake);
    }

    void finishSubmission(Claim claim) {
        Execution e = db.executions.get(claim.route().key());
        if (!owns(e, claim, Status.SENDING)) return;
        Deque<Fault> pending = faults.get(e.key);
        Fault result = pending == null ? null : pending.pollFirst();
        if (result != Fault.AMBIGUOUS) reconciler.release(e);
        if (result == null) {
            recordTrigger(e);
        } else if (result == Fault.AMBIGUOUS) {
            reconciler.markUnknown(e);
        } else {
            reject(e, result);
        }
    }

    void reject(Execution e, Fault result) {
        if (expired(e)) return;
        if (e.attempts >= MAX_ATTEMPTS) {
            db.finish(e, Status.FAILED, "retry budget exhausted");
        } else if (result == Fault.INVALID_DESTINATION) {
            e.excluded.add(e.route.channel());
            if (db.pilot) db.finish(e, Status.FAILED, "pilot has no fallback channel");
            else db.publish(e);
        } else {
            long base = BACKOFF_SECONDS[e.attempts - 1];
            long jitter = base / 5;
            defer(e, db.now().plusSeconds(base + random.nextLong(-jitter, jitter + 1)),
                "retryable fixture");
        }
    }

    void recordTrigger(Execution e) {
        Channel channel = e.route.channel();
        Trigger event = new Trigger(e.key, channel, e.due, e.submissionAt, e.preview);
        if (db.triggers.putIfAbsent(e.key, event) != null)
            throw new IllegalStateException("Duplicate trigger " + e.key);
        policy.record(e.cart.user(), e.submissionAt);
        db.finish(e, Status.WOULD_FIRE, channel + " due=" + Pipeline.display(e.due)
            + " lag=" + Duration.between(e.due, e.submissionAt).getSeconds() + "s  " + event.preview());
    }

    boolean replay(Key key, boolean approved) {
        Execution e = db.executions.get(key);
        if (!approved || e == null || e.state != Status.FAILED || e.replayApproved
                || db.active.containsKey(e.cart.id()) || !db.now().isBefore(e.expires)
                || !carts.readable || policy.paused || reconciler.hasOutstanding(e.cart.user())
                || !carts.matches(e.cart) || db.triggers.containsKey(key)
                || policy.earliest(e.cart.user(), db.now()).isAfter(db.now())) return false;
        boolean allowed = db.pilot ? !e.excluded.contains(Channel.PUSH) && policy.allowed(e.cart.user(), Channel.PUSH)
            : e.slot.priority().stream().anyMatch(ch -> !e.excluded.contains(ch) && policy.allowed(e.cart.user(), ch));
        if (!allowed) return false;
        e.replayApproved = true; // One extra attempt. Never resets attempts or expiry.
        db.active.put(e.cart.id(), e);
        db.publish(e);
        return true;
    }

    // Pilot workers take the row directly. There is no router or dispatch topic.
    synchronized Claim claimPush(Key key) {
        Execution e=db.executions.get(key);
        if (!db.pilot || e==null || e.state!=Status.PENDING || expired(e)) return null;
        db.pendingPush.remove(key);
        e.route=new Route(key,++e.generation,Channel.PUSH);
        e.state=Status.PROCESSING;
        db.wakeAt(e,db.now().plus(WORKER_LEASE));
        return new Claim(e.route,++e.token);
    }

    void drain() {
        if (db.pilot) {
            for (Key key : List.copyOf(db.pendingPush)) complete(claimPush(key));
            return;
        }
        while (!db.ready.isEmpty() || !db.routes.isEmpty()) {
            while (!db.ready.isEmpty()) route(db.ready.removeFirst());
            while (!db.routes.isEmpty()) complete(claim(db.routes.removeFirst()));
        }
    }
}
