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
    final Map<Key,Deque<Fault>> faults = new HashMap<>();

    Dispatcher(RecoveryStore db, CartService carts, ContactPolicy policy) {
        this.db = db;
        this.carts = carts;
        this.policy = policy;
    }

    void route(Ready message) {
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

    Claim claim(Route route) {
        Execution e = db.executions.get(route.key());
        if (e == null || e.state != Status.ROUTED || !route.equals(e.route) || expired(e)) return null;
        e.state = Status.PROCESSING;
        db.wakeAt(e, db.now().plusSeconds(60));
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

    void runTimers() {
        while (!db.timers.isEmpty() && !db.timers.first().wake.isAfter(db.now())) {
            Execution e = db.timers.first();
            if (expired(e)) continue;
            if (e.state == Status.PROCESSING) {
                ++e.token;
                db.audit("LEASE_RECOVERED", e.key);
            } else if (e.state != Status.RETRY_WAIT) {
                throw new IllegalStateException("Unexpected timer state " + e.state);
            }
            if (db.pilot) db.publish(e);
            else enqueue(e);
        }
    }

    void complete(Claim claim) {
        if (claim == null) return;
        Execution e = db.executions.get(claim.route().key());
        if (e == null || e.state != Status.PROCESSING || e.token != claim.token()
                || !claim.route().equals(e.route) || !db.now().isBefore(e.wake) || expired(e)) return;
        String user = e.cart.user();
        Channel channel = e.route.channel();
        if (!carts.readable || policy.paused) {
            defer(e, db.now().plusSeconds(30), "validation unavailable or paused");
            return;
        }
        if (!carts.matches(e.cart) || !policy.allowed(user, channel) || policy.unknown.contains(user)) {
            db.finish(e, Status.SUPPRESSED, "cart or policy changed");
            return;
        }
        Instant allowedAt = policy.earliest(user, db.now());
        if (allowedAt.isAfter(db.now())) {
            defer(e, allowedAt, "contact policy");
            return;
        }

        // Only fixtures can inject synthetic outcomes. No real send exists here.
        Deque<Fault> pending = faults.get(e.key);
        Fault result = pending == null ? null : pending.pollFirst();
        e.attempts++;
        if (result != null) {
            db.audit("INJECTED", e.key + " " + result);
            if (result == Fault.AMBIGUOUS) {
                policy.unknown.add(user);
                db.finish(e, Status.UNKNOWN, "no automatic replay or fallback");
            } else if (e.attempts > BACKOFF_SECONDS.length) {
                db.finish(e, Status.FAILED, "retry budget exhausted");
            } else if (result == Fault.INVALID_DESTINATION && db.pilot) {
                db.finish(e,Status.FAILED,"pilot has no fallback channel");
            } else if (result == Fault.INVALID_DESTINATION) {
                e.excluded.add(channel);
                db.publish(e);
            } else {
                defer(e, db.now().plusSeconds(BACKOFF_SECONDS[e.attempts-1]), "retryable fixture");
            }
            return;
        }

        Trigger event = new Trigger(e.key, channel, e.due, db.now(),
            "Hi " + user + ", your cart contains " + carts.read(e.cart.id()).items());
        if (db.triggers.putIfAbsent(e.key, event) != null)
            throw new IllegalStateException("Duplicate trigger " + e.key);
        policy.record(user, db.now());
        db.finish(e, Status.WOULD_FIRE, channel + " due=" + Pipeline.display(e.due)
            + " lag=" + Duration.between(e.due, db.now()).getSeconds() + "s  " + event.preview());
    }

    // Pilot workers take the row directly. There is no router or dispatch topic.
    Claim claimPush(Key key) {
        Execution e=db.executions.get(key);
        if (!db.pilot || e==null || e.state!=Status.PENDING || expired(e)) return null;
        db.pendingPush.remove(key);
        e.route=new Route(key,++e.generation,Channel.PUSH);
        e.state=Status.PROCESSING;
        db.wakeAt(e,db.now().plusSeconds(60));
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
