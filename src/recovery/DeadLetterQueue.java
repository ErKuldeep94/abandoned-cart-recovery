package recovery;

import java.time.Instant;
import java.util.*;
import static recovery.Model.*;

/** One simulated partition per topic. A quarantine and its offset advance
 * are one serial event-loop step. Entries hold fixtures, never provider calls. */
final class DeadLetterQueue {
    static final String CART = "cart.changed";
    static final String READY = "notification.ready";
    record Entry(String topic, int partition, long offset, String key, int schema,
                 Object payload, String reason, Instant at) {
        String destination() { return topic + ".dlq"; }
    }
    private final RecoveryStore db;
    private final Map<String,Long> offsets = new HashMap<>();
    private final Set<Entry> pending = new LinkedHashSet<>();
    private final Map<String,Integer> holds = new HashMap<>();
    private boolean paused;

    DeadLetterQueue(RecoveryStore db) { this.db = db; }
    List<Entry> entries() { return List.copyOf(pending); }
    boolean blocked(String cart) { return paused || holds.containsKey(cart); }
    boolean paused() { return paused; }

    boolean consume(String topic, String key, int schema, Object payload, String error) {
        long offset = offsets.merge(topic, 1L, Long::sum) - 1;
        if (schema != 1) error = "Unsupported schema " + schema;
        if (error == null) return true;
        Entry entry = new Entry(topic, 0, offset, key, schema, payload, error, db.now());
        pending.add(entry);
        if (topic.equals(CART)) {
            if (key == null || key.isBlank()) paused = true;
            else holds.merge(key, 1, Integer::sum);
        }
        db.audit("DLQ", entry.destination() + " offset=" + offset + " " + error);
        return false;
    }

    // An operator supplies a correction. Rebuild from the current authoritative
    // snapshot if the bad revision has already been superseded.
    boolean replayCart(Entry entry, Cart correction, CartService carts, PlanningConsumer planner) {
        if (!pending.contains(entry) || !CART.equals(entry.topic()) || !carts.readable
                || PlanningConsumer.invalid(correction) != null) return false;
        String key = entry.key();
        boolean identified = key != null && !key.isBlank();
        if (identified && !key.equals(correction.id())) return false;
        if (entry.payload() instanceof Cart original && original.revision() > 0
                && correction.revision() != original.revision()) return false;
        Cart live = carts.read(correction.id());
        if (live == null || live.revision() < correction.revision()
                || (live.revision() == correction.revision() && !live.equals(correction))) return false;
        planner.restore(live);
        pending.remove(entry);
        if (identified) holds.compute(key, (k,n) -> n == 1 ? null : n-1);
        else paused = false;
        db.audit("DLQ_REPAIRED", live.id() + " rev" + live.revision());
        return true;
    }

    boolean replayNotification(Entry entry, Object corrected, Dispatcher workers) {
        if (!pending.contains(entry) || CART.equals(entry.topic()) || db.pilot) return false;
        if (corrected instanceof Ready ready && READY.equals(entry.topic())
                && valid(ready.key()) && ready.expectedRoute() >= 0
                && ready.key().toString().equals(entry.key())) {
            if (!workers.route(ready)) return false;
        } else if (corrected instanceof Route route && valid(route.key()) && route.generation() > 0
                && route.channel() != null && topic(route.channel()).equals(entry.topic())
                && route.key().toString().equals(entry.key())) {
            Claim claim = workers.claim(route);
            if (claim == null) return false;
            workers.complete(claim);
        } else return false;
        pending.remove(entry);
        db.audit("DLQ_REPAIRED", entry.key());
        return true;
    }
    static boolean valid(Key key) {
        return key != null && key.cart() != null && !key.cart().isBlank()
            && key.version() > 0 && key.position() > 0;
    }
    static String topic(Channel channel) {
        return "notification." + channel.name().toLowerCase(Locale.ROOT);
    }
}
