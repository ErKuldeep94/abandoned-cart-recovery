package recovery;

import java.time.*;
import java.util.*;
import static recovery.Model.*;

/** Policy is shared across carts for the same shopper. No external contact data. */
final class ContactPolicy {

    final Map<String,Set<Channel>> permissions = new HashMap<>();
    final Map<String,List<Instant>> contacts = new HashMap<>();
    private static final Duration CONTACT_GAP = Duration.ofMinutes(30);
    private static final Duration DAY = Duration.ofDays(1);
    private static final Duration WEEK = Duration.ofDays(7);
    private static final int DAILY_LIMIT = 3;
    private static final int WEEKLY_LIMIT = 5;
    boolean paused;
    int holdoutPercent;


    // One policy instance models a single experiment for the lifetime of this run.
    private final Map<String,Boolean> assignments = new HashMap<>();
    boolean assignment(String user) {
        return user != null && assignments.computeIfAbsent(user, this::control);
    }

    boolean control(String user) {
        return user != null && Math.floorMod(("experiment-v1/" + user).hashCode(),100) < holdoutPercent;
    }
    boolean allowed(String user, Channel channel) {
        return permissions.getOrDefault(user, Set.of(Channel.PUSH, Channel.EMAIL)).contains(channel);
    }

    // Sliding windows are half-open. A contact at exactly +30 minutes is allowed.
    Instant earliest(String user, Instant now) {
        List<Instant> history = contacts.getOrDefault(user, List.of());
        Instant next = now;
        int n = history.size();
        if (n >= 1) next = later(next, history.get(n-1).plus(CONTACT_GAP));
        if (n >= DAILY_LIMIT) next = later(next, history.get(n-DAILY_LIMIT).plus(DAY));
        if (n >= WEEKLY_LIMIT) next = later(next, history.get(n-WEEKLY_LIMIT).plus(WEEK));
        return next;
    }
    void record(String user, Instant now) {
        List<Instant> history = contacts.computeIfAbsent(user, k -> new ArrayList<>());
        int index = Collections.binarySearch(history, now);
        history.add(index < 0 ? -index - 1 : index, now);
    }
    private Instant later(Instant a, Instant b) { return a.isAfter(b) ? a : b; }
}
