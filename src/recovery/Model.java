package recovery;

import java.time.*;
import java.util.*;

final class Model {
    enum State { ACTIVE, EMPTY, RESUMED, CHECKOUT, PAYMENT_FAILED, PURCHASED, RETIRED }
    enum Channel { PUSH, EMAIL, SMS }
    enum Status { PENDING, ROUTED, PROCESSING, SENDING, RETRY_WAIT, WOULD_FIRE, SUPPRESSED, EXPIRED, UNKNOWN, FAILED }
    enum Fault { RETRYABLE, INVALID_DESTINATION, AMBIGUOUS }

    record Cart(String id, String user, long version, long revision, Instant editedAt,
                State state, Map<String, Integer> items) {
        Cart { items = Collections.unmodifiableMap(new TreeMap<>(items)); }
        boolean eligible() { return user != null && (state == State.ACTIVE || state == State.PAYMENT_FAILED) && !items.isEmpty(); }
        boolean terminal() { return state == State.PURCHASED || state == State.RETIRED; }
    }

    // Logical identity never changes on redelivery, retry, lease loss or channel fallback.
    record Key(String cart, long version, int position) {
        @Override public String toString() { return cart + "/v" + version + "/#" + position; }
    }
    record Abandonment(String cart, long version, long revision, Instant threshold, Instant observed) {}
    record Ready(Key key, int expectedRoute) {}
    record Route(Key key, int generation, Channel channel) {}
    record Claim(Route route, long token) {}
    record Trigger(Key key, Channel channel, Instant due, Instant at, String preview) {}
    record Audit(Instant at, String type, String detail) {}

    record Slot(Duration offset, Duration grace, List<Channel> priority) {
        Slot {
            priority = List.copyOf(priority);
            if (offset.isNegative() || offset.isZero() || grace.isNegative() || grace.isZero()
                    || priority.isEmpty()) throw new IllegalArgumentException("Invalid reminder slot");
        }
    }
    // Normalize all configured delays to offsets from the qualifying edit.
    record Schedule(Duration inactivity, List<Slot> slots) {
        Schedule {
            slots = List.copyOf(slots);
            if (slots.isEmpty()) throw new IllegalArgumentException("No slots");
            if (inactivity.isNegative() || inactivity.isZero() || inactivity.compareTo(slots.get(0).offset()) > 0)
                throw new IllegalArgumentException("Invalid inactivity threshold");
            for (int i = 1; i < slots.size(); i++)
                if (slots.get(i).offset().compareTo(slots.get(i-1).offset()) <= 0)
                    throw new IllegalArgumentException("Offsets must increase");
        }
        static Schedule defaults() { return minutes(30, 60, 1440); }
        static Schedule afterAbandonment(long threshold, long... delays) {
            long[] offsets = java.util.Arrays.stream(delays).map(d -> Math.addExact(threshold,d)).toArray();
            return new Schedule(Duration.ofMinutes(threshold), minutes(offsets).slots());
        }
        static Schedule minutes(long... offsets) {
            var slots = new ArrayList<Slot>();
            for (int i = 0; i < offsets.length; i++) {
                var order = switch (i) {
                    case 0 -> List.of(Channel.PUSH, Channel.EMAIL);
                    case 1 -> List.of(Channel.EMAIL, Channel.PUSH);
                    default -> List.of(Channel.EMAIL, Channel.SMS);
                };
                slots.add(new Slot(Duration.ofMinutes(offsets[i]),
                    Duration.ofMinutes(i < 2 ? 30 : 360), order));
            }
            if (slots.isEmpty()) throw new IllegalArgumentException("Missing offsets");
            return new Schedule(slots.get(0).offset(), slots);
        }
    }
}
