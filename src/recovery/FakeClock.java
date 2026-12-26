package recovery;

import java.time.*;
import java.util.Objects;

/** A monotonic test clock. All views share the same timeline. */
public final class FakeClock extends Clock {
    private static final class Timeline {
        Instant now;
        Timeline(Instant initial) { now = Objects.requireNonNull(initial); }
    }
    private final Timeline timeline;
    private final ZoneId zone;

    public FakeClock(Instant initial) { this(new Timeline(initial), ZoneOffset.UTC); }

    private FakeClock(Timeline timeline, ZoneId zone) {
        this.timeline = timeline;
        this.zone = Objects.requireNonNull(zone);
    }

    @Override public Instant instant() { return timeline.now; }
    @Override public ZoneId getZone() { return zone; }
    @Override public FakeClock withZone(ZoneId zone) { return new FakeClock(timeline, zone); }

    public void moveTo(Instant target) {
        if (target.isBefore(instant())) throw new IllegalArgumentException("Clock cannot go backwards");
        timeline.now = target;
    }
}
