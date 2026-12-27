package recovery;

import static org.junit.jupiter.api.Assertions.*;

import static recovery.Model.*;
import static recovery.Pipeline.START;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.*;

@org.junit.jupiter.api.TestMethodOrder(org.junit.jupiter.api.MethodOrderer.DisplayName.class)
public final class RecoveryTest {
    private static final Key FIRST = new Key("C", 1, 1);

    // Select the midpoint of the jitter range for repeatable retry timestamps.
    private static Pipeline deterministicPipeline() {
        return deterministicPipeline((origin, bound) -> origin + (bound - origin) / 2);
    }

    private static Pipeline deterministicPipeline(java.util.function.LongBinaryOperator jitter) {
        var random =
                new Random(0) {
                    @Override
                    public long nextLong(long origin, long bound) {
                        return jitter.applyAsLong(origin, bound);
                    }
                };
        return new Pipeline(Schedule.defaults(), random);
    }

    private static long[] triggerSeconds(Pipeline p) {
        return p.db.triggers.values().stream()
                .mapToLong(t -> java.time.Duration.between(START, t.at()).getSeconds())
                .toArray();
    }

    private static boolean insideWindow(Pipeline p, Trigger trigger) {
        var job = p.db.executions.get(trigger.key());
        return trigger.at().getNano() == START.getNano()
                && !trigger.at().isBefore(job.due)
                && trigger.at().isBefore(job.expires);
    }

    @Test
    @DisplayName("01  No cart on read; zero quantity does not create a cart")
    void readAndZeroQuantityDoNotCreateCart() {
        Pipeline p = new Pipeline();
        assertTrue(
                p.carts.read("C") == null && p.carts.put("C", "U", "A", 0) == null, "phantom cart");
        p.advance(90000);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
    }

    @Test
    @DisplayName("02  Threshold boundaries, three exact slots, no fourth")
    void threeDeadlinesFireExactlyOnce() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();

        long[] slots = {1800, 3600, 86400};
        for (int i = 0; i < slots.length; i++) {
            p.advance(slots[i] - 1);
            assertArrayEquals(Arrays.copyOf(slots, i), triggerSeconds(p));
            assertTrue(
                    p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                    "Trigger outside its slot");
            p.advance(slots[i]);
            assertArrayEquals(Arrays.copyOf(slots, i + 1), triggerSeconds(p));
            assertTrue(
                    p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                    "Trigger outside its slot");
            p.advance(slots[i] + 1);
            assertArrayEquals(Arrays.copyOf(slots, i + 1), triggerSeconds(p));
            assertTrue(
                    p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                    "Trigger outside its slot");
        }
        p.advance(200000);
        assertArrayEquals(slots, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        assertTrue(
                p.db.facts.size() == 1
                        && p.db.recoveryTimers.isEmpty()
                        && p.db.retries.isEmpty()
                        && p.db.deadlines.isEmpty(),
                "extra work");
    }

    @Test
    @DisplayName("03  C101 at 10:50, 11:20 and tomorrow 10:20")
    void c101FollowsLastEdit() {
        Pipeline p = new Pipeline();
        p.carts.put("C101", "U101", "SKU101", 1);
        p.advance(600);
        p.carts.put("C101", "U101", "SKU102", 1);
        p.advance(900);
        p.carts.put("C101", "U101", "SKU101", 2);
        p.advance(1200);
        p.carts.put("C101", "U101", "SKU102", 0);
        p.advance(2999);
        p.db.audit("CHECK", "triggers before threshold=" + p.db.triggers.size());
        p.advance(3000);

        p.advance(172800);

        assertArrayEquals(new long[] {3000, 4800, 87600}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        assertTrue(p.db.facts.get(0).version() == 4 && p.db.facts.size() == 1, "wrong fact");
        assertTrue(
                p.db.triggers.values().iterator().next().preview().contains("SKU101=2"), "preview");
    }

    @Test
    @DisplayName("04  Checkout after claim suppresses email with no attempt")
    void checkoutAfterClaimSuppressesEmail() {
        Pipeline p = new Pipeline();
        p.carts.put("C101", "U101", "SKU101", 1);
        p.advance(600);
        p.carts.put("C101", "U101", "SKU102", 1);
        p.advance(900);
        p.carts.put("C101", "U101", "SKU101", 2);
        p.advance(1200);
        p.carts.put("C101", "U101", "SKU102", 0);
        p.advance(2999);
        p.db.audit("CHECK", "triggers before threshold=" + p.db.triggers.size());
        p.advance(3000);

        p.jump(4800); // 11:20. Pause between claim and final authorization.
        p.scheduler.runDue();
        p.workers.route(p.db.ready.removeFirst());
        Claim claim = p.workers.claim(p.db.routes.removeFirst());
        p.carts.transition("C101", State.CHECKOUT);
        p.db.audit("CHECKOUT", "block committed, event still queued");
        p.workers.complete(claim);
        p.advance(4860);
        p.carts.transition("C101", State.PURCHASED);

        p.advance(172800);
        assertArrayEquals(new long[] {3000}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        var second = p.db.executions.get(new Key("C101", 4, 2));
        assertTrue(
                second.state == Status.SUPPRESSED && second.attempts == 0, "missing suppression");
        assertTrue(p.db.executions.size() == 2 && p.db.deadlines.isEmpty(), "third reminder");
    }

    @Test
    @DisplayName("05  Edit resets timer, duplicate and older snapshots cannot rewind")
    void staleSnapshotsCannotRewindDeadline() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        Cart first = p.carts.read("C");
        p.advance(1200);
        Cart second = p.carts.put("C", "U", "A", 2);
        p.ingest();
        // A duplicate is harmless. The last event received must be the stale one.
        p.planner.accept(second);
        p.planner.accept(first);
        p.advance(1800);
        assertTrue(p.db.triggers.isEmpty(), "The first edit's deadline is obsolete");
        assertTrue(p.db.facts.isEmpty(), "stale fact");

        // Never redeliver the second event to repair a plan that was incorrectly rewound.
        p.advance(3000);
        long[] firstSlot = triggerSeconds(p);
        p.advance(87600);
        assertAll(
                () -> assertArrayEquals(new long[] {3000, 4800, 87600}, triggerSeconds(p)),
                () -> assertArrayEquals(new long[] {3000}, firstSlot),
                () -> assertEquals(second, p.db.plans.get("C").cart),
                () -> assertEquals(1, p.db.facts.size()),
                () -> assertEquals(List.of(second.revision()),
                        p.db.facts.stream().map(Abandonment::revision).toList()),
                () -> assertEquals(
                        Set.of(new Key("C", 2, 1), new Key("C", 2, 2), new Key("C", 2, 3)),
                        p.db.triggers.keySet()),
                () -> assertTrue(p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t))));
    }

    @Test
    @DisplayName("06  Read and same quantity preserve original deadline")
    void unchangedQuantityPreservesDeadline() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.advance(1200);
        p.carts.read("C");
        p.carts.put("C", "U", "A", 1);
        p.advance(1800);
        assertArrayEquals(new long[] {1800}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("07  RESUMED stops the sequence before first slot")
    void resumeStopsSequence() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.advance(1799);
        p.carts.transition("C", State.RESUMED);
        p.advance(200000);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        assertTrue(p.db.facts.isEmpty(), "unexpected abandonment");
    }

    @Test
    @DisplayName("08  EMPTY stops the sequence before first slot")
    void emptyCartStopsSequence() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.advance(1799);
        p.carts.transition("C", State.EMPTY);
        p.advance(200000);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        assertTrue(p.db.facts.isEmpty(), "unexpected abandonment");
    }

    @Test
    @DisplayName("09  CHECKOUT stops the sequence before first slot")
    void checkoutStopsSequence() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.advance(1799);
        p.carts.transition("C", State.CHECKOUT);
        p.advance(200000);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        assertTrue(p.db.facts.isEmpty(), "unexpected abandonment");
    }

    @Test
    @DisplayName("10  PURCHASED stops the sequence before first slot")
    void purchaseStopsSequence() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.advance(1799);
        p.carts.transition("C", State.PURCHASED);
        p.advance(200000);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        assertTrue(p.db.facts.isEmpty(), "unexpected abandonment");
    }

    @Test
    @DisplayName("11  RETIRED stops the sequence before first slot")
    void retirementStopsSequence() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.advance(1799);
        p.carts.transition("C", State.RETIRED);
        p.advance(200000);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        assertTrue(p.db.facts.isEmpty(), "unexpected abandonment");
    }

    @Test
    @DisplayName("12  Resume remains paused until a genuine edit")
    void resumeRequiresNewEdit() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.carts.transition("C", State.RESUMED);
        p.advance(4000);
        p.carts.put("C", "U", "A", 2);
        p.advance(5800);
        assertArrayEquals(new long[] {5800}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("13  10:29 edit delayed until 10:31 invalidates 10:30 fact")
    void delayedEditInvalidatesAbandonment() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.jump(1740);
        p.carts.put("C", "U", "A", 2);
        p.jump(1800);
        p.scheduler.runDue();
        assertTrue(p.db.facts.isEmpty() && p.db.ready.isEmpty(), "false abandonment");
        p.jump(1860);
        p.advance(3540);
        assertArrayEquals(new long[] {3540}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("14  Claim lost for 30 seconds, late scheduler cannot commit twice")
    void expiredSchedulerCannotCommitTwice() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.jump(1800);
        var lost = p.scheduler.claim();
        p.advance(1829);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        p.advance(1830);
        p.scheduler.complete(lost);
        assertArrayEquals(new long[] {1830}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        assertTrue(p.db.facts.size() == 1, "duplicate fact");
    }

    @Test
    @DisplayName("15  Edit while scheduler is validating invalidates claim")
    void editInvalidatesSchedulerClaim() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.jump(1800);
        var old = p.scheduler.claim();
        p.carts.put("C", "U", "A", 2);
        p.ingest();
        p.scheduler.complete(old);
        p.advance(3600);
        assertArrayEquals(new long[] {3600}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("16  Duplicate ready event and channel event create one attempt")
    void duplicateEventsCreateOneAttempt() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.jump(1800);
        p.scheduler.runDue();
        p.workers.route(p.db.ready.removeFirst());
        Route route = p.db.routes.removeFirst();
        p.workers.route(new Ready(FIRST, 0));
        p.db.routes.add(route);
        p.db.routes.add(route);
        p.tick();
        assertArrayEquals(new long[] {1800}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        assertTrue(
                p.db.executions.get(FIRST).attempts == 1
                        && p.db.executions.get(FIRST).generation == 1,
                "duplicate");
    }

    @Test
    @DisplayName("17  Expired worker loses lease and cannot finalize")
    void expiredWorkerCannotFinalize() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.jump(1800);
        p.scheduler.runDue();
        p.workers.route(p.db.ready.removeFirst());
        Route route = p.db.routes.removeFirst();
        Claim old = p.workers.claim(route);
        assertTrue(old != null && p.workers.claim(route) == null, "two owners");
        p.jump(1860);
        p.watcher.runDue();
        Claim fresh = p.workers.claim(p.db.routes.remove());
        assertTrue(fresh.token() > old.token(), "fence");
        p.workers.complete(old);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        p.workers.complete(fresh);
        assertArrayEquals(new long[] {1860}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("18  Outage skips missed slots and retains absolute day deadline")
    void outageSkipsMissedSlots() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.jump(3900);
        p.tick();
        assertArrayEquals(new long[] {3900}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        assertTrue(p.db.triggers.containsKey(new Key("C", 1, 2)), "wrong overdue position");
        p.advance(86400);
        assertArrayEquals(new long[] {3900, 86400}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("19  Exact final expiry is excluded")
    void finalExpiryIsExclusive() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.jump(108000);
        p.tick();
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        assertTrue(p.db.executions.isEmpty(), "expired work");
    }

    @Test
    @DisplayName("20  Deferred retry releases worker and retains key and contact spacing")
    void retryPreservesKeyAndSpacing() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.workers.faults.put(FIRST, new ArrayDeque<>(List.of(Fault.RETRYABLE)));
        p.advance(1800);
        assertEquals(Status.RETRY_WAIT, p.db.executions.get(FIRST).state, "worker still held");
        p.advance(1829);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        p.advance(1830);
        assertArrayEquals(new long[] {1830}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        p.advance(3600);
        assertArrayEquals(new long[] {1830}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        p.advance(3630);
        assertArrayEquals(new long[] {1830, 3630}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        assertTrue(p.db.executions.get(FIRST).attempts == 2, "lost retry identity");
    }

    @Test
    @DisplayName("21  Definitive rejection permits fallback and fences stale push")
    void rejectionAllowsFallback() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.workers.faults.put(FIRST, new ArrayDeque<>(List.of(Fault.INVALID_DESTINATION)));
        p.jump(1800);
        p.scheduler.runDue();
        p.workers.route(p.db.ready.removeFirst());
        Route old = p.db.routes.removeFirst();
        p.workers.complete(p.workers.claim(old));
        p.workers.route(p.db.ready.removeFirst());
        assertTrue(p.workers.claim(old) == null, "stale route");
        p.tick();
        assertArrayEquals(new long[] {1800}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        assertEquals(Channel.EMAIL, p.db.triggers.get(FIRST).channel(), "fallback");
    }

    @Test
    @DisplayName("22  Ambiguous result blocks blind fallback and later contacts")
    void ambiguousResultBlocksFallback() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.workers.faults.put(FIRST, new ArrayDeque<>(List.of(Fault.AMBIGUOUS)));
        p.advance(90000);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        assertEquals(Status.UNKNOWN, p.db.executions.get(FIRST).state, "uncertain outcome");
    }

    @Test
    @DisplayName("23  Retry exhaustion preserves failed record")
    void retryExhaustionRetainsFailure() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.workers.faults.put(FIRST, new ArrayDeque<>(Collections.nCopies(5, Fault.RETRYABLE)));
        p.advance(3150);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        assertTrue(
                p.db.executions.get(FIRST).state == Status.FAILED
                        && p.db.executions.get(FIRST).attempts == 5,
                "budget");
    }

    @Test
    @DisplayName("24  Opt-out during retry prevents another attempt")
    void optOutStopsRetry() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.workers.faults.put(FIRST, new ArrayDeque<>(List.of(Fault.RETRYABLE)));
        p.advance(1800);
        p.policy.permissions.put("U", Set.of());
        p.advance(1830);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        assertTrue(p.db.executions.get(FIRST).attempts == 1, "retry after opt-out");
    }

    @Test
    @DisplayName("25  Two carts for the same shopper share the contact limit")
    void cartsShareContactLimit() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.carts.put("D", "U", "B", 1);
        p.advance(1800);
        assertArrayEquals(new long[] {1800}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("26  Guest waits for login; duplicate merge does not add twice")
    void guestMergeIsIdempotent() {
        Pipeline p = new Pipeline();
        p.carts.put("G", null, "A", 1);
        p.advance(3600);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        p.carts.merge("G", "C", "U");
        p.carts.merge("G", "C", "U");
        p.advance(5400);
        assertArrayEquals(new long[] {5400}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        assertTrue(p.carts.read("C").items().get("A") == 1, "duplicate merge");
    }

    @Test
    @DisplayName("27  Control records a fact without dispatch")
    void controlSkipsDispatch() {
        Pipeline p = new Pipeline();
        p.policy.holdoutPercent = 100;
        p.carts.put("C", "U", "A", 1);
        p.advance(90000);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        assertTrue(p.db.facts.size() == 1 && p.db.executions.isEmpty(), "holdout");
    }

    @Test
    @DisplayName("28  Unavailable authority defers confirmation")
    void authorityOutageDefersConfirmation() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.carts.readable = false;
        p.advance(1800);
        assertTrue(p.db.facts.isEmpty(), "unconfirmed fact");
        p.carts.readable = true;
        p.advance(1830);
        assertArrayEquals(new long[] {1830}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("29  Custom inactivity window and offsets")
    void customScheduleHonorsOffsets() {
        Pipeline p = new Pipeline(Schedule.minutes(5, 45));
        p.carts.put("C", "U", "A", 1);
        p.advance(10000);
        assertArrayEquals(new long[] {300, 2700}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("30  Third position remains anchored to the edit across midnight")
    void thirdSlotRemainsAnchored() {
        Pipeline p = new Pipeline(Schedule.minutes(30, 60, 1050));
        p.carts.put("C", "U", "A", 1);
        p.advance(63000);
        assertArrayEquals(new long[] {1800, 3600, 63000}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("31  23:00 edit triggers at 23:30, midnight and 23:00 next day")
    void lateEditCrossesMidnight() {
        Pipeline p = new Pipeline();
        p.jump(46800);
        p.carts.put("C", "U", "A", 1);
        p.advance(48599);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        p.advance(48600);
        assertArrayEquals(new long[] {48600}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        p.advance(133200);
        assertArrayEquals(new long[] {48600, 50400, 133200}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("32  Checkout across midnight blocks later positions")
    void checkoutAcrossMidnightBlocksReminders() {
        Pipeline p = new Pipeline();
        p.jump(46800);
        p.carts.put("C", "U", "A", 1);
        p.advance(50000);
        p.carts.transition("C", State.CHECKOUT);
        p.advance(135000);
        assertArrayEquals(new long[] {48600}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("33  PENDING expires without a router and frees the next position")
    void pendingExpiresWithoutRouter() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.jump(1800);
        p.scheduler.runDue();
        assertEquals(Status.PENDING, p.db.executions.get(FIRST).state, "pending");
        p.jump(3600);
        p.tick();
        assertArrayEquals(new long[] {3600}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        assertEquals(Status.EXPIRED, p.db.executions.get(FIRST).state, "pending stuck");
    }

    @Test
    @DisplayName("34  ROUTED expires without a worker and late delivery is harmless")
    void routedExpiresWithoutWorker() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.jump(1800);
        p.scheduler.runDue();
        p.workers.route(p.db.ready.removeFirst());
        Route old = p.db.routes.removeFirst();
        p.jump(3600);
        p.tick();
        assertTrue(
                p.db.executions.get(FIRST).state == Status.EXPIRED && p.workers.claim(old) == null,
                "stale route");
        assertArrayEquals(new long[] {3600}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("35  New slot cleans up expired work even if the watcher is delayed")
    void schedulerCleansExpiredWork() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.jump(1800);
        p.scheduler.runDue();
        p.workers.route(p.db.ready.removeFirst());
        Route old = p.db.routes.removeFirst();
        p.jump(3600);
        p.scheduler.runDue();
        assertTrue(
                p.workers.claim(old) == null && p.db.executions.get(FIRST).state == Status.EXPIRED,
                "inline expiry");
        p.workers.drain();
        assertArrayEquals(new long[] {3600}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("36  Only a matching confirmed failure restarts the full window once")
    void paymentFailureResetsWindowOnce() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.carts.transition("C", State.CHECKOUT);
        p.advance(2000);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        assertTrue(!p.carts.confirmedFailure("C", 1), "stale payment result");
        assertTrue(p.carts.confirmedFailure("C", 2), "matching failure");
        p.ingest();
        p.planner.accept(p.carts.read("C"));
        assertTrue(!p.carts.confirmedFailure("C", 2), "duplicate result");
        assertTrue(
                p.db.log.stream().filter(a -> a.type().equals("PAYMENT_WINDOW_RESET")).count() == 1,
                "handoff");
        p.advance(3799);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        p.advance(3800);
        assertArrayEquals(new long[] {3800}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        assertTrue(p.db.triggers.containsKey(new Key("C", 2, 1)), "new version");
    }

    @Test
    @DisplayName("37  Late confirmation preserves the original second deadline")
    void lateConfirmationKeepsDeadline() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.jump(1920);
        p.tick();
        assertArrayEquals(new long[] {1920}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        p.advance(3600);
        assertArrayEquals(new long[] {1920}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        assertTrue(
                p.db.executions.get(new Key("C", 1, 2)).due.equals(START.plusSeconds(3600)),
                "deadline shifted");
        p.advance(3720);
        assertArrayEquals(new long[] {1920, 3720}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName(
            "38  After-abandonment offsets 30, 60, 1440 translate to edit offsets 60, 90, 1470")
    void abandonmentOffsetsTranslateToEditOffsets() {
        Pipeline p = new Pipeline(Schedule.afterAbandonment(30, 30, 60, 1440));
        p.carts.put("C", "U", "A", 1);
        p.advance(1800);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        assertTrue(
                p.db.facts.size() == 1 && p.db.executions.isEmpty(),
                "must confirm before dispatch");
        p.advance(3599);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        p.advance(88200);
        assertArrayEquals(new long[] {3600, 5400, 88200}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        assertTrue(p.db.facts.size() == 1, "duplicate abandonment");
    }

    @Test
    @DisplayName("39  All 1440 edit minutes have the same three offsets and one abandonment")
    void everyEditMinuteKeepsThreeSlots() {
        for (int m = 0; m < 1440; m++) {
            Pipeline p = new Pipeline();
            long start = m * 60L;
            p.jump(start);
            p.carts.put("C", "U" + m, "A", 1);
            p.advance(start + 36 * 3600);
            assertArrayEquals(
                    new long[] {start + 1800, start + 3600, start + 86400}, triggerSeconds(p));
            assertTrue(
                    p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                    "Trigger outside its slot");
            assertTrue(p.db.facts.size() == 1, "count at " + m);
        }
    }

    @Test
    @DisplayName("40  Guest merge keeps the larger quantity instead of adding it twice")
    void mergeKeepsLargerQuantity() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.carts.put("C", "U", "A", 4);
        p.carts.put("G", null, "A", 3);
        p.carts.merge("G", "C", "U");
        assertTrue(p.carts.read("C").items().get("A") == 4, "quantity");
    }

    @Test
    @DisplayName("41  Stale payment failure cannot release a newer checkout")
    void staleFailureCannotReleaseCheckout() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.carts.transition("C", State.CHECKOUT);
        assertTrue(p.carts.confirmedFailure("C", 2), "first failure");
        p.carts.transition("C", State.CHECKOUT);
        assertTrue(!p.carts.confirmedFailure("C", 2), "old checkout");
        p.advance(86400);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
    }

    @Test
    @DisplayName("42  Pilot claims push directly without publishing dispatch messages")
    void pilotClaimsDirectly() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.db.pilot = true;
        p.advance(90000);
        assertArrayEquals(new long[] {1800, 3600, 86400}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> t.channel() == Channel.PUSH),
                "pilot routes");
        assertTrue(
                p.db.log.stream().noneMatch(a -> a.type().startsWith("notification.")),
                "pilot topic");
    }

    @Test
    @DisplayName("43  Pilot lease recovery fences the previous worker and retries in the database")
    void pilotRecoversLostLease() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.db.pilot = true;
        p.workers.faults.put(FIRST, new ArrayDeque<>(List.of(Fault.RETRYABLE)));
        p.jump(1800);
        p.scheduler.runDue();
        Claim first = p.workers.claimPush(FIRST);
        p.advance(1860);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        p.workers.complete(first);
        p.advance(1890);
        assertArrayEquals(new long[] {1890}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        assertTrue(p.db.executions.get(FIRST).attempts == 2, "pilot retry");
    }

    @Test
    @DisplayName("44  Pilot permanently rejected push never falls back to another channel")
    void pilotDisablesFallback() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.db.pilot = true;
        p.workers.faults.put(FIRST, new ArrayDeque<>(List.of(Fault.INVALID_DESTINATION)));
        p.advance(1800);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        assertEquals(Status.FAILED, p.db.executions.get(FIRST).state, "failed push");
        assertTrue(!p.workers.replay(FIRST, true), "replayed a known invalid push destination");
    }

    @Test
    @DisplayName("45  An edit before midnight resets the first deadline")
    void midnightEditResetsDeadline() {
        Pipeline p = new Pipeline();
        p.jump(46800);
        p.carts.put("C", "U", "A", 1);
        p.advance(48000);
        p.carts.put("C", "U", "A", 2);
        p.advance(49799);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        p.advance(49800);
        assertArrayEquals(new long[] {49800}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("46  A purchased cart ignores a late failure for its closed checkout")
    void purchasedCartIgnoresFailure() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.carts.transition("C", State.CHECKOUT);
        p.carts.transition("C", State.PURCHASED);
        assertTrue(!p.carts.confirmedFailure("C", 2), "reopened");
        p.advance(90000);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
    }

    @Test
    @DisplayName("47  A cart edit wins a tie with its previous deadline")
    void editWinsDeadlineTie() {
        Pipeline p =
                Scenario.run(
                        List.of(
                                "0 PUT A U S 1",
                                "1800 PUT A U S 2",
                                "1800 CHECK 0 0",
                                "3599 CHECK 0 0",
                                "3600 EXPECT A 2 1 PUSH"),
                        Schedule.defaults());
        assertArrayEquals(new long[] {3600}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("48  Checkout at a due instant suppresses all subsequent slots")
    void checkoutWinsDeadlineTie() {
        Pipeline p =
                Scenario.run(
                        List.of(
                                "0 PUT C U S 1",
                                "3600 CHECKOUT C",
                                "3600 CHECK 1 1",
                                "3660 PURCHASE C",
                                "172800 CHECK 1 1"),
                        Schedule.defaults());
        assertArrayEquals(new long[] {1800}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("49  Simultaneous deadlines for distinct shoppers include both triggers")
    void simultaneousShopperDeadlinesFire() {
        Pipeline p =
                Scenario.run(
                        List.of(
                                "0 PUT C U A 1",
                                "0 PUT B V A 1",
                                "1800 CHECK 2 2",
                                "1800 EXPECT C 1 1 PUSH",
                                "1800 EXPECT B 1 1 PUSH"),
                        Schedule.defaults());
        assertArrayEquals(new long[] {1800, 1800}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("50  Consent changes at the last slot select SMS only when permitted")
    void smsRequiresConsent() {
        Pipeline p =
                Scenario.run(
                        List.of(
                                "0 PUT C U A 1",
                                "86400 ALLOW U SMS",
                                "86400 EXPECT C 1 3 SMS",
                                "86400 CHECK 1 3"),
                        Schedule.defaults());
        assertArrayEquals(new long[] {1800, 3600, 86400}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("51  A wrong timestamp must fail even with the correct count")
    void wrongTimestampFailsVerification() {
        var error =
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                Scenario.run(
                                        List.of(
                                                "0 PUT C U A 1",
                                                "1801 CHECK 1 1",
                                                "1801 EXPECT C 1 1 PUSH"),
                                        Schedule.defaults()));
        assertTrue(error.getMessage().contains("Line 3"), error.getMessage());
    }

    @Test
    @DisplayName("52  A second tick at the same instant never repeats a trigger")
    void repeatedTickIsIdempotent() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.advance(1800);
        p.tick();
        p.advance(1800);
        p.tick();
        assertArrayEquals(new long[] {1800}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        assertTrue(p.db.facts.size() == 1, "duplicate fact");
    }

    @Test
    @DisplayName("53  A 22-minute pause keeps the original due time and preserves spacing")
    void pausePreservesSpacing() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();

        p.jump(1800 + 22 * 60);
        p.tick();
        assertArrayEquals(new long[] {3120}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        assertTrue(
                p.db.triggers.get(FIRST).due().equals(START.plusSeconds(1800)), "due time reset");
        p.advance(3600);
        assertArrayEquals(new long[] {3120}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        p.advance(4920);
        assertArrayEquals(new long[] {3120, 4920}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("54  The fake clock rejects time travel")
    void clockRejectsTimeTravel() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.advance(1800);
        assertThrows(IllegalArgumentException.class, () -> p.jump(0));
        assertArrayEquals(new long[] {1800}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("55  Fourth contact waits for the rolling daily boundary")
    void dailyContactLimit() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();

        for (long t : new long[] {-84590, -80000, -72000})
            p.policy.record("U", START.plusSeconds(t));
        p.advance(1800);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        p.advance(1809);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        p.advance(1810);
        assertArrayEquals(new long[] {1810}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("56  Sixth contact waits for the rolling weekly boundary")
    void weeklyContactLimit() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();

        for (long t : new long[] {-602990, -500000, -400000, -300000, -200000})
            p.policy.record("U", START.plusSeconds(t));
        p.advance(1809);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        p.advance(1810);
        assertArrayEquals(new long[] {1810}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("57  Campaign pauses after worker claim")
    void campaignPauseAfterClaim() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.jump(1800);
        p.scheduler.runDue();
        p.workers.route(p.db.ready.removeFirst());
        Claim claim = p.workers.claim(p.db.routes.removeFirst());
        p.policy.paused = true;
        p.carts.readable = true;
        p.workers.complete(claim);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        var e = p.db.executions.get(FIRST);
        assertTrue(e.state == Status.RETRY_WAIT && e.attempts == 0, "attempted while blocked");
        p.policy.paused = false;
        p.carts.readable = true;
        p.advance(1829);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        p.advance(1830);
        assertArrayEquals(new long[] {1830}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("58  Cart goes unavailable after worker claim")
    void cartUnavailableAfterClaim() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.jump(1800);
        p.scheduler.runDue();
        p.workers.route(p.db.ready.removeFirst());
        Claim claim = p.workers.claim(p.db.routes.removeFirst());
        p.policy.paused = false;
        p.carts.readable = false;
        p.workers.complete(claim);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        var e = p.db.executions.get(FIRST);
        assertTrue(e.state == Status.RETRY_WAIT && e.attempts == 0, "attempted while blocked");
        p.policy.paused = false;
        p.carts.readable = true;
        p.advance(1829);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        p.advance(1830);
        assertArrayEquals(new long[] {1830}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("59  Backoff boundaries for all four retry waits")
    void retryBackoffBoundaries() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.workers.faults.put(
                FIRST,
                new ArrayDeque<>(
                        List.of(
                                Fault.RETRYABLE,
                                Fault.RETRYABLE,
                                Fault.RETRYABLE,
                                Fault.RETRYABLE)));
        long previous = 1800;
        p.advance(previous);
        int attempt = 1;
        for (long wait : new long[] {30, 120, 300, 900}) {
            var e = p.db.executions.get(FIRST);
            assertTrue(e.wake.equals(START.plusSeconds(previous + wait)), "wrong backoff");
            p.advance(previous + wait - 1);
            assertTrue(e.attempts == attempt++, "early retry");
            previous += wait;
            p.advance(previous);
        }
        assertArrayEquals(new long[] {3150}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("60  Retry jitter reaches both inclusive 20 percent boundaries")
    void jitterBoundaries() {
        for (boolean minimum : List.of(true, false)) {
            Pipeline p = deterministicPipeline((origin, bound) -> minimum ? origin : bound - 1);
            p.carts.put("C", "U", "A", 1);
            p.ingest();

            p.workers.faults.put(
                    FIRST,
                    new ArrayDeque<>(
                            List.of(
                                    Fault.RETRYABLE,
                                    Fault.RETRYABLE,
                                    Fault.RETRYABLE,
                                    Fault.RETRYABLE)));
            long at = 1800;
            p.advance(at);
            for (long base : new long[] {30, 120, 300, 900}) {
                at += base + (minimum ? -base / 5 : base / 5);
                assertTrue(
                        p.db.executions.get(FIRST).wake.equals(START.plusSeconds(at)),
                        "jitter endpoint");
                p.advance(at);
            }
            assertArrayEquals(new long[] {at}, triggerSeconds(p));
            assertTrue(
                    p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                    "Trigger outside its slot");
        }
    }

    @Test
    @DisplayName("61  A fenced scheduler claim is rejected even before its old lease expires")
    void schedulerTokenFencesOldClaim() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.jump(1800);
        var frozen = p.scheduler.claim();
        // Revoke the old claim and let a replacement claim the same plan.
        p.db.schedule(frozen.plan(), p.db.now());
        var current = p.scheduler.claim();
        p.scheduler.complete(frozen);
        assertTrue(p.db.facts.isEmpty() && p.db.executions.isEmpty(), "stale scheduler wrote");
        p.scheduler.complete(current);
        p.workers.drain();
        assertArrayEquals(new long[] {1800}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("62  Two concurrent claims of the same route produce one owner")
    void concurrentClaimsHaveOneOwner() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.jump(1800);
        p.scheduler.runDue();
        p.workers.route(p.db.ready.removeFirst());
        Route route = p.db.routes.removeFirst();
        var barrier = new java.util.concurrent.CyclicBarrier(2);
        var executor = java.util.concurrent.Executors.newFixedThreadPool(2);
        try {
            java.util.concurrent.Callable<Claim> claim =
                    () -> {
                        barrier.await(5, java.util.concurrent.TimeUnit.SECONDS);
                        return p.workers.claim(route);
                    };
            var first = executor.submit(claim);
            var second = executor.submit(claim);
            Claim a = first.get(5, java.util.concurrent.TimeUnit.SECONDS);
            Claim b = second.get(5, java.util.concurrent.TimeUnit.SECONDS);
            assertTrue((a == null) != (b == null), "expected one owner");
            p.workers.complete(a == null ? b : a);
            assertArrayEquals(new long[] {1800}, triggerSeconds(p));
            assertTrue(
                    p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                    "Trigger outside its slot");
        } catch (Exception e) {
            throw new AssertionError(e);
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    @DisplayName("63  Planner leaves a claimed job for the worker to suppress")
    void plannerPreservesWorkerClaim() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.jump(1800);
        p.scheduler.runDue();
        p.workers.route(p.db.ready.removeFirst());
        Claim claim = p.workers.claim(p.db.routes.removeFirst());
        p.carts.transition("C", State.CHECKOUT);
        p.ingest();
        var e = p.db.executions.get(FIRST);
        assertEquals(Status.PROCESSING, e.state, "planner touched existing job");
        p.workers.complete(claim);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        assertTrue(e.state == Status.SUPPRESSED && e.attempts == 0, "worker missed checkout block");
    }

    @Test
    @DisplayName("64  Crash in SENDING becomes UNKNOWN and stale worker cannot finish")
    void sendingCrashBecomesUnknown() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.jump(1800);
        p.scheduler.runDue();
        p.workers.route(p.db.ready.removeFirst());
        Claim claim = p.workers.claim(p.db.routes.removeFirst());
        assertTrue(p.workers.beginSubmission(claim), "submission did not start");
        p.advance(1859);
        assertEquals(Status.SENDING, p.db.executions.get(FIRST).state, "lease ended early");
        p.advance(1860);
        p.workers.finishSubmission(claim);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        assertEquals(Status.UNKNOWN, p.db.executions.get(FIRST).state, "lost call not quarantined");
        assertTrue(
                !p.workers.reconciler.resolve(FIRST, 2, Reconciler.Outcome.ACCEPTED),
                "wrong attempt resolved");
        assertTrue(
                p.workers.reconciler.resolve(FIRST, 1, Reconciler.Outcome.ACCEPTED),
                "acceptance not resolved");
        assertTrue(
                !p.workers.reconciler.resolve(FIRST, 1, Reconciler.Outcome.ACCEPTED),
                "duplicate receipt");
        assertArrayEquals(new long[] {1800}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        assertTrue(p.policy.contacts.get("U").size() == 1, "double contact charge");
    }

    @Test
    @DisplayName("65  Definitive rejection lets the same execution retry")
    void confirmedRejectionAllowsRetry() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.workers.faults.put(FIRST, new ArrayDeque<>(List.of(Fault.AMBIGUOUS)));
        p.advance(1800);
        assertTrue(
                p.workers.reconciler.resolve(FIRST, 1, Reconciler.Outcome.REJECTED),
                "rejection not resolved");
        p.advance(1829);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        p.advance(1830);
        assertArrayEquals(new long[] {1830}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        assertTrue(
                p.db.executions.size() == 1 && p.db.executions.get(FIRST).attempts == 2,
                "retry lost identity");
    }

    @Test
    @DisplayName("66  Expired UNKNOWN still accepts a confirmed outcome without resending")
    void lateAcceptanceDoesNotResend() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.workers.faults.put(FIRST, new ArrayDeque<>(List.of(Fault.AMBIGUOUS)));
        p.advance(3610);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        assertTrue(
                p.workers.reconciler.resolve(FIRST, 1, Reconciler.Outcome.ACCEPTED),
                "late receipt refused");
        assertArrayEquals(new long[] {1800}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        assertTrue(p.db.executions.get(FIRST).attempts == 1, "resubmitted expired execution");
    }

    @Test
    @DisplayName("67  Unverifiable outcome cannot block another cart 30 days later")
    void unknownHoldEventuallyEnds() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.workers.faults.put(FIRST, new ArrayDeque<>(List.of(Fault.AMBIGUOUS)));
        p.advance(30L * 86400);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        assertEquals(Status.SUPPRESSED, p.db.executions.get(FIRST).state, "hold did not expire");
        p.carts.put("NEW", "U", "A", 1);
        p.advance(30L * 86400 + 1800);
        assertArrayEquals(new long[] {30L * 86400 + 1800}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("68  Approved replay rechecks policy and permits only one extra attempt")
    void approvedReplayAllowsOneAttempt() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.workers.faults.put(
                FIRST,
                new ArrayDeque<>(
                        List.of(Collections.nCopies(5, Fault.RETRYABLE).toArray(Fault[]::new))));
        p.advance(3150);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        assertTrue(!p.workers.replay(FIRST, false), "unapproved replay");
        p.policy.permissions.put("U", Set.of());
        assertTrue(!p.workers.replay(FIRST, true), "opted-out replay");
        p.policy.permissions.remove("U");
        p.policy.paused = true;
        assertTrue(!p.workers.replay(FIRST, true), "paused replay");
        p.policy.paused = false;
        p.carts.readable = false;
        assertTrue(!p.workers.replay(FIRST, true), "unverified cart replay");
        p.carts.readable = true;
        assertTrue(p.workers.replay(FIRST, true), "approved replay denied");
        p.workers.faults.put(FIRST, new ArrayDeque<>(List.of(Fault.RETRYABLE)));
        p.tick();
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        assertTrue(p.db.executions.get(FIRST).attempts == 6, "extra attempt missing");
        assertTrue(!p.workers.replay(FIRST, true), "second extra attempt");
    }

    @Test
    @DisplayName("69  Controlled replay rejects expired, checkout-blocked and unknown jobs")
    void unsafeReplayIsRejected() {
        for (String reason : List.of("expired", "checkout", "unknown")) {
            Pipeline p = deterministicPipeline();
            p.carts.put("C", "U", "A", 1);
            p.ingest();

            if (reason.equals("unknown")) {
                p.workers.faults.put(FIRST, new ArrayDeque<>(List.of(Fault.AMBIGUOUS)));
                p.advance(1800);
            } else {
                p.workers.faults.put(
                        FIRST,
                        new ArrayDeque<>(
                                List.of(
                                        Collections.nCopies(5, Fault.RETRYABLE)
                                                .toArray(Fault[]::new))));
                p.advance(3150);
                if (reason.equals("expired")) p.jump(3600);
                else p.carts.transition("C", State.CHECKOUT);
            }
            assertTrue(!p.workers.replay(FIRST, true), "replayed " + reason);
            assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        }
    }

    @Test
    @DisplayName("70  A second cart waits for its shopper's UNKNOWN and wakes on resolution")
    void secondCartWaitsForResolution() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();

        p.workers.faults.put(FIRST, new ArrayDeque<>(List.of(Fault.AMBIGUOUS)));
        p.advance(1800);
        assertTrue(
                p.db.executions.get(FIRST).state == Status.UNKNOWN,
                "first cart did not become UNKNOWN");
        p.carts.put("SECOND", "U", "B", 1);
        p.carts.put("OTHER", "V", "C", 1);
        p.advance(3600);
        Key second = new Key("SECOND", 1, 1);
        var job = p.db.executions.get(second);
        assertTrue(
                job.state == Status.RETRY_WAIT && job.attempts == 0,
                "second cart attempted before resolution");
        assertTrue(p.db.triggers.containsKey(new Key("OTHER", 1, 1)), "unrelated shopper blocked");
        p.advance(3659);
        assertTrue(job.attempts == 0, "second cart retried while blocked");
        assertTrue(
                p.workers.reconciler.resolve(FIRST, 1, Reconciler.Outcome.REJECTED),
                "resolution rejected");
        p.tick();
        assertTrue(
                p.db.triggers.get(second).at().equals(START.plusSeconds(3659)),
                "second cart did not wake immediately");
        assertTrue(job.attempts == 1, "unexpected attempt count");
    }

    @Test
    @DisplayName("71  Unresolved slots park once and expire without 30-second polling")
    void unresolvedSlotsParkOnce() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();

        p.workers.faults.put(FIRST, new ArrayDeque<>(List.of(Fault.AMBIGUOUS)));
        p.advance(1800);
        p.carts.put("SECOND", "U", "B", 1);
        p.advance(3600);
        assertTrue(
                p.db.deadlines.first().wake.equals(START.plusSeconds(5400)),
                "plan not parked until expiry");
        var job = p.db.executions.get(new Key("SECOND", 1, 1));
        assertTrue(job.wake.equals(START.plusSeconds(5400)), "worker not parked until expiry");
        p.advance(604800 + 1800);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        assertTrue(job.state == Status.EXPIRED && job.attempts == 0, "expired worker attempted");
        assertTrue(
                p.db.log.stream().filter(a -> a.type().equals("DEFER_OVERLAP")).count() == 2,
                "expected one deferral for each later first-cart slot");
        assertTrue(
                p.db.log.stream().filter(a -> a.type().equals("DEFER_SHOPPER")).count() == 3,
                "expected one deferral per second-cart slot");
        assertTrue(
                p.db.deadlines.isEmpty() && p.db.recoveryTimers.isEmpty() && p.db.retries.isEmpty(),
                "unnecessary work left scheduled");
    }

    @Test
    @DisplayName("72  Planner wins and suppresses unclaimed work only in the expanded path")
    void expandedPlannerSuppressesUnclaimedWork() {
        for (Status state : List.of(Status.PENDING, Status.ROUTED, Status.RETRY_WAIT)) {
            Pipeline p = deterministicPipeline();
            p.carts.put("C", "U", "A", 1);
            p.ingest();

            p.jump(1800);
            p.scheduler.runDue();
            Ready ready = p.db.ready.removeFirst();
            Route route = null;
            if (state != Status.PENDING) {
                p.workers.route(ready);
                route = p.db.routes.removeFirst();
                if (state == Status.RETRY_WAIT) {
                    p.workers.faults.put(FIRST, new ArrayDeque<>(List.of(Fault.RETRYABLE)));
                    p.workers.complete(p.workers.claim(route));
                }
            }
            var e = p.db.executions.get(FIRST);
            int attempts = e.attempts;
            assertTrue(e.state == state && e.wake != null, "incorrect fixture for " + state);
            p.jump(1801);
            p.carts.put("C", "U", "A", 2);
            p.ingest();
            assertTrue(
                    e.state == Status.SUPPRESSED
                            && e.wake == null
                            && !p.db.recoveryTimers.contains(e)
                            && !p.db.retries.contains(e)
                            && !p.db.active.containsKey("C"),
                    "old execution still runnable: " + state);
            p.workers.route(ready);
            assertTrue(route == null || p.workers.claim(route) == null, "stale route was claimed");
            p.advance(3600);
            assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
            assertTrue(e.attempts == attempts && p.db.routes.isEmpty(), "attempted obsolete work");
            p.advance(3601);
            assertArrayEquals(new long[] {3601}, triggerSeconds(p));
            assertTrue(
                    p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                    "Trigger outside its slot");
            assertTrue(
                    p.db.triggers.containsKey(new Key("C", 2, 1)),
                    "new activity was not scheduled");
        }

        Pipeline pilot = deterministicPipeline();
        pilot.carts.put("C", "U", "A", 1);
        pilot.ingest();
        pilot.db.pilot = true;
        pilot.jump(1800);
        pilot.scheduler.runDue();
        pilot.carts.put("C", "U", "A", 2);
        pilot.ingest();
        assertTrue(
                pilot.db.executions.get(FIRST).state == Status.PENDING
                        && pilot.db.pendingPush.contains(FIRST),
                "pilot planner suppressed existing work");
    }

    @Test
    @DisplayName("73  Worker wins the claim before the cart edit reaches the planner")
    void workerClaimWinsEditRace() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();

        p.jump(1800);
        p.scheduler.runDue();
        p.workers.route(p.db.ready.removeFirst());
        Claim claim = p.workers.claim(p.db.routes.removeFirst());
        var e = p.db.executions.get(FIRST);
        p.jump(1801);
        p.carts.put("C", "U", "A", 2);
        p.ingest();
        assertTrue(p.db.plans.get("C").cart.version() == 2, "planner missed the new activity");
        assertTrue(
                e.state == Status.PROCESSING
                        && e.token == claim.token()
                        && p.db.active.get("C") == e,
                "planner modified a claimed job");
        p.workers.complete(claim);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        assertTrue(e.state == Status.SUPPRESSED && e.attempts == 0, "worker allowed a stale send");
    }

    @Test
    @DisplayName("74  Live Cart Service rejects a stale execution while the edit event is queued")
    void liveCartRejectsQueuedEdit() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();

        p.jump(1800);
        p.scheduler.runDue();
        p.workers.route(p.db.ready.removeFirst());
        Route route = p.db.routes.removeFirst();
        p.jump(1801);
        p.carts.put("C", "U", "A", 2);
        assertTrue(
                p.db.plans.get("C").cart.version() == 1 && p.carts.changes.size() == 1,
                "the fixture must leave the planner behind");
        Claim claim = p.workers.claim(route);
        assertTrue(claim != null, "worker did not claim the original route");
        p.workers.complete(claim);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        var e = p.db.executions.get(FIRST);
        assertTrue(
                p.carts.changes.size() == 1 && e.state == Status.SUPPRESSED && e.attempts == 0,
                "worker failed to reject the stale cart independently of the planner");
        p.advance(3600);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        p.advance(3601);
        assertArrayEquals(new long[] {3601}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        assertTrue(p.db.triggers.containsKey(new Key("C", 2, 1)), "new activity was not scheduled");
    }

    @Test
    @DisplayName("75  Malformed cart goes to cart.changed.dlq with source metadata")
    void malformedCartIsQuarantined() {
        Pipeline p = new Pipeline();
        p.carts.changes.add(new Cart("C", "U", 1, 1, null, State.ACTIVE, Map.of("A", 1)));
        p.tick();
        var bad = p.db.dlq.entries().get(0);
        assertTrue(
                bad.destination().equals("cart.changed.dlq")
                        && bad.partition() == 0
                        && bad.offset() == 0
                        && bad.key().equals("C")
                        && bad.payload() != null
                        && !bad.reason().isBlank(),
                "missing metadata");
        assertTrue(p.db.plans.isEmpty() && p.db.dlq.blocked("C"), "invalid plan admitted");
    }

    @Test
    @DisplayName("76  Unsupported schema isolates the affected cart and preserves other traffic")
    void unsupportedSchemaIsIsolated() {
        Pipeline p = new Pipeline();
        p.carts.put("C", "U", "A", 1);
        p.planner.accept(p.carts.changes.remove(), 99);
        p.carts.put("D", "V", "B", 1);
        p.advance(1800);
        assertTrue(
                p.db.dlq.entries().get(0).schema() == 99 && !p.db.plans.containsKey("C"),
                "schema accepted");
        assertTrue(p.db.triggers.containsKey(new Key("D", 1, 1)), "unrelated cart stalled");
        Pipeline unidentified = new Pipeline();
        unidentified.carts.changes.add(
                new Cart(null, "U", 1, 1, START, State.ACTIVE, Map.of("A", 1)));
        unidentified.carts.put("D", "V", "B", 1);
        unidentified.tick();
        assertTrue(
                unidentified.db.dlq.paused() && unidentified.carts.changes.size() == 1,
                "missing ID did not pause");
    }

    @Test
    @DisplayName("77  Invalid ready and channel records use separate DLQs and guarded replay")
    void notificationDlqReplayIsGuarded() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();

        p.jump(1800);
        p.scheduler.runDue();
        Ready good = p.db.ready.remove();
        p.workers.route(new Ready(FIRST, -1));
        var ready = p.db.dlq.entries().get(0);
        assertTrue(
                ready.destination().equals("notification.ready.dlq") && p.db.routes.isEmpty(),
                "router DLQ");
        assertTrue(p.db.dlq.replayNotification(ready, good, p.workers), "ready repair rejected");
        Route push = p.db.routes.remove();
        assertTrue(
                p.workers.claimFrom(Channel.PUSH, new Route(FIRST, 0, null)) == null,
                "invalid channel claimed");
        var bad = p.db.dlq.entries().get(0);
        assertTrue(bad.destination().equals("notification.push.dlq"), "wrong channel DLQ");
        assertTrue(p.db.executions.get(FIRST).attempts == 0, "malformed message reached worker");
        assertTrue(p.db.dlq.replayNotification(bad, push, p.workers), "push repair rejected");
        assertTrue(!p.db.dlq.replayNotification(bad, push, p.workers), "duplicate replay");
        assertArrayEquals(new long[] {1800}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("78  Corrected cart replay restores the original deadline exactly once")
    void repairRestoresDeadline() {
        Pipeline p = new Pipeline();
        Cart good = p.carts.put("C", "U", "A", 1);
        p.carts.changes.clear();
        p.planner.accept(new Cart("C", "U", 1, 1, null, State.ACTIVE, good.items()));
        var entry = p.db.dlq.entries().get(0);
        p.jump(60);
        assertTrue(p.db.dlq.replayCart(entry, good, p.carts, p.planner), "repair refused");
        assertTrue(
                !p.db.dlq.replayCart(entry, good, p.carts, p.planner) && !p.db.dlq.blocked("C"),
                "repair not consumed");
        p.advance(1800);
        assertArrayEquals(new long[] {1800}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("79  Older DLQ replay cannot overwrite a newer revision")
    void oldReplayCannotRewindPlan() {
        Pipeline p = new Pipeline();
        Cart old = p.carts.put("C", "U", "A", 1);
        p.planner.accept(p.carts.changes.remove(), 2);
        var entry = p.db.dlq.entries().get(0);
        p.jump(120);
        Cart latest = p.carts.put("C", "U", "A", 2);
        p.ingest();
        var plan = p.db.plans.get("C");
        assertTrue(
                p.db.dlq.replayCart(entry, old, p.carts, p.planner),
                "obsolete record not resolved");
        assertTrue(p.db.plans.get("C") == plan && plan.cart.equals(latest), "plan rewound");
        p.advance(1920);
        assertArrayEquals(new long[] {1920}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName(
            "80  Malformed checkout blocks even a claimed execution until authoritative repair")
    void malformedCheckoutBlocksClaim() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();

        p.jump(1800);
        p.scheduler.runDue();
        p.workers.route(p.db.ready.removeFirst());
        Claim claim = p.workers.claim(p.db.routes.removeFirst());
        p.planner.accept(new Cart("C", "U", 1, 2, null, State.CHECKOUT, Map.of("A", 1)));
        var bad = p.db.dlq.entries().get(0);
        p.workers.complete(claim);
        assertTrue(
                p.db.executions.get(FIRST).state == Status.RETRY_WAIT && p.db.dlq.blocked("C"),
                "claim bypassed hold");
        assertTrue(
                !p.db.dlq.replayCart(bad, p.carts.read("C"), p.carts, p.planner),
                "earlier snapshot cleared hold");
        p.carts.transition("C", State.CHECKOUT);
        Cart checkout = p.carts.changes.remove();
        p.carts.readable = false;
        assertTrue(
                !p.db.dlq.replayCart(bad, checkout, p.carts, p.planner) && p.db.dlq.blocked("C"),
                "unsafe unblock");
        p.carts.readable = true;
        assertTrue(
                p.db.dlq.replayCart(bad, checkout, p.carts, p.planner) && !p.db.dlq.blocked("C"),
                "hold remains");
        p.advance(3600);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        assertTrue(
                p.db.executions.get(FIRST).attempts == 0 && p.db.plans.get("C").wake == null,
                "checkout leaked");
    }

    @Test
    @DisplayName("81  Scheduler alone requeues the retry at its exact deadline")
    void schedulerRequeuesAtDeadline() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.workers.faults.put(FIRST, new ArrayDeque<>(List.of(Fault.RETRYABLE)));
        p.advance(1800);
        assertTrue(p.db.retries.size() == 1 && p.db.recoveryTimers.isEmpty(), "wrong timer index");
        p.jump(1829);
        p.scheduler.runDue();
        assertTrue(p.db.routes.isEmpty(), "early retry");
        p.jump(1830);
        p.watcher.runDue();
        assertTrue(p.db.routes.isEmpty(), "watcher stole retry");
        p.scheduler.runDue();
        assertTrue(p.db.routes.size() == 1 && p.db.retries.isEmpty(), "retry missing");
        p.workers.drain();
        assertArrayEquals(new long[] {1830}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("82  Watcher fences a crashed PROCESSING worker and recovers the lease")
    void watcherRecoversProcessing() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.jump(1800);
        p.scheduler.runDue();
        p.workers.route(p.db.ready.removeFirst());
        Claim stale = p.workers.claim(p.db.routes.removeFirst());
        p.jump(1860);
        p.scheduler.runDue();
        assertTrue(p.db.routes.isEmpty(), "scheduler stole lease");
        p.watcher.runDue();
        assertTrue(
                p.db.routes.size() == 1 && p.db.executions.get(FIRST).token > stale.token(),
                "lease not fenced");
        p.workers.complete(stale);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        p.workers.drain();
        assertArrayEquals(new long[] {1860}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("83  Watcher moves expired SENDING to UNKNOWN and waits for reconciliation")
    void watcherReconcilesSending() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.jump(1800);
        p.scheduler.runDue();
        p.workers.route(p.db.ready.removeFirst());
        Claim claim = p.workers.claim(p.db.routes.removeFirst());
        assertTrue(p.workers.beginSubmission(claim), "call did not start");
        p.jump(1860);
        p.watcher.runDue();
        p.scheduler.runDue();
        assertTrue(
                p.db.executions.get(FIRST).state == Status.UNKNOWN
                        && p.db.routes.isEmpty()
                        && p.db.retries.isEmpty()
                        && p.db.dlq.entries().isEmpty(),
                "uncertain call retried or dead-lettered");
        assertTrue(
                p.workers.reconciler.resolve(FIRST, 1, Reconciler.Outcome.ACCEPTED),
                "missing lookup");
        assertArrayEquals(new long[] {1800}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("84  A full retry batch leaves room for a new plan in the same scheduler pass")
    void retryBacklogDoesNotStarvePlans() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();

        for (int i = 0; i < RecoveryStore.BATCH_SIZE; i++) p.carts.put("R" + i, "U" + i, "A", 1);
        p.advance(30);
        p.carts.put("NEW", "N", "A", 1);
        p.policy.paused = true;
        p.advance(1800);
        assertTrue(p.db.retries.size() == RecoveryStore.BATCH_SIZE + 1, "missing backlog");
        p.policy.paused = false;
        p.jump(1830);
        p.scheduler.runDue();
        assertTrue(
                p.db.retries.size() == 1 && p.db.routes.size() == RecoveryStore.BATCH_SIZE,
                "unbounded batch");
        assertTrue(
                p.db.ready.size() == 1 && p.db.ready.peek().key().cart().equals("NEW"),
                "new plan starved");
        p.workers.drain();
        assertTrue(p.db.triggers.containsKey(new Key("NEW", 1, 1)), "new work delayed");
        p.tick();
        assertTrue(p.db.retries.isEmpty(), "backlog not drained");
    }

    @Test
    @DisplayName("85  Cart outage stops polling at the final window boundary")
    void cartOutageStopsAtFinalExpiry() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();

        p.carts.readable = false;
        p.advance(30 * 3600);
        assertTrue(p.db.deadlines.isEmpty(), "expired plan still scheduled");
        int logs = p.db.log.size();
        p.advance(7 * 86400);
        assertTrue(p.db.log.size() == logs && p.db.facts.isEmpty(), "expired plan still running");
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
    }

    @Test
    @DisplayName("86  Confirmation backs off and recovers within the window")
    void confirmationBackoffRecovers() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();

        p.carts.readable = false;
        p.advance(1830);
        assertTrue(
                p.db.plans.get("C").wake.equals(START.plusSeconds(1890)),
                "second delay should be 60s");
        p.carts.readable = true;
        p.advance(1889);
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
        p.advance(1890);
        assertArrayEquals(new long[] {1890}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        assertTrue(p.db.facts.size() == 1, "missing confirmation");
    }

    @Test
    @DisplayName("87  Empty ACTIVE snapshot is quarantined before it can consume a revision")
    void emptyActiveSnapshotIsQuarantined() {
        Pipeline p = new Pipeline();
        Cart live = p.carts.put("C", "U", "A", 1);
        p.planner.accept(new Cart("C", "U", 1, 1, START, State.ACTIVE, Map.of()));
        assertTrue(p.db.plans.isEmpty() && p.db.dlq.blocked("C"), "malformed snapshot admitted");
        assertTrue(
                p.db.dlq.replayCart(p.db.dlq.entries().get(0), live, p.carts, p.planner),
                "repair failed");
        p.advance(1800);
        assertArrayEquals(new long[] {1800}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("88  Conflicting same-revision payload is repaired from the live cart")
    void sameRevisionConflictIsRepaired() {
        Pipeline p = new Pipeline();
        Cart live = p.carts.put("C", "U", "A", 1);
        p.planner.accept(new Cart("C", "U", 1, 1, START, State.ACTIVE, Map.of("B", 2)));
        p.ingest();
        assertTrue(p.db.dlq.blocked("C"), "conflict ignored");
        assertTrue(
                p.db.dlq.replayCart(p.db.dlq.entries().get(0), live, p.carts, p.planner),
                "repair failed");
        p.planner.accept(live);
        assertTrue(
                p.db.plans.get("C").cart.equals(live) && p.db.dlq.entries().isEmpty(),
                "bad repair");
        p.advance(1800);
        assertArrayEquals(new long[] {1800}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("89  Replay after fifth invalid push uses email")
    void invalidPushReplaysViaEmail() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();

        Fault retry = Fault.RETRYABLE;
        p.workers.faults.put(
                FIRST,
                new ArrayDeque<>(List.of(retry, retry, retry, retry, Fault.INVALID_DESTINATION)));
        p.advance(3150);
        assertEquals(Status.FAILED, p.db.executions.get(FIRST).state, "expected exhausted job");

        assertTrue(p.workers.replay(FIRST, true), "email replay rejected");
        p.tick();
        assertArrayEquals(new long[] {3150}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        assertEquals(Channel.EMAIL, p.db.triggers.get(FIRST).channel(), "invalid push reused");
    }

    @Test
    @DisplayName("90  Replay refused when only the invalid channel is permitted")
    void invalidChannelBlocksReplay() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();

        Fault retry = Fault.RETRYABLE;
        p.workers.faults.put(
                FIRST,
                new ArrayDeque<>(List.of(retry, retry, retry, retry, Fault.INVALID_DESTINATION)));
        p.advance(3150);
        assertEquals(Status.FAILED, p.db.executions.get(FIRST).state, "expected exhausted job");

        p.policy.permissions.put("U", Set.of(Channel.PUSH));
        assertTrue(!p.workers.replay(FIRST, true), "invalid channel admitted");
        assertTrue(p.db.triggers.isEmpty(), "Unexpected reminder");
    }

    @Test
    @DisplayName("91  Wrong ready generation leaves the DLQ entry repairable")
    void wrongGenerationKeepsReadyRecord() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();

        p.jump(1800);
        p.scheduler.runDue();
        Ready good = p.db.ready.remove();
        p.workers.route(new Ready(FIRST, -1));
        var q = p.db.dlq;
        var entry = q.entries().get(0);
        assertTrue(!q.replayNotification(entry, new Ready(FIRST, 99), p.workers), "false success");
        assertTrue(
                q.entries().contains(entry) && q.replayNotification(entry, good, p.workers),
                "lost record");
        p.tick();
        assertArrayEquals(new long[] {1800}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("92  Failed channel claim leaves the DLQ entry repairable")
    void failedClaimKeepsChannelRecord() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();

        p.jump(1800);
        p.scheduler.runDue();
        p.workers.route(p.db.ready.removeFirst());
        Route good = p.db.routes.removeFirst();
        p.workers.claimFrom(Channel.PUSH, new Route(FIRST, 0, null));
        var q = p.db.dlq;
        var entry = q.entries().get(0);
        assertTrue(
                !q.replayNotification(entry, new Route(FIRST, 99, Channel.PUSH), p.workers),
                "false success");
        assertTrue(
                q.entries().contains(entry) && q.replayNotification(entry, good, p.workers),
                "lost claim");
        assertArrayEquals(new long[] {1800}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
    }

    @Test
    @DisplayName("93  Treatment survives a holdout change and a new edit")
    void treatmentSurvivesEdit() {
        Pipeline p = deterministicPipeline();
        p.carts.put("C", "U", "A", 1);
        p.ingest();

        p.policy.holdoutPercent = 100;
        p.carts.put("C", "U", "A", 2);
        p.advance(1800);
        assertArrayEquals(new long[] {1800}, triggerSeconds(p));
        assertTrue(
                p.db.triggers.values().stream().allMatch(t -> insideWindow(p, t)),
                "Trigger outside its slot");
        assertTrue(!p.db.plans.get("C").control, "treatment changed");
    }

    @Test
    @DisplayName(
            "94  Control follows the shopper across carts while new shoppers use current config")
    void controlFollowsShopperAcrossCarts() {
        Pipeline p = new Pipeline();
        p.policy.holdoutPercent = 100;
        p.carts.put("C", "U", "A", 1);
        p.ingest();
        p.policy.holdoutPercent = 0;
        p.carts.put("D", "U", "A", 1);
        p.carts.put("E", "V", "A", 1);
        p.advance(1800);
        assertTrue(p.db.plans.get("D").control && !p.db.plans.get("E").control, "assignment drift");
        assertTrue(p.db.triggers.keySet().equals(Set.of(new Key("E", 1, 1))), "wrong audience");
    }
}
