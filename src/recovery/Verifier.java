package recovery;

import java.util.*;
import static recovery.Model.*;
import static recovery.Pipeline.START;

/** No JUnit or -ea needed. Assertion failures give the process a nonzero exit code. */
final class Verifier {
    private static final Key FIRST = new Key("C",1,1);
    private int count;
    private int failed;

    static void run() { new Verifier().suite(); }
    private static void check(boolean ok, String message) {
        if (!ok) throw new AssertionError(message);
    }
    private void test(String name, Runnable body) {
        count++;
        try {
            body.run();
            System.out.printf("PASS %02d  %s%n", count, name);
        } catch (AssertionError | RuntimeException e) {
            failed++;
            System.err.printf("FAIL %02d  %s%n", count, name);
            e.printStackTrace(System.err);
        }
    }
    private static Pipeline cart() {
        return cart((origin, bound) -> origin + (bound - origin) / 2);
    }
    private static Pipeline cart(java.util.function.LongBinaryOperator jitter) {
        var random = new Random(0) {
            @Override public long nextLong(long origin, long bound) {
                return jitter.applyAsLong(origin, bound);
            }
        };
        Pipeline p = new Pipeline(Schedule.defaults(), random);
        p.carts.put("C","U","A",1);
        p.ingest();
        return p;
    }
    private static void times(Pipeline p, long... expected) {
        var actual = p.db.triggers.values().stream().map(Trigger::at).toList();
        var want = Arrays.stream(expected).mapToObj(START::plusSeconds).toList();
        check(actual.equals(want), "Expected " + want + " but got " + actual);
        for (Trigger t : p.db.triggers.values()) {
            var e = p.db.executions.get(t.key());
            check(!t.at().isBefore(e.due) && t.at().isBefore(e.expires), "Outside window " + t);
        }
    }
    private static Route pending(Pipeline p) {
        p.jump(1800);
        p.scheduler.runDue();
        p.workers.route(p.db.ready.removeFirst());
        return p.db.routes.removeFirst();
    }
    private static void faults(Pipeline p, Fault... faults) {
        p.workers.faults.put(FIRST, new ArrayDeque<>(List.of(faults)));
    }
    private void suite() {
        verifyCartLifecycle();
        verifyClaimsAndDeadlines();
        verifyRetriesAndFallback();
        verifyEligibilityAndTiming();
        verifyExpiryAndPaymentRecovery();
        verifySchedulingAndCartRevisions();
        verifyPilot();
        verifyClockAndEventOrdering();
        verifyContactLimitsAndBackoff();
        verifyConcurrentClaims();
        verifyProviderReconciliation();
        verifyControlledReplay();
        verifyShopperHolds();
        verifyEarlySuppression();
        verifyDeadLetterQueues();
        verifyPollingLoops();
        verifyRegressions();
        System.out.printf("%d of %d scenarios passed (%d failed). No messages sent.%n", count-failed, count, failed);
        if (failed != 0) throw new AssertionError(failed + " verification scenarios failed");
    }

    private void verifyCartLifecycle() {
        test("No cart on read; zero quantity does not create a cart", () -> {
            Pipeline p = new Pipeline();
            check(p.carts.read("C") == null && p.carts.put("C","U","A",0) == null, "phantom cart");
            p.advance(90000); times(p);
        });
        test("Threshold boundaries, three exact slots, no fourth", () -> {
            Pipeline p = cart();
            long[] slots = {1800,3600,86400};
            for (int i=0; i<slots.length; i++) {
                p.advance(slots[i]-1); times(p, Arrays.copyOf(slots,i));
                p.advance(slots[i]); times(p, Arrays.copyOf(slots,i+1));
                p.advance(slots[i]+1); times(p, Arrays.copyOf(slots,i+1));
            }
            p.advance(200000); times(p,slots);
            check(p.db.facts.size()==1 && p.db.recoveryTimers.isEmpty() && p.db.retries.isEmpty() && p.db.deadlines.isEmpty(),"extra work");
        });
        test("C101 at 10:50, 11:20 and tomorrow 10:20", () -> {
            Pipeline p = Main.example(false);
            times(p,3000,4800,87600);
            check(p.db.facts.get(0).version()==4 && p.db.facts.size()==1,"wrong fact");
            check(p.db.triggers.values().iterator().next().preview().contains("SKU101=2"),"preview");
        });
        test("Checkout after claim suppresses email with no attempt", () -> {
            Pipeline p = Main.example(true); times(p,3000);
            var second = p.db.executions.get(new Key("C101",4,2));
            check(second.state==Status.SUPPRESSED && second.attempts==0,"missing suppression");
            check(p.db.executions.size()==2 && p.db.deadlines.isEmpty(), "third reminder");
        });
        test("Edit resets timer, duplicate and older snapshots cannot rewind", () -> {
            Pipeline p = cart(); Cart first=p.carts.read("C");
            p.advance(1200); Cart second=p.carts.put("C","U","A",2); p.ingest();
            p.planner.accept(first); p.planner.accept(second);
            p.advance(1800); times(p); check(p.db.facts.isEmpty(),"stale fact");
            p.advance(3000); times(p,3000);
        });
        test("Read and same quantity preserve original deadline", () -> {
            Pipeline p=cart(); p.advance(1200); p.carts.read("C"); p.carts.put("C","U","A",1);
            p.advance(1800); times(p,1800);
        });
        for (State s : List.of(State.RESUMED,State.EMPTY,State.CHECKOUT,State.PURCHASED,State.RETIRED)) {
            test(s + " stops the sequence before first slot", () -> {
                Pipeline p=cart(); p.advance(1799); p.carts.transition("C",s); p.advance(200000); times(p);
                check(p.db.facts.isEmpty(),"unexpected abandonment");
            });
        }
        test("Resume remains paused until a genuine edit", () -> {
            Pipeline p=cart(); p.carts.transition("C",State.RESUMED); p.advance(4000);
            p.carts.put("C","U","A",2); p.advance(5800); times(p,5800);
        });
    }

    private void verifyClaimsAndDeadlines() {
        test("10:29 edit delayed until 10:31 invalidates 10:30 fact", () -> {
            Pipeline p=cart(); p.jump(1740); p.carts.put("C","U","A",2);
            p.jump(1800); p.scheduler.runDue();
            check(p.db.facts.isEmpty() && p.db.ready.isEmpty(),"false abandonment");
            p.jump(1860); p.advance(3540); times(p,3540);
        });
        test("Claim lost for 30 seconds, late scheduler cannot commit twice", () -> {
            Pipeline p=cart(); p.jump(1800); var lost=p.scheduler.claim();
            p.advance(1829); times(p); p.advance(1830); p.scheduler.complete(lost); times(p,1830);
            check(p.db.facts.size()==1,"duplicate fact");
        });
        test("Edit while scheduler is validating invalidates claim", () -> {
            Pipeline p=cart(); p.jump(1800); var old=p.scheduler.claim();
            p.carts.put("C","U","A",2); p.ingest(); p.scheduler.complete(old);
            p.advance(3600); times(p,3600);
        });
        test("Duplicate ready event and channel event create one attempt", () -> {
            Pipeline p=cart(); Route route=pending(p);
            p.workers.route(new Ready(FIRST,0)); p.db.routes.add(route); p.db.routes.add(route);
            p.tick(); times(p,1800);
            check(p.db.executions.get(FIRST).attempts==1 && p.db.executions.get(FIRST).generation==1,"duplicate");
        });
        test("Expired worker loses lease and cannot finalize", () -> {
            Pipeline p=cart(); Route route=pending(p); Claim old=p.workers.claim(route);
            check(old!=null && p.workers.claim(route)==null,"two owners");
            p.jump(1860); p.watcher.runDue(); Claim fresh=p.workers.claim(p.db.routes.remove());
            check(fresh.token()>old.token(),"fence"); p.workers.complete(old); times(p);
            p.workers.complete(fresh); times(p,1860);
        });
        test("Outage skips missed slots and retains absolute day deadline", () -> {
            Pipeline p=cart(); p.jump(3900); p.tick(); times(p,3900);
            check(p.db.triggers.containsKey(new Key("C",1,2)),"wrong overdue position");
            p.advance(86400); times(p,3900,86400);
        });
        test("Exact final expiry is excluded", () -> {
            Pipeline p=cart(); p.jump(108000); p.tick(); times(p);
            check(p.db.executions.isEmpty(),"expired work");
        });
    }

    private void verifyRetriesAndFallback() {
        test("Deferred retry releases worker and retains key and contact spacing", () -> {
            Pipeline p=cart(); faults(p,Fault.RETRYABLE); p.advance(1800);
            check(p.db.executions.get(FIRST).state==Status.RETRY_WAIT,"worker still held");
            p.advance(1829); times(p); p.advance(1830); times(p,1830);
            p.advance(3600); times(p,1830); p.advance(3630); times(p,1830,3630);
            check(p.db.executions.get(FIRST).attempts==2,"lost retry identity");
        });
        test("Definitive rejection permits fallback and fences stale push", () -> {
            Pipeline p=cart(); faults(p,Fault.INVALID_DESTINATION);
            Route old=pending(p); p.workers.complete(p.workers.claim(old));
            p.workers.route(p.db.ready.removeFirst());
            check(p.workers.claim(old)==null,"stale route"); p.tick(); times(p,1800);
            check(p.db.triggers.get(FIRST).channel()==Channel.EMAIL,"fallback");
        });
        test("Ambiguous result blocks blind fallback and later contacts", () -> {
            Pipeline p=cart(); faults(p,Fault.AMBIGUOUS); p.advance(90000); times(p);
            check(p.db.executions.get(FIRST).state==Status.UNKNOWN,"uncertain outcome");
        });
        test("Retry exhaustion preserves failed record", () -> {
            Pipeline p=cart(); p.workers.faults.put(FIRST,new ArrayDeque<>(Collections.nCopies(5,Fault.RETRYABLE)));
            p.advance(3150); times(p);
            check(p.db.executions.get(FIRST).state==Status.FAILED && p.db.executions.get(FIRST).attempts==5,"budget");
        });
        test("Opt-out during retry prevents another attempt", () -> {
            Pipeline p=cart(); faults(p,Fault.RETRYABLE); p.advance(1800);
            p.policy.permissions.put("U",Set.of()); p.advance(1830); times(p);
            check(p.db.executions.get(FIRST).attempts==1,"retry after opt-out");
        });
    }

    private void verifyEligibilityAndTiming() {
        test("Two carts for the same shopper share the contact limit", () -> {
            Pipeline p=cart(); p.carts.put("D","U","B",1); p.advance(1800); times(p,1800);
        });
        test("Guest waits for login; duplicate merge does not add twice", () -> {
            Pipeline p=new Pipeline(); p.carts.put("G",null,"A",1); p.advance(3600); times(p);
            p.carts.merge("G","C","U"); p.carts.merge("G","C","U"); p.advance(5400); times(p,5400);
            check(p.carts.read("C").items().get("A")==1,"duplicate merge");
        });
        test("Control records a fact without dispatch", () -> {
            Pipeline p=new Pipeline(); p.policy.holdoutPercent=100; p.carts.put("C","U","A",1);
            p.advance(90000); times(p);
            check(p.db.facts.size()==1 && p.db.executions.isEmpty(),"holdout");
        });
        test("Unavailable authority defers confirmation", () -> {
            Pipeline p=cart(); p.carts.readable=false; p.advance(1800);
            check(p.db.facts.isEmpty(),"unconfirmed fact"); p.carts.readable=true; p.advance(1830); times(p,1830);
        });
        test("Custom inactivity window and offsets", () -> {
            Pipeline p=new Pipeline(Schedule.minutes(5,45)); p.carts.put("C","U","A",1);
            p.advance(10000); times(p,300,2700);
        });
        test("Third position remains anchored to the edit across midnight", () -> {
            Pipeline p=new Pipeline(Schedule.minutes(30,60,1050)); p.carts.put("C","U","A",1);
            p.advance(63000); times(p,1800,3600,63000);
        });
        test("23:00 edit triggers at 23:30, midnight and 23:00 next day", () -> {
            Pipeline p=new Pipeline(); p.jump(46800); p.carts.put("C","U","A",1);
            p.advance(48599); times(p); p.advance(48600); times(p,48600);
            p.advance(133200); times(p,48600,50400,133200);
        });
        test("Checkout across midnight blocks later positions", () -> {
            Pipeline p=new Pipeline(); p.jump(46800); p.carts.put("C","U","A",1);
            p.advance(50000); p.carts.transition("C",State.CHECKOUT);
            p.advance(135000); times(p,48600);
        });
    }

    private void verifyExpiryAndPaymentRecovery() {
        test("PENDING expires without a router and frees the next position", () -> {
            Pipeline p=cart(); p.jump(1800); p.scheduler.runDue();
            check(p.db.executions.get(FIRST).state==Status.PENDING,"pending");
            p.jump(3600); p.tick(); times(p,3600);
            check(p.db.executions.get(FIRST).state==Status.EXPIRED,"pending stuck");
        });
        test("ROUTED expires without a worker and late delivery is harmless", () -> {
            Pipeline p=cart(); Route old=pending(p); p.jump(3600); p.tick();
            check(p.db.executions.get(FIRST).state==Status.EXPIRED && p.workers.claim(old)==null,"stale route");
            times(p,3600);
        });
        test("New slot cleans up expired work even if the watcher is delayed", () -> {
            Pipeline p=cart(); Route old=pending(p); p.jump(3600); p.scheduler.runDue();
            check(p.workers.claim(old)==null && p.db.executions.get(FIRST).state==Status.EXPIRED,"inline expiry");
            p.workers.drain(); times(p,3600);
        });
        test("Only a matching confirmed failure restarts the full window once", () -> {
            Pipeline p=cart(); p.carts.transition("C",State.CHECKOUT); p.advance(2000); times(p);
            check(!p.carts.confirmedFailure("C",1),"stale payment result");
            check(p.carts.confirmedFailure("C",2),"matching failure");
            p.ingest(); p.planner.accept(p.carts.read("C"));
            check(!p.carts.confirmedFailure("C",2),"duplicate result");
            check(p.db.log.stream().filter(a->a.type().equals("PAYMENT_WINDOW_RESET")).count()==1,"handoff");
            p.advance(3799); times(p); p.advance(3800); times(p,3800);
            check(p.db.triggers.containsKey(new Key("C",2,1)),"new version");
        });
    }

    private void verifySchedulingAndCartRevisions() {
        test("Late confirmation preserves the original second deadline", () -> {
            Pipeline p=cart(); p.jump(1920); p.tick(); times(p,1920);
            p.advance(3600); times(p,1920);
            check(p.db.executions.get(new Key("C",1,2)).due.equals(START.plusSeconds(3600)),"deadline shifted");
            p.advance(3720); times(p,1920,3720);
        });
        test("After-abandonment offsets 30, 60, 1440 translate to edit offsets 60, 90, 1470", () -> {
            Pipeline p=new Pipeline(Schedule.afterAbandonment(30,30,60,1440));
            p.carts.put("C","U","A",1); p.advance(1800); times(p);
            check(p.db.facts.size()==1 && p.db.executions.isEmpty(),"must confirm before dispatch");
            p.advance(3599); times(p); p.advance(88200); times(p,3600,5400,88200);
            check(p.db.facts.size()==1,"duplicate abandonment");
        });
        test("All 1440 edit minutes have the same three offsets and one abandonment", () -> {
            for(int m=0;m<1440;m++){
                Pipeline p=new Pipeline(); long start=m*60L; p.jump(start);
                p.carts.put("C","U"+m,"A",1); p.advance(start+36*3600);
                times(p,start+1800,start+3600,start+86400);
                check(p.db.facts.size()==1,"count at "+m);
            }
        });
        test("Guest merge keeps the larger quantity instead of adding it twice", () -> {
            Pipeline p=cart(); p.carts.put("C","U","A",4); p.carts.put("G",null,"A",3);
            p.carts.merge("G","C","U"); check(p.carts.read("C").items().get("A")==4,"quantity");
        });
        test("Stale payment failure cannot release a newer checkout", () -> {
            Pipeline p=cart(); p.carts.transition("C",State.CHECKOUT);
            check(p.carts.confirmedFailure("C",2),"first failure");
            p.carts.transition("C",State.CHECKOUT);
            check(!p.carts.confirmedFailure("C",2),"old checkout");
            p.advance(86400); times(p);
        });
    }

    private void verifyPilot() {
        test("Pilot claims push directly without publishing dispatch messages", () -> {
            Pipeline p=cart(); p.db.pilot=true; p.advance(90000); times(p,1800,3600,86400);
            check(p.db.triggers.values().stream().allMatch(t->t.channel()==Channel.PUSH),"pilot routes");
            check(p.db.log.stream().noneMatch(a->a.type().startsWith("notification.")),"pilot topic");
        });
        test("Pilot lease recovery fences the previous worker and retries in the database", () -> {
            Pipeline p=cart(); p.db.pilot=true; faults(p,Fault.RETRYABLE);
            p.jump(1800); p.scheduler.runDue(); Claim first=p.workers.claimPush(FIRST);
            p.advance(1860); times(p); p.workers.complete(first); p.advance(1890); times(p,1890);
            check(p.db.executions.get(FIRST).attempts==2,"pilot retry");
        });
        test("Pilot permanently rejected push never falls back to another channel", () -> {
            Pipeline p=cart(); p.db.pilot=true; faults(p,Fault.INVALID_DESTINATION);
            p.advance(1800); times(p);
            check(p.db.executions.get(FIRST).state==Status.FAILED,"failed push");
            check(!p.workers.replay(FIRST,true),"replayed a known invalid push destination");
        });
    }

    private void verifyClockAndEventOrdering() {
        test("An edit before midnight resets the first deadline", () -> {
            Pipeline p=new Pipeline(); p.jump(46800); p.carts.put("C","U","A",1);
            p.advance(48000); p.carts.put("C","U","A",2);
            p.advance(49799); times(p); p.advance(49800); times(p,49800);
        });
        test("A purchased cart ignores a late failure for its closed checkout", () -> {
            Pipeline p=cart(); p.carts.transition("C",State.CHECKOUT); p.carts.transition("C",State.PURCHASED);
            check(!p.carts.confirmedFailure("C",2),"reopened"); p.advance(90000); times(p);
        });
        test("A cart edit wins a tie with its previous deadline", () -> {
            Pipeline p = Scenario.run(List.of("0 PUT A U S 1", "1800 PUT A U S 2",
                "1800 CHECK 0 0", "3599 CHECK 0 0", "3600 EXPECT A 2 1 PUSH"), Schedule.defaults());
            times(p, 3600);
        });
        test("Checkout at a due instant suppresses all subsequent slots", () -> {
            Pipeline p = Scenario.run(List.of("0 PUT C U S 1", "3600 CHECKOUT C",
                "3600 CHECK 1 1", "3660 PURCHASE C", "172800 CHECK 1 1"), Schedule.defaults());
            times(p, 1800);
        });
        test("Simultaneous deadlines for distinct shoppers include both triggers", () -> {
            Pipeline p = Scenario.run(List.of("0 PUT C U A 1", "0 PUT B V A 1",
                "1800 CHECK 2 2", "1800 EXPECT C 1 1 PUSH", "1800 EXPECT B 1 1 PUSH"), Schedule.defaults());
            times(p, 1800, 1800);
        });
        test("Consent changes at the last slot select SMS only when permitted", () -> {
            Pipeline p = Scenario.run(List.of("0 PUT C U A 1", "86400 ALLOW U SMS",
                "86400 EXPECT C 1 3 SMS", "86400 CHECK 1 3"), Schedule.defaults());
            times(p, 1800, 3600, 86400);
        });
        test("A wrong timestamp must fail even with the correct count", () -> {
            try {
                Scenario.run(List.of("0 PUT C U A 1", "1801 CHECK 1 1", "1801 EXPECT C 1 1 PUSH"),
                    Schedule.defaults());
                throw new AssertionError("Wrong timestamp passed");
            } catch (IllegalArgumentException e) { check(e.getMessage().contains("Line 3"), e.getMessage()); }
        });
        test("A second tick at the same instant never repeats a trigger", () -> {
            Pipeline p = cart(); p.advance(1800); p.tick(); p.advance(1800); p.tick();
            times(p, 1800);
            check(p.db.facts.size()==1, "duplicate fact");
        });
        test("A 22-minute pause keeps the original due time and preserves spacing", () -> {
            Pipeline p = cart();
            p.jump(1800 + 22 * 60); p.tick(); times(p,3120);
            check(p.db.triggers.get(FIRST).due().equals(START.plusSeconds(1800)), "due time reset");
            p.advance(3600); times(p,3120);
            p.advance(4920); times(p,3120,4920);
        });
        test("The fake clock rejects time travel", () -> {
            Pipeline p = cart(); p.advance(1800);
            try { p.jump(0); throw new AssertionError("Clock rewound"); }
            catch (IllegalArgumentException expected) { times(p,1800); }
        });
    }

    private void verifyContactLimitsAndBackoff() {
        test("Fourth contact waits for the rolling daily boundary", () -> {
            Pipeline p = cart();
            for (long t : new long[]{-84590,-80000,-72000}) p.policy.record("U", START.plusSeconds(t));
            p.advance(1800); times(p);
            p.advance(1809); times(p);
            p.advance(1810); times(p,1810);
        });
        test("Sixth contact waits for the rolling weekly boundary", () -> {
            Pipeline p = cart();
            for (long t : new long[]{-602990,-500000,-400000,-300000,-200000})
                p.policy.record("U", START.plusSeconds(t));
            p.advance(1809); times(p);
            p.advance(1810); times(p,1810);
        });
        for (boolean outage : List.of(false,true)) {
            test(outage ? "Cart goes unavailable after worker claim" : "Campaign pauses after worker claim", () -> {
                Pipeline p = cart(); Claim claim = p.workers.claim(pending(p));
                p.policy.paused = !outage; p.carts.readable = !outage;
                p.workers.complete(claim); times(p);
                var e = p.db.executions.get(FIRST);
                check(e.state == Status.RETRY_WAIT && e.attempts == 0, "attempted while blocked");
                p.policy.paused = false; p.carts.readable = true;
                p.advance(1829); times(p);
                p.advance(1830); times(p,1830);
            });
        }
        test("Backoff boundaries for all four retry waits", () -> {
            Pipeline p = cart(); faults(p, Fault.RETRYABLE, Fault.RETRYABLE, Fault.RETRYABLE, Fault.RETRYABLE);
            long previous = 1800; p.advance(previous);
            int attempt = 1;
            for (long wait : new long[]{30,120,300,900}) {
                var e = p.db.executions.get(FIRST);
                check(e.wake.equals(START.plusSeconds(previous + wait)), "wrong backoff");
                p.advance(previous + wait - 1);
                check(e.attempts == attempt++, "early retry");
                previous += wait; p.advance(previous);
            }
            times(p,3150);
        });
        test("Retry jitter reaches both inclusive 20 percent boundaries", () -> {
            for (boolean minimum : List.of(true,false)) {
                Pipeline p = cart((origin,bound) -> minimum ? origin : bound - 1);
                faults(p, Fault.RETRYABLE, Fault.RETRYABLE, Fault.RETRYABLE, Fault.RETRYABLE);
                long at = 1800;
                p.advance(at);
                for (long base : new long[]{30,120,300,900}) {
                    at += base + (minimum ? -base / 5 : base / 5);
                    check(p.db.executions.get(FIRST).wake.equals(START.plusSeconds(at)), "jitter endpoint");
                    p.advance(at);
                }
                times(p,at);
            }
        });
    }

    private void verifyConcurrentClaims() {
        test("A fenced scheduler claim is rejected even before its old lease expires", () -> {
            Pipeline p = cart(); p.jump(1800);
            var frozen = p.scheduler.claim();
            // Revoke the old claim and let a replacement claim the same plan.
            p.db.schedule(frozen.plan(), p.db.now());
            var current = p.scheduler.claim();
            p.scheduler.complete(frozen);
            check(p.db.facts.isEmpty() && p.db.executions.isEmpty(), "stale scheduler wrote");
            p.scheduler.complete(current); p.workers.drain(); times(p,1800);
        });
        test("Two concurrent claims of the same route produce one owner", () -> {
            Pipeline p = cart(); Route route = pending(p);
            var barrier = new java.util.concurrent.CyclicBarrier(2);
            var executor = java.util.concurrent.Executors.newFixedThreadPool(2);
            try {
                java.util.concurrent.Callable<Claim> claim = () -> {
                    barrier.await(5, java.util.concurrent.TimeUnit.SECONDS);
                    return p.workers.claim(route);
                };
                var first = executor.submit(claim);
                var second = executor.submit(claim);
                Claim a = first.get(5, java.util.concurrent.TimeUnit.SECONDS);
                Claim b = second.get(5, java.util.concurrent.TimeUnit.SECONDS);
                check((a == null) != (b == null), "expected one owner");
                p.workers.complete(a == null ? b : a); times(p,1800);
            } catch (Exception e) { throw new AssertionError(e); }
            finally { executor.shutdownNow(); }
        });
        test("Planner leaves a claimed job for the worker to suppress", () -> {
            Pipeline p = cart(); Claim claim = p.workers.claim(pending(p));
            p.carts.transition("C", State.CHECKOUT); p.ingest();
            var e = p.db.executions.get(FIRST);
            check(e.state == Status.PROCESSING, "planner touched existing job");
            p.workers.complete(claim); times(p);
            check(e.state == Status.SUPPRESSED && e.attempts == 0, "worker missed checkout block");
        });
    }

    private void verifyProviderReconciliation() {
        test("Crash in SENDING becomes UNKNOWN and stale worker cannot finish", () -> {
            Pipeline p = cart(); Claim claim = p.workers.claim(pending(p));
            check(p.workers.beginSubmission(claim), "submission did not start");
            p.advance(1859);
            check(p.db.executions.get(FIRST).state == Status.SENDING, "lease ended early");
            p.advance(1860); p.workers.finishSubmission(claim); times(p);
            check(p.db.executions.get(FIRST).state == Status.UNKNOWN, "lost call not quarantined");
            check(!p.workers.reconciler.resolve(FIRST,2,Reconciler.Outcome.ACCEPTED), "wrong attempt resolved");
            check(p.workers.reconciler.resolve(FIRST,1,Reconciler.Outcome.ACCEPTED), "acceptance not resolved");
            check(!p.workers.reconciler.resolve(FIRST,1,Reconciler.Outcome.ACCEPTED), "duplicate receipt");
            times(p,1800);
            check(p.policy.contacts.get("U").size() == 1, "double contact charge");
        });
        test("Definitive rejection lets the same execution retry", () -> {
            Pipeline p = cart(); faults(p,Fault.AMBIGUOUS); p.advance(1800);
            check(p.workers.reconciler.resolve(FIRST,1,Reconciler.Outcome.REJECTED), "rejection not resolved");
            p.advance(1829); times(p);
            p.advance(1830); times(p,1830);
            check(p.db.executions.size() == 1 && p.db.executions.get(FIRST).attempts == 2, "retry lost identity");
        });
        test("Expired UNKNOWN still accepts a confirmed outcome without resending", () -> {
            Pipeline p = cart(); faults(p,Fault.AMBIGUOUS); p.advance(3610); times(p);
            check(p.workers.reconciler.resolve(FIRST,1,Reconciler.Outcome.ACCEPTED), "late receipt refused");
            times(p,1800);
            check(p.db.executions.get(FIRST).attempts == 1, "resubmitted expired execution");
        });
        test("Unverifiable outcome cannot block another cart 30 days later", () -> {
            Pipeline p = cart(); faults(p,Fault.AMBIGUOUS); p.advance(30L * 86400); times(p);
            check(p.db.executions.get(FIRST).state == Status.SUPPRESSED, "hold did not expire");
            p.carts.put("NEW","U","A",1); p.advance(30L * 86400 + 1800);
            times(p,30L * 86400 + 1800);
        });
    }

    private void verifyControlledReplay() {
        test("Approved replay rechecks policy and permits only one extra attempt", () -> {
            Pipeline p = cart(); faults(p, Collections.nCopies(5,Fault.RETRYABLE).toArray(Fault[]::new));
            p.advance(3150); times(p);
            check(!p.workers.replay(FIRST,false), "unapproved replay");
            p.policy.permissions.put("U", Set.of());
            check(!p.workers.replay(FIRST,true), "opted-out replay");
            p.policy.permissions.remove("U"); p.policy.paused = true;
            check(!p.workers.replay(FIRST,true), "paused replay");
            p.policy.paused = false; p.carts.readable = false;
            check(!p.workers.replay(FIRST,true), "unverified cart replay");
            p.carts.readable = true;
            check(p.workers.replay(FIRST,true), "approved replay denied");
            faults(p,Fault.RETRYABLE); p.tick(); times(p);
            check(p.db.executions.get(FIRST).attempts == 6, "extra attempt missing");
            check(!p.workers.replay(FIRST,true), "second extra attempt");
        });
        test("Controlled replay rejects expired, checkout-blocked and unknown jobs", () -> {
            for (String reason : List.of("expired","checkout","unknown")) {
                Pipeline p = cart();
                if (reason.equals("unknown")) { faults(p,Fault.AMBIGUOUS); p.advance(1800); }
                else {
                    faults(p, Collections.nCopies(5,Fault.RETRYABLE).toArray(Fault[]::new)); p.advance(3150);
                    if (reason.equals("expired")) p.jump(3600);
                    else p.carts.transition("C",State.CHECKOUT);
                }
                check(!p.workers.replay(FIRST,true), "replayed " + reason); times(p);
            }
        });
    }

    private void verifyShopperHolds() {
        test("A second cart waits for its shopper's UNKNOWN and wakes on resolution", () -> {
            Pipeline p = cart();
            faults(p,Fault.AMBIGUOUS);
            p.advance(1800);
            check(p.db.executions.get(FIRST).state == Status.UNKNOWN, "first cart did not become UNKNOWN");
            p.carts.put("SECOND","U","B",1);
            p.carts.put("OTHER","V","C",1);
            p.advance(3600);
            Key second = new Key("SECOND",1,1);
            var job = p.db.executions.get(second);
            check(job.state == Status.RETRY_WAIT && job.attempts == 0, "second cart attempted before resolution");
            check(p.db.triggers.containsKey(new Key("OTHER",1,1)), "unrelated shopper blocked");
            p.advance(3659);
            check(job.attempts == 0, "second cart retried while blocked");
            check(p.workers.reconciler.resolve(FIRST,1,Reconciler.Outcome.REJECTED), "resolution rejected");
            p.tick();
            check(p.db.triggers.get(second).at().equals(START.plusSeconds(3659)), "second cart did not wake immediately");
            check(job.attempts == 1, "unexpected attempt count");
        });
        test("Unresolved slots park once and expire without 30-second polling", () -> {
            Pipeline p = cart();
            faults(p,Fault.AMBIGUOUS);
            p.advance(1800);
            p.carts.put("SECOND","U","B",1);
            p.advance(3600);
            check(p.db.deadlines.first().wake.equals(START.plusSeconds(5400)), "plan not parked until expiry");
            var job = p.db.executions.get(new Key("SECOND",1,1));
            check(job.wake.equals(START.plusSeconds(5400)), "worker not parked until expiry");
            p.advance(604800 + 1800);
            times(p);
            check(job.state == Status.EXPIRED && job.attempts == 0, "expired worker attempted");
            check(p.db.log.stream().filter(a -> a.type().equals("DEFER_OVERLAP")).count() == 2,
                "expected one deferral for each later first-cart slot");
            check(p.db.log.stream().filter(a -> a.type().equals("DEFER_SHOPPER")).count() == 3,
                "expected one deferral per second-cart slot");
            check(p.db.deadlines.isEmpty() && p.db.recoveryTimers.isEmpty() && p.db.retries.isEmpty(), "unnecessary work left scheduled");
        });
    }

    private void verifyEarlySuppression() {
        test("Planner wins and suppresses unclaimed work only in the expanded path", () -> {
            for (Status state : List.of(Status.PENDING, Status.ROUTED, Status.RETRY_WAIT)) {
                Pipeline p = cart();
                p.jump(1800);
                p.scheduler.runDue();
                Ready ready = p.db.ready.removeFirst();
                Route route = null;
                if (state != Status.PENDING) {
                    p.workers.route(ready);
                    route = p.db.routes.removeFirst();
                    if (state == Status.RETRY_WAIT) {
                        faults(p, Fault.RETRYABLE);
                        p.workers.complete(p.workers.claim(route));
                    }
                }
                var e = p.db.executions.get(FIRST);
                int attempts = e.attempts;
                check(e.state == state && e.wake != null, "incorrect fixture for " + state);
                p.jump(1801);
                p.carts.put("C", "U", "A", 2);
                p.ingest();
                check(e.state == Status.SUPPRESSED && e.wake == null && !p.db.recoveryTimers.contains(e) && !p.db.retries.contains(e)
                    && !p.db.active.containsKey("C"), "old execution still runnable: " + state);
                p.workers.route(ready);
                check(route == null || p.workers.claim(route) == null, "stale route was claimed");
                p.advance(3600);
                times(p);
                check(e.attempts == attempts && p.db.routes.isEmpty(), "attempted obsolete work");
                p.advance(3601);
                times(p,3601);
                check(p.db.triggers.containsKey(new Key("C",2,1)), "new activity was not scheduled");
            }

            Pipeline pilot = cart();
            pilot.db.pilot = true;
            pilot.jump(1800);
            pilot.scheduler.runDue();
            pilot.carts.put("C", "U", "A", 2);
            pilot.ingest();
            check(pilot.db.executions.get(FIRST).state == Status.PENDING
                && pilot.db.pendingPush.contains(FIRST), "pilot planner suppressed existing work");
        });
        test("Worker wins the claim before the cart edit reaches the planner", () -> {
            Pipeline p = cart();
            Claim claim = p.workers.claim(pending(p));
            var e = p.db.executions.get(FIRST);
            p.jump(1801);
            p.carts.put("C", "U", "A", 2);
            p.ingest();
            check(p.db.plans.get("C").cart.version() == 2, "planner missed the new activity");
            check(e.state == Status.PROCESSING && e.token == claim.token()
                && p.db.active.get("C") == e, "planner modified a claimed job");
            p.workers.complete(claim);
            times(p);
            check(e.state == Status.SUPPRESSED && e.attempts == 0, "worker allowed a stale send");
        });
        test("Live Cart Service rejects a stale execution while the edit event is queued", () -> {
            Pipeline p = cart();
            Route route = pending(p);
            p.jump(1801);
            p.carts.put("C", "U", "A", 2);
            check(p.db.plans.get("C").cart.version() == 1 && p.carts.changes.size() == 1,
                "the fixture must leave the planner behind");
            Claim claim = p.workers.claim(route);
            check(claim != null, "worker did not claim the original route");
            p.workers.complete(claim);
            times(p);
            var e = p.db.executions.get(FIRST);
            check(p.carts.changes.size() == 1 && e.state == Status.SUPPRESSED && e.attempts == 0,
                "worker failed to reject the stale cart independently of the planner");
            p.advance(3600);
            times(p);
            p.advance(3601);
            times(p,3601);
            check(p.db.triggers.containsKey(new Key("C",2,1)), "new activity was not scheduled");
        });
    }

    private void verifyDeadLetterQueues() {
        test("Malformed cart goes to cart.changed.dlq with source metadata", () -> {
            Pipeline p = new Pipeline();
            p.carts.changes.add(new Cart("C","U",1,1,null,State.ACTIVE,Map.of("A",1)));
            p.tick();
            var bad = p.db.dlq.entries().get(0);
            check(bad.destination().equals("cart.changed.dlq") && bad.partition()==0 && bad.offset()==0
                && bad.key().equals("C") && bad.payload()!=null && !bad.reason().isBlank(), "missing metadata");
            check(p.db.plans.isEmpty() && p.db.dlq.blocked("C"), "invalid plan admitted");
        });
        test("Unsupported schema isolates the affected cart and preserves other traffic", () -> {
            Pipeline p = new Pipeline();
            p.carts.put("C","U","A",1);
            p.planner.accept(p.carts.changes.remove(), 99);
            p.carts.put("D","V","B",1);
            p.advance(1800);
            check(p.db.dlq.entries().get(0).schema()==99 && !p.db.plans.containsKey("C"), "schema accepted");
            check(p.db.triggers.containsKey(new Key("D",1,1)), "unrelated cart stalled");
            Pipeline unidentified = new Pipeline();
            unidentified.carts.changes.add(new Cart(null,"U",1,1,START,State.ACTIVE,Map.of("A",1)));
            unidentified.carts.put("D","V","B",1);
            unidentified.tick();
            check(unidentified.db.dlq.paused() && unidentified.carts.changes.size()==1, "missing ID did not pause");
        });
        test("Invalid ready and channel records use separate DLQs and guarded replay", () -> {
            Pipeline p = cart();
            p.jump(1800); p.scheduler.runDue();
            Ready good = p.db.ready.remove();
            p.workers.route(new Ready(FIRST,-1));
            var ready = p.db.dlq.entries().get(0);
            check(ready.destination().equals("notification.ready.dlq") && p.db.routes.isEmpty(), "router DLQ");
            check(p.db.dlq.replayNotification(ready,good,p.workers), "ready repair rejected");
            Route push = p.db.routes.remove();
            check(p.workers.claimFrom(Channel.PUSH,new Route(FIRST,0,null))==null, "invalid channel claimed");
            var bad = p.db.dlq.entries().get(0);
            check(bad.destination().equals("notification.push.dlq"), "wrong channel DLQ");
            check(p.db.executions.get(FIRST).attempts==0, "malformed message reached worker");
            check(p.db.dlq.replayNotification(bad,push,p.workers), "push repair rejected");
            check(!p.db.dlq.replayNotification(bad,push,p.workers), "duplicate replay");
            times(p,1800);
        });
        test("Corrected cart replay restores the original deadline exactly once", () -> {
            Pipeline p = new Pipeline();
            Cart good = p.carts.put("C","U","A",1);
            p.carts.changes.clear();
            p.planner.accept(new Cart("C","U",1,1,null,State.ACTIVE,good.items()));
            var entry = p.db.dlq.entries().get(0);
            p.jump(60);
            check(p.db.dlq.replayCart(entry,good,p.carts,p.planner), "repair refused");
            check(!p.db.dlq.replayCart(entry,good,p.carts,p.planner) && !p.db.dlq.blocked("C"), "repair not consumed");
            p.advance(1800); times(p,1800);
        });
        test("Older DLQ replay cannot overwrite a newer revision", () -> {
            Pipeline p = new Pipeline();
            Cart old = p.carts.put("C","U","A",1);
            p.planner.accept(p.carts.changes.remove(),2);
            var entry = p.db.dlq.entries().get(0);
            p.jump(120); Cart latest = p.carts.put("C","U","A",2); p.ingest();
            var plan = p.db.plans.get("C");
            check(p.db.dlq.replayCart(entry,old,p.carts,p.planner), "obsolete record not resolved");
            check(p.db.plans.get("C")==plan && plan.cart.equals(latest), "plan rewound");
            p.advance(1920); times(p,1920);
        });
        test("Malformed checkout blocks even a claimed execution until authoritative repair", () -> {
            Pipeline p = cart();
            Claim claim = p.workers.claim(pending(p));
            p.planner.accept(new Cart("C","U",1,2,null,State.CHECKOUT,Map.of("A",1)));
            var bad = p.db.dlq.entries().get(0);
            p.workers.complete(claim);
            check(p.db.executions.get(FIRST).state==Status.RETRY_WAIT && p.db.dlq.blocked("C"), "claim bypassed hold");
            check(!p.db.dlq.replayCart(bad,p.carts.read("C"),p.carts,p.planner), "earlier snapshot cleared hold");
            p.carts.transition("C",State.CHECKOUT);
            Cart checkout = p.carts.changes.remove();
            p.carts.readable=false;
            check(!p.db.dlq.replayCart(bad,checkout,p.carts,p.planner) && p.db.dlq.blocked("C"), "unsafe unblock");
            p.carts.readable=true;
            check(p.db.dlq.replayCart(bad,checkout,p.carts,p.planner) && !p.db.dlq.blocked("C"), "hold remains");
            p.advance(3600); times(p);
            check(p.db.executions.get(FIRST).attempts==0 && p.db.plans.get("C").wake==null, "checkout leaked");
        });
    }

    private void verifyPollingLoops() {
        test("Scheduler alone requeues the retry at its exact deadline", () -> {
            Pipeline p = cart(); faults(p,Fault.RETRYABLE); p.advance(1800);
            check(p.db.retries.size()==1 && p.db.recoveryTimers.isEmpty(), "wrong timer index");
            p.jump(1829); p.scheduler.runDue(); check(p.db.routes.isEmpty(),"early retry");
            p.jump(1830); p.watcher.runDue(); check(p.db.routes.isEmpty(),"watcher stole retry");
            p.scheduler.runDue(); check(p.db.routes.size()==1 && p.db.retries.isEmpty(),"retry missing");
            p.workers.drain(); times(p,1830);
        });
        test("Watcher fences a crashed PROCESSING worker and recovers the lease", () -> {
            Pipeline p = cart(); Claim stale = p.workers.claim(pending(p));
            p.jump(1860); p.scheduler.runDue(); check(p.db.routes.isEmpty(),"scheduler stole lease");
            p.watcher.runDue();
            check(p.db.routes.size()==1 && p.db.executions.get(FIRST).token>stale.token(),"lease not fenced");
            p.workers.complete(stale); times(p);
            p.workers.drain(); times(p,1860);
        });
        test("Watcher moves expired SENDING to UNKNOWN and waits for reconciliation", () -> {
            Pipeline p = cart(); Claim claim = p.workers.claim(pending(p));
            check(p.workers.beginSubmission(claim),"call did not start");
            p.jump(1860); p.watcher.runDue(); p.scheduler.runDue();
            check(p.db.executions.get(FIRST).state==Status.UNKNOWN && p.db.routes.isEmpty()
                && p.db.retries.isEmpty() && p.db.dlq.entries().isEmpty(), "uncertain call retried or dead-lettered");
            check(p.workers.reconciler.resolve(FIRST,1,Reconciler.Outcome.ACCEPTED),"missing lookup");
            times(p,1800);
        });
        test("A full retry batch leaves room for a new plan in the same scheduler pass", () -> {
            Pipeline p = cart();
            for (int i=0; i<RecoveryStore.BATCH_SIZE; i++) p.carts.put("R"+i,"U"+i,"A",1);
            p.advance(30); p.carts.put("NEW","N","A",1);
            p.policy.paused=true; p.advance(1800);
            check(p.db.retries.size()==RecoveryStore.BATCH_SIZE+1,"missing backlog");
            p.policy.paused=false; p.jump(1830); p.scheduler.runDue();
            check(p.db.retries.size()==1 && p.db.routes.size()==RecoveryStore.BATCH_SIZE,"unbounded batch");
            check(p.db.ready.size()==1 && p.db.ready.peek().key().cart().equals("NEW"),"new plan starved");
            p.workers.drain();
            check(p.db.triggers.containsKey(new Key("NEW",1,1)),"new work delayed");
            p.tick(); check(p.db.retries.isEmpty(),"backlog not drained");
        });
    }

    private static Pipeline invalidOnFifthAttempt() {
        Pipeline p = cart();
        Fault retry = Fault.RETRYABLE;
        faults(p, retry, retry, retry, retry, Fault.INVALID_DESTINATION);
        p.advance(3150);
        check(p.db.executions.get(FIRST).state == Status.FAILED, "expected exhausted job");
        return p;
    }

    private void verifyRegressions() {
        test("Cart outage stops polling at the final window boundary", () -> {
            Pipeline p = cart();
            p.carts.readable = false;
            p.advance(30 * 3600);
            check(p.db.deadlines.isEmpty(), "expired plan still scheduled");
            int logs = p.db.log.size();
            p.advance(7 * 86400);
            check(p.db.log.size() == logs && p.db.facts.isEmpty(), "expired plan still running");
            times(p);
        });
        test("Confirmation backs off and recovers within the window", () -> {
            Pipeline p = cart();
            p.carts.readable = false;
            p.advance(1830);
            check(p.db.plans.get("C").wake.equals(START.plusSeconds(1890)), "second delay should be 60s");
            p.carts.readable = true;
            p.advance(1889); times(p);
            p.advance(1890); times(p,1890);
            check(p.db.facts.size() == 1, "missing confirmation");
        });
        test("Empty ACTIVE snapshot is quarantined before it can consume a revision", () -> {
            Pipeline p = new Pipeline();
            Cart live = p.carts.put("C","U","A",1);
            p.planner.accept(new Cart("C","U",1,1,START,State.ACTIVE,Map.of()));
            check(p.db.plans.isEmpty() && p.db.dlq.blocked("C"), "malformed snapshot admitted");
            check(p.db.dlq.replayCart(p.db.dlq.entries().get(0),live,p.carts,p.planner), "repair failed");
            p.advance(1800); times(p,1800);
        });
        test("Conflicting same-revision payload is repaired from the live cart", () -> {
            Pipeline p = new Pipeline();
            Cart live = p.carts.put("C","U","A",1);
            p.planner.accept(new Cart("C","U",1,1,START,State.ACTIVE,Map.of("B",2)));
            p.ingest();
            check(p.db.dlq.blocked("C"), "conflict ignored");
            check(p.db.dlq.replayCart(p.db.dlq.entries().get(0),live,p.carts,p.planner), "repair failed");
            p.planner.accept(live);
            check(p.db.plans.get("C").cart.equals(live) && p.db.dlq.entries().isEmpty(), "bad repair");
            p.advance(1800); times(p,1800);
        });
        test("Replay after fifth invalid push uses email", () -> {
            Pipeline p = invalidOnFifthAttempt();
            check(p.workers.replay(FIRST,true), "email replay rejected");
            p.tick(); times(p,3150);
            check(p.db.triggers.get(FIRST).channel() == Channel.EMAIL, "invalid push reused");
        });
        test("Replay refused when only the invalid channel is permitted", () -> {
            Pipeline p = invalidOnFifthAttempt();
            p.policy.permissions.put("U",Set.of(Channel.PUSH));
            check(!p.workers.replay(FIRST,true), "invalid channel admitted");
            times(p);
        });
        test("Wrong ready generation leaves the DLQ entry repairable", () -> {
            Pipeline p = cart();
            p.jump(1800); p.scheduler.runDue();
            Ready good = p.db.ready.remove();
            p.workers.route(new Ready(FIRST,-1));
            var q = p.db.dlq;
            var entry = q.entries().get(0);
            check(!q.replayNotification(entry,new Ready(FIRST,99),p.workers), "false success");
            check(q.entries().contains(entry) && q.replayNotification(entry,good,p.workers), "lost record");
            p.tick(); times(p,1800);
        });
        test("Failed channel claim leaves the DLQ entry repairable", () -> {
            Pipeline p = cart();
            Route good = pending(p);
            p.workers.claimFrom(Channel.PUSH,new Route(FIRST,0,null));
            var q = p.db.dlq;
            var entry = q.entries().get(0);
            check(!q.replayNotification(entry,new Route(FIRST,99,Channel.PUSH),p.workers), "false success");
            check(q.entries().contains(entry) && q.replayNotification(entry,good,p.workers), "lost claim");
            times(p,1800);
        });
        test("Treatment survives a holdout change and a new edit", () -> {
            Pipeline p = cart();
            p.policy.holdoutPercent = 100;
            p.carts.put("C","U","A",2);
            p.advance(1800); times(p,1800);
            check(!p.db.plans.get("C").control, "treatment changed");
        });
        test("Control follows the shopper across carts while new shoppers use current config", () -> {
            Pipeline p = new Pipeline();
            p.policy.holdoutPercent = 100;
            p.carts.put("C","U","A",1); p.ingest();
            p.policy.holdoutPercent = 0;
            p.carts.put("D","U","A",1); p.carts.put("E","V","A",1);
            p.advance(1800);
            check(p.db.plans.get("D").control && !p.db.plans.get("E").control, "assignment drift");
            check(p.db.triggers.keySet().equals(Set.of(new Key("E",1,1))), "wrong audience");
        });
    }
}
