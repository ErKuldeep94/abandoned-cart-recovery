package recovery;

import java.util.*;
import static recovery.Model.*;
import static recovery.Pipeline.START;

/** No JUnit or -ea needed. Assertion failures give the process a nonzero exit code. */
final class Verifier {
    private static final Key FIRST = new Key("C",1,1);
    private int count;

    static void run() { new Verifier().suite(); }
    private static void check(boolean ok, String message) {
        if (!ok) throw new AssertionError(message);
    }
    private void test(String name, Runnable body) {
        body.run();
        System.out.printf("PASS %02d  %s%n", ++count, name);
    }
    private static Pipeline cart() {
        Pipeline p = new Pipeline();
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
            check(p.db.facts.size()==1 && p.db.timers.isEmpty() && p.db.deadlines.isEmpty(),"extra work");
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
            p.jump(1860); p.workers.runTimers(); Claim fresh=p.workers.claim(p.db.routes.remove());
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
        });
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
        System.out.println(count + " scenarios passed. No messages sent.");
    }
}
