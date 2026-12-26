package recovery;

import java.time.*;
import static recovery.Model.*;
import static recovery.RecoveryStore.*;

/** Simulates a due-row claim, a primary read, then a conditional Recovery commit. */
final class Scheduler {
    private static final Duration CLAIM_LEASE = Duration.ofSeconds(30);
    record Candidate(Plan plan, long token, Instant until) {}
    private final RecoveryStore db;
    private final CartService carts;
    private final Schedule schedule;


    Scheduler(RecoveryStore db, CartService carts, Schedule schedule) {

        this.db = db; this.carts = carts; this.schedule = schedule;
    }

    Candidate claim() {
        if (db.deadlines.isEmpty()) return null;
        Plan plan = db.deadlines.first();
        if (plan.wake.isAfter(db.now())) return null;
        db.schedule(plan, db.now().plus(CLAIM_LEASE)); // A lost scheduler can be replaced.
        return new Candidate(plan, ++plan.checkToken, plan.wake);
    }

    private Instant due(Plan p, int index) {
        return p.cart.editedAt().plus(schedule.slots().get(index).offset());
    }

    void complete(Candidate candidate) {
        Plan p = candidate.plan();
        Cart cart = p.cart;
        if (db.plans.get(cart.id()) != p || candidate.token() != p.checkToken
                || !db.now().isBefore(candidate.until())) return;
        p.checkToken++; // Consume the claim, including when validation fails.
        if (!p.confirmed) {
            if (!carts.readable) {
                db.audit("DEFER_CONFIRM", cart.id());
                return; // claim timeout is the next check time
            }
            if (!carts.matches(cart)) {
                db.schedule(p, null); // The newer source event will install its own deadline.
                db.audit("STALE_CANDIDATE", cart.id()+" v"+cart.version());
                return;
            }
            Instant threshold = cart.editedAt().plus(schedule.inactivity());
            if (db.now().isBefore(threshold)) { db.schedule(p,threshold); return; }
            p.confirmed = true;
            db.facts.add(new Abandonment(cart.id(),cart.version(),cart.revision(),threshold,db.now()));
            db.audit("cart.abandoned", cart.id()+" v"+cart.version()+" threshold="+Pipeline.display(threshold));
            if (p.control) { db.schedule(p,null); db.audit("HOLDOUT",cart.id()); return; }
        }

        if (db.now().isBefore(due(p,p.index))) {
            db.schedule(p, due(p,p.index));
            db.audit("NEXT_DUE", cart.id() + " #" + (p.index + 1) + " " + Pipeline.display(p.wake));
            return;
        }
        // On catch-up, only the latest due position can proceed.
        int size = schedule.slots().size();
        while (p.index+1 < size && !due(p,p.index+1).isAfter(db.now())) {
            db.audit("SKIP_MISSED",new Key(cart.id(),cart.version(),p.index+1));
            p.index++;
        }
        Instant nominal = due(p,p.index);
        Execution previous = db.active.get(cart.id());
        if (previous != null && (previous.state == Status.SENDING || previous.state == Status.UNKNOWN)) {
            db.schedule(p, db.now().plus(CLAIM_LEASE));
            db.audit("DEFER_OVERLAP", previous.key);
            return;
        }
        if (previous != null && previous.cart.revision() != cart.revision())
            db.finish(previous, Status.SUPPRESSED, "superseded cart");
        int index = p.index++;
        db.schedule(p, p.index == size ? null : due(p,p.index));
        if (p.wake != null) db.audit("NEXT_DUE", cart.id() + " #" + (p.index + 1) + " " + Pipeline.display(p.wake));
        Instant expiry = nominal.plus(schedule.slots().get(index).grace());
        Execution e = new Execution(cart,index,schedule.slots().get(index),expiry,
                due(p,size-1).plus(Duration.ofHours(12)));
        if (!db.now().isBefore(e.expires)) { db.audit("SKIP_EXPIRED",e.key); return; }
        if (previous!=null && !db.now().isBefore(previous.expires))
            db.finish(previous,Status.EXPIRED,"expired at next claim");
        if (db.active.containsKey(cart.id())) { db.audit("SKIP_OVERLAP",e.key); return; }
        if (db.executions.putIfAbsent(e.key,e) == null) {
            db.active.put(cart.id(),e);
            db.publish(e);
        }
    }

    void runDue() {
        Candidate next;
        while ((next = claim()) != null) complete(next);
    }
}
