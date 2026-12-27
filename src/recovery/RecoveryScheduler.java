package recovery;

import java.time.*;
import static recovery.Model.*;
import static recovery.RecoveryStore.*;

/** Simulates a due-row claim, a primary read, then a conditional Recovery commit. */
final class RecoveryScheduler {
    private static final Duration CLAIM_LEASE = Duration.ofSeconds(30);
    record Candidate(Plan plan, long token, Instant until) {}
    private final RecoveryStore db;
    private final CartService carts;
    private final Schedule schedule;
    private final Reconciler reconciler;


    RecoveryScheduler(RecoveryStore db, CartService carts, Schedule schedule, Reconciler reconciler) {

        this.db = db; this.carts = carts; this.schedule = schedule; this.reconciler = reconciler;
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

    private Instant lastExpiry(Plan p) {
        int last = schedule.slots().size() - 1;
        Instant cutoff = due(p,last).plus(Duration.ofHours(12));
        Instant end = due(p,last).plus(schedule.slots().get(last).grace());
        return end.isBefore(cutoff) ? end : cutoff;
    }

    void complete(Candidate candidate) {
        Plan p = candidate.plan();
        Cart cart = p.cart;
        if (db.plans.get(cart.id()) != p || candidate.token() != p.checkToken
                || !db.now().isBefore(candidate.until())) return;
        p.checkToken++; // Consume the claim, including when validation fails.
        Instant end = lastExpiry(p);
        if (!db.now().isBefore(end)) {
            reconciler.forgetPlan(p);
            db.schedule(p, null);
            db.audit("PLAN_EXPIRED", cart.id());
            return;
        }
        if (!db.pilot && db.dlq.blocked(cart.id())) {
            db.audit("QUARANTINE_HOLD", cart.id());
            return;
        }
        if (!p.confirmed) {
            if (!carts.readable) {
                long seconds = Math.min(300L, 30L << Math.min(4, p.confirmationFailures++));
                Instant retry = db.now().plusSeconds(seconds);
                db.schedule(p, retry.isBefore(end) ? retry : end);
                db.audit("DEFER_CONFIRM", cart.id());
                return;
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
        Instant cutoff = due(p,size-1).plus(Duration.ofHours(12));
        Slot slot = schedule.slots().get(p.index);
        Instant expiry = due(p,p.index).plus(slot.grace());
        Instant effectiveExpiry = expiry.isBefore(cutoff) ? expiry : cutoff;
        Execution previous = db.active.get(cart.id());
        if (db.now().isBefore(effectiveExpiry) && previous != null
                && (previous.state == Status.SENDING || previous.state == Status.UNKNOWN)) {
            reconciler.parkPlan(p, effectiveExpiry);
            return;
        }
        reconciler.forgetPlan(p);
        int index = p.index++;
        db.schedule(p, p.index == size ? null : due(p,p.index));
        if (p.wake != null) db.audit("NEXT_DUE", cart.id() + " #" + (p.index + 1) + " " + Pipeline.display(p.wake));
        Execution e = new Execution(cart,index,slot,expiry,cutoff);
        if (!db.now().isBefore(e.expires)) { db.audit("SKIP_EXPIRED",e.key); return; }
        if (previous != null && previous.cart.revision() != cart.revision()) {
            db.finish(previous, Status.SUPPRESSED, "superseded cart");
        } else if (previous!=null && !db.now().isBefore(previous.expires))
            db.finish(previous,Status.EXPIRED,"expired at next claim");
        if (db.active.containsKey(cart.id())) { db.audit("SKIP_OVERLAP",e.key); return; }
        if (db.executions.putIfAbsent(e.key,e) == null) {
            db.active.put(cart.id(),e);
            db.publish(e);
        }
    }

    void runDue() {
        // Loop 1. Independent budgets ensure both indexes make progress.
        for (int i = 0; i < BATCH_SIZE; i++) {
            Candidate next = claim();
            if (next == null) break;
            complete(next);
        }
        for (int i = 0; i < BATCH_SIZE && db.due(db.retries); i++) {
            Execution e = db.retries.first();
            reconciler.forgetWaiting(e);
            if (!db.expireIfDue(e)) db.requeue(e);
        }
    }
}
