package recovery;

import static recovery.Model.*;
import static recovery.RecoveryStore.*;

final class PlanningConsumer {
    private final RecoveryStore db;
    private final Schedule schedule;
    private final ContactPolicy policy;

    PlanningConsumer(RecoveryStore db, Schedule schedule, ContactPolicy policy) {
        this.db = db; this.schedule = schedule; this.policy = policy;
    }

    void accept(Cart event) {
        Plan old = db.plans.get(event.id());
        if (old != null) {
            if (old.cart.terminal() || old.cart.revision() >= event.revision()) return;
            db.schedule(old, null);
            Execution active = db.active.get(event.id());
            if (active != null) db.finish(active, Status.SUPPRESSED, "new revision " + event.state());
        }
        Plan plan = new Plan(event, policy.control(event.user()));
        db.plans.put(event.id(), plan); // Retain even cancelled revisions to reject replay.
        db.audit("cart.changed", event.id()+" v"+event.version()+" rev"+event.revision()+" "+event.state());
        if (event.state()==State.PAYMENT_FAILED && event.user()!=null) {
            db.audit("PAYMENT_WINDOW_RESET",event.id()+" checkoutRev="+(event.revision()-1));
        }
        if (event.eligible()) {
            db.schedule(plan, event.editedAt().plus(schedule.inactivity()));
            db.audit("PLAN", event.id()+" due="+Pipeline.display(plan.wake)+" control="+plan.control);
        }
    }
}
