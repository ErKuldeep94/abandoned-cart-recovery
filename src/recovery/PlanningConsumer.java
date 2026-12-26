package recovery;

import static recovery.Model.*;
import static recovery.RecoveryStore.*;

final class PlanningConsumer {
    private final RecoveryStore db;
    private final Schedule schedule;
    private final ContactPolicy policy;
    private final Dispatcher dispatcher;

    PlanningConsumer(RecoveryStore db, Schedule schedule, ContactPolicy policy, Dispatcher dispatcher) {
        this.db = db;
        this.schedule = schedule;
        this.policy = policy;
        this.dispatcher = dispatcher;
    }

    void accept(Cart event) {
        Plan old = db.plans.get(event.id());
        if (old != null) {
            if (old.cart.terminal() || old.cart.revision() >= event.revision()) return;
            db.schedule(old, null);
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
        // The demo applies the plan update and conditional suppression in one event-loop step.
        if (!db.pilot) dispatcher.suppressSupersededUnclaimed(event);
    }
}
