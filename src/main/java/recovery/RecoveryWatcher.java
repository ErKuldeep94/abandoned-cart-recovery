package recovery;

import static recovery.Model.*;
import static recovery.RecoveryStore.*;

/** Loop 2. Never requeue a call that might already have reached the provider. */
final class RecoveryWatcher {
    private final RecoveryStore db;
    private final Reconciler reconciler;

    RecoveryWatcher(RecoveryStore db, Reconciler reconciler) {
        this.db = db;
        this.reconciler = reconciler;
    }

    void runDue() {
        for (int i = 0; i < BATCH_SIZE && db.due(db.recoveryTimers); i++) {
            Execution e = db.recoveryTimers.first();
            if (e.state == Status.SENDING) {
                reconciler.markUnknown(e);
            } else if (!db.now().isBefore(e.expires)) {
                reconciler.forgetWaiting(e);
                db.finish(e, Status.EXPIRED, "deadline passed");
            } else if (e.state == Status.PROCESSING) {
                db.requeue(e);
            } else {
                throw new IllegalStateException("Unexpected recovery timer " + e.state);
            }
        }
        // Local status fixtures only. No blocking provider I/O.
        reconciler.run();
    }
}
