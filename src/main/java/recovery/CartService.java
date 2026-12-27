package recovery;

import java.time.*;
import java.util.*;
import static recovery.Model.*;

/** Authoritative cart snapshots and the simulated cart.changed outbox.
 * The event queue can lag independently of the authoritative read. */
final class CartService {
    private final Clock clock;
    private final Map<String, Cart> carts = new HashMap<>();
    final Deque<Cart> changes = new ArrayDeque<>();
    boolean readable = true;

    CartService(Clock clock) { this.clock = clock; }
    Cart read(String id) { return carts.get(id); }
    private Cart require(String id) {
        Cart cart = read(id);
        if (cart == null) throw new IllegalArgumentException("Unknown cart " + id);
        return cart;
    }

    private Cart commit(Cart after) {
        carts.put(after.id(), after);
        changes.addLast(after);
        return after;
    }

    Cart put(String id, String user, String sku, int qty) {
        if (qty < 0) throw new IllegalArgumentException("Negative quantity");
        var old = read(id);
        if (old == null && qty == 0) return null;
        if (old != null) {
            if (!Objects.equals(old.user(), user)) throw new IllegalArgumentException("Owner mismatch");
            if (old.terminal() || old.state() == State.CHECKOUT) throw new IllegalStateException("Cart locked");
            if (qty == old.items().getOrDefault(sku, 0)) return old;
        }
        var items = old == null ? new TreeMap<String,Integer>() : new TreeMap<>(old.items());
        if (qty == 0) items.remove(sku); else items.put(sku, qty);
        return edit(id, user, old, items);
    }

    private Cart edit(String id, String user, Cart old, Map<String,Integer> items) {
        return commit(new Cart(id, user, old == null ? 1 : old.version()+1,
            old == null ? 1 : old.revision()+1, clock.instant(),
            items.isEmpty() ? State.EMPTY : State.ACTIVE, items));
    }

    // The cart revision at checkout is the attempt identity in this model.
    boolean confirmedFailure(String id, long checkoutRevision) {
        Cart old = require(id);
        if (old.state()!=State.CHECKOUT || old.revision()!=checkoutRevision) return false;
        commit(new Cart(id,old.user(),old.version()+1,old.revision()+1,clock.instant(),
                State.PAYMENT_FAILED,old.items()));
        return true;
    }

    void transition(String id, State state) {
        if (state==State.PAYMENT_FAILED) throw new IllegalArgumentException("Supply checkout revision");
        Cart old = require(id);
        if (old.terminal() || old.state() == state) return;
        if (state == State.ACTIVE) throw new IllegalArgumentException("Only edits arm timers");
        if (old.state() == State.CHECKOUT && state != State.PURCHASED && state != State.RETIRED)
            throw new IllegalStateException("Checkout is blocked until resolved");
        if (state == State.EMPTY) { edit(id, old.user(), old, Map.of()); return; }
        commit(new Cart(id, old.user(), old.version() + (state == State.RESUMED ? 1 : 0),
            old.revision()+1, old.editedAt(), state, old.items()));
    }

    void merge(String guestId, String id, String user) {
        Cart guest = require(guestId), old = read(id);
        if (guest.state() == State.RETIRED) return;
        if (guest.user() != null || guest.state() != State.ACTIVE || user == null || guestId.equals(id)
                || (old != null && (!user.equals(old.user()) || old.terminal() || old.state()==State.CHECKOUT)))
            throw new IllegalArgumentException("Invalid merge");
        var items = old == null ? new TreeMap<String,Integer>() : new TreeMap<>(old.items());
        guest.items().forEach((sku, qty) -> items.merge(sku, qty, Math::max));
        transition(guestId, State.RETIRED);
        edit(id, user, old, items);
    }

    // A changed revision matters even if checkout did not change the activity version.
    boolean matches(Cart expected) {
        if (!readable) throw new IllegalStateException("Cart Service unavailable");
        Cart live = read(expected.id());
        return live != null && live.eligible() && live.revision() == expected.revision()
            && live.version() == expected.version() && live.user().equals(expected.user());
    }
}
