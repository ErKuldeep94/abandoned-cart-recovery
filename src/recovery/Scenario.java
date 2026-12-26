package recovery;

import java.util.*;
import static recovery.Model.*;

/** Replays a script in virtual seconds. At a tie, cart mutations precede timers and checks. */
final class Scenario {
    private record Line(int number, long second, String[] args) {
        String op() { return args[0]; }
        boolean assertion() { return op().equals("CHECK") || op().equals("EXPECT"); }
        void require(int fields) {
            if (args.length != fields) throw new IllegalArgumentException(op() + " expects " + (fields-1) + " arguments");
        }
    }

    private static IllegalArgumentException error(int line, RuntimeException cause) {
        return new IllegalArgumentException("Line " + line + ": " + cause.getMessage(), cause);
    }

    private static List<Line> parse(List<String> input) {
        List<Line> result = new ArrayList<>();
        long previous = 0;
        for (int i = 0; i < input.size(); i++) {
            String text = input.get(i).split("#", 2)[0].trim();
            if (text.isEmpty()) continue;
            try {
                String[] parts = text.split("\\s+");
                if (parts.length < 2) throw new IllegalArgumentException("Expected seconds and command");
                long at = Long.parseLong(parts[0]);
                if (at < previous) throw new IllegalArgumentException("Use nondecreasing seconds starting at zero or later");
                previous = at;
                result.add(new Line(i+1, at, Arrays.copyOfRange(parts, 1, parts.length)));
            } catch (RuntimeException e) { throw error(i+1, e); }
        }
        if (result.isEmpty()) throw new IllegalArgumentException("Empty scenario");
        return result;
    }

    static Pipeline run(List<String> input, Schedule schedule) {
        List<Line> script = parse(input);
        Pipeline p = new Pipeline(schedule);
        for (int start = 0; start < script.size();) {
            long now = script.get(start).second();
            int end = start + 1;
            while (end < script.size() && script.get(end).second() == now) end++;
            // Inputs and schedules use whole seconds. Visit all earlier deadlines,
            // but give a checkout committed at the boundary priority over a reminder.
            if (now > 0) p.advance(now - 1);
            p.jump(now);
            List<Line> group = script.subList(start, end);
            for (Line line : group) if (!line.assertion()) execute(p, line);
            p.tick();
            for (Line line : group) if (line.assertion()) execute(p, line);
            start = end;
        }
        return p;
    }

    private static Key key(String[] a) {
        return new Key(a[1], Long.parseLong(a[2]), Integer.parseInt(a[3]));
    }

    private static void execute(Pipeline p, Line line) {
        String[] a = line.args();
        try {
            switch (line.op()) {
                case "PUT" -> {
                    line.require(5);
                    p.carts.put(a[1], a[2], a[3], Integer.parseInt(a[4]));
                }
                case "CLEAR", "RESUME", "CHECKOUT", "PURCHASE" -> {
                    line.require(2);
                    State state = switch (line.op()) {
                        case "CLEAR" -> State.EMPTY;
                        case "RESUME" -> State.RESUMED;
                        case "CHECKOUT" -> State.CHECKOUT;
                        default -> State.PURCHASED;
                    };
                    p.carts.transition(a[1], state);
                }
                case "PAYMENT_FAILED" -> {
                    line.require(3);
                    boolean applied = p.carts.confirmedFailure(a[1], Long.parseLong(a[2]));
                    if (!applied) p.db.audit("STALE_FAILURE", a[1] + " rev" + a[2]);
                }
                case "ALLOW" -> {
                    if (a.length < 2) throw new IllegalArgumentException("ALLOW requires a shopper ID");
                    Set<Channel> channels = EnumSet.noneOf(Channel.class);
                    for (int i = 2; i < a.length; i++) channels.add(Channel.valueOf(a[i]));
                    p.policy.permissions.put(a[1], channels);
                }
                case "FAULT" -> {
                    line.require(5);
                    p.workers.faults.computeIfAbsent(key(a), ignored -> new ArrayDeque<>()).add(Fault.valueOf(a[4]));
                }
                case "RESOLVE" -> {
                    line.require(6);
                    if (!p.workers.reconciler.resolve(key(a), Integer.parseInt(a[4]), Reconciler.Outcome.valueOf(a[5])))
                        throw new IllegalArgumentException("No matching unresolved attempt");
                }
                case "REPLAY_FAILED" -> {
                    line.require(5);
                    if (!a[4].equals("APPROVED") || !p.workers.replay(key(a), true))
                        throw new IllegalArgumentException("Replay rejected by policy");
                }
                case "TICK" -> line.require(1);
                case "CHECK" -> {
                    line.require(3);
                    int facts = p.db.facts.size(), triggers = p.db.triggers.size();
                    if (facts != Integer.parseInt(a[1]) || triggers != Integer.parseInt(a[2]))
                        throw new IllegalArgumentException("expected " + a[1] + " abandonments and " + a[2]
                            + " triggers, observed " + facts + " and " + triggers);
                    p.db.audit("PASS", "abandonments=" + facts + " triggers=" + triggers);
                }
                case "EXPECT" -> {
                    line.require(5);
                    Key key = key(a);
                    Trigger actual = p.db.triggers.get(key);
                    if (actual == null || !actual.at().equals(p.db.now()) || actual.channel() != Channel.valueOf(a[4]))
                        throw new IllegalArgumentException("expected " + key + " " + a[4] + " at "
                            + p.db.now() + ", observed " + actual);
                    p.db.audit("PASS", key + " " + a[4] + " at exact second");
                }
                default -> throw new IllegalArgumentException("Unknown command " + line.op());
            }
        } catch (RuntimeException e) { throw error(line.number(), e); }
    }
}
