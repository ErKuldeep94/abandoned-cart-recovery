package recovery;

import java.util.*;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import static recovery.Model.*;

public final class Main {


    public static void main(String[] args) {
        try {
            run(args);
        } catch (IOException | IllegalArgumentException | IllegalStateException | ArithmeticException e) {
            System.err.println("ERROR " + e.getMessage());
            System.exit(2);
        }
    }

    private static void run(String[] args) throws IOException {
        switch (args.length == 0 ? "demo" : args[0]) {
            
            case "demo" -> demo();
            case "replay" -> {
                if (args.length < 2) throw new IllegalArgumentException("Use replay FILE [offsets in minutes]");
                Schedule schedule = args.length == 2 ? Schedule.defaults() :
                    Schedule.minutes(Arrays.stream(args).skip(2).mapToLong(Long::parseLong).toArray());
                print(Scenario.run(Files.readAllLines(Path.of(args[1])), schedule));
            }
            case "help", "--help", "-h" -> System.out.println("""
                Run source tests with mvn test. The commands below use the standalone JAR.
                java -jar recovery-junit5.jar [demo | verify | pilot | night]
                java -jar recovery-junit5.jar schedule 30 60 1440  (minutes since last edit)
                java -jar recovery-junit5.jar after 30 30 60 1440  (idle minutes, then delays after abandonment)
                java -jar recovery-junit5.jar replay FILE [edit offsets in minutes]
                Virtual time only. All triggers are previews. No network or provider.
                """);
            case "pilot" -> {
                Pipeline p=new Pipeline(); p.db.pilot=true;
                p.carts.put("C101","U101","SKU101",2);
                p.advance(36*3600);
                print(p);
            }
            case "night" -> {
                Pipeline p = new Pipeline();
                p.jump(13*3600);
                p.carts.put("C","U","SKU101",1);
                p.advance(49*3600);
                print(p);
            }
            case "schedule", "after" -> {
                long[] offsets = Arrays.stream(args).skip(1).mapToLong(Long::parseLong).toArray();
                boolean relative=args[0].equals("after");
                if (relative && offsets.length<2) throw new IllegalArgumentException("Use after threshold delay...");
                Pipeline p = new Pipeline(relative ? Schedule.afterAbandonment(offsets[0],
                        Arrays.copyOfRange(offsets,1,offsets.length)) : Schedule.minutes(offsets));
                p.carts.put("C101","U101","SKU101",2);
                p.advance(Math.addExact(Math.multiplyExact(60,Math.addExact(offsets[offsets.length-1],relative ? offsets[0] : 0)),43200));
                print(p);
            }
            default -> throw new IllegalArgumentException("Unknown mode. Run with --help.");
        }
    }

    /** Follow the same cart and event order as the document. */
    static Pipeline example(boolean checkout) {
        Pipeline p = new Pipeline();
        p.carts.put("C101","U101","SKU101",1);
        p.advance(600);
        p.carts.put("C101","U101","SKU102",1);
        p.advance(900);
        p.carts.put("C101","U101","SKU101",2);
        p.advance(1200);
        p.carts.put("C101","U101","SKU102",0);
        p.advance(2999);
        p.db.audit("CHECK", "triggers before threshold=" + p.db.triggers.size());
        p.advance(3000);
        if (checkout) {
            p.jump(4800); // 11:20. Pause between claim and final authorization.
            p.scheduler.runDue();
            p.workers.route(p.db.ready.removeFirst());
            Claim claim = p.workers.claim(p.db.routes.removeFirst());
            p.carts.transition("C101",State.CHECKOUT);
            p.db.audit("CHECKOUT", "block committed, event still queued");
            p.workers.complete(claim);
            p.advance(4860);
            p.carts.transition("C101",State.PURCHASED);
        }
        p.advance(172800);
        return p;
    }

    private static void demo() {
        System.out.println("A. No checkout / Asia-Kolkata / synthetic data");
        print(example(false));
        System.out.println("B. Checkout after worker claim / same cart in a separate run");
        print(example(true));
    }
    private static void print(Pipeline p) {
        for (Audit row : p.db.log) {
            System.out.printf("%s  %-20s %s%n", Pipeline.display(row.at()), row.type(), row.detail());
        }
        System.out.printf("Confirmed=%d  executions=%d  WOULD_FIRE=%d  actual sends=0%n%n",
            p.db.facts.size(), p.db.executions.size(), p.db.triggers.size());
    }
}
