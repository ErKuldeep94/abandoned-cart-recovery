package recovery;

import org.junit.platform.console.ConsoleLauncher;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public final class ValidationMain {
    public static void main(String[] args) {
        if (args.length > 0 && args[0].equals("all")) Main.main(new String[] {"demo"});
        else if (args.length > 0 && !args[0].equals("verify") && !args[0].equals("junit")) {
            Main.main(args);
            return;
        }
        List<String> options =
                new ArrayList<>(
                        List.of(
                                "execute",
                                "--include-engine=junit-jupiter",
                                "--select-class=recovery.RecoveryTest",
                                "--fail-if-no-tests",
                                "--disable-ansi-colors"));
        if (args.length > 1) options.addAll(Arrays.asList(args).subList(1, args.length));
        ConsoleLauncher.main(options.toArray(String[]::new));
    }
}
