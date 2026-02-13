package org.example;

import org.example.benchmark.BenchmarkRunner;
import org.example.cli.CliApp;
import org.example.node.NodeApp;

import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import java.util.function.Consumer;

public class Main {
    private static final Map<String, Consumer<String[]>> MODE_HANDLERS = Map.of(
            "cli", args -> new CliApp().run(args),
            "node", args -> new NodeApp().run(args),
            "benchmark", args -> new BenchmarkRunner().run(args)
    );

    public static void main(String[] args) {
        if (args.length == 0) {
            printUsage();
            return;
        }

        String mode = args[0].toLowerCase(Locale.ROOT);
        String[] modeArgs = Arrays.copyOfRange(args, 1, args.length);

        Consumer<String[]> handler = MODE_HANDLERS.get(mode);
        if (handler == null) {
            System.out.println("Unknown mode: " + mode);
            printUsage();
            return;
        }

        handler.accept(modeArgs);
    }

    private static void printUsage() {
        System.out.println("Usage:");
        System.out.println("  java -jar app.jar node [options]");
        System.out.println("  java -jar app.jar cli [options]");
        System.out.println("  java -jar app.jar benchmark [options]");
    }
}
