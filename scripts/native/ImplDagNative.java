package buildsupport;

import clojure.java.api.Clojure;
import clojure.lang.IFn;
import clojure.lang.PersistentVector;
import clojure.lang.Var;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.graalvm.nativeimage.hosted.Feature;

public final class ImplDagNative implements Feature {
    // The capabilities contract's trace field 2 is the launcher's prefix
    // depth (1 = first argv word, 2 = first two words). Prefix depth
    // constrains native launch eligibility only; this tracer is the sole
    // consumer of trace records for execution and always runs the complete
    // argv template from field 3, never applying prefix depth as an
    // execution gate. The contract header and
    // scripts/native/capabilities.sh document the same meaning.

    @Override
    public void afterRegistration(AfterRegistrationAccess access) {
        loadHandlers();
    }

    private static void loadHandlers() {
        IFn require = Clojure.var("clojure.core", "require");
        require.invoke(Clojure.read("impl-dag.cli"));
        require.invoke(Clojure.read("observability.boundary"));
        // adaptive review resolves its handler dynamically at run time
        // (impl-dag.adaptive-cli/command -> requiring-resolve
        // 'impl-dag.review/command), so the build, not the launcher,
        // requires the namespace here to keep native reachability.
        require.invoke(Clojure.read("impl-dag.review"));
        require.invoke(Clojure.read("impl-dag.projection"));
        var commandTable = (Map<?, ?>) ((Var) Clojure.var("impl-dag.cli", "commands")).deref();
        IFn resolve = Clojure.var("impl-dag.cli", "resolve-handler");
        for (Object handler : commandTable.values()) {
            resolve.invoke(handler);
        }
    }

    private static Object run(Object system, String... argv) {
        return Clojure.var("impl-dag.cli", "main").invoke(
                PersistentVector.create(Arrays.asList(argv)), system);
    }

    private static final class Trace {
        final int depth;
        final String template;

        Trace(int depth, String template) {
            this.depth = depth;
            this.template = template;
        }
    }

    private static void malformed(String message) {
        throw new IllegalStateException("Malformed capabilities contract: " + message);
    }

    private static Map<String, String> loadFixtures(List<String> lines) {
        Map<String, String> fixtures = new LinkedHashMap<>();
        IFn readJson = Clojure.var("clojure.data.json", "read-str");
        for (String line : lines) {
            if (line.isBlank() || line.startsWith("#") || !line.startsWith("fixture\t")) {
                continue;
            }
            String[] fields = line.split("\t", 3);
            if (fields.length != 3 || fields[1].isEmpty()) {
                malformed("fixture record needs a name and JSON: " + line);
            }
            String name = fields[1];
            if (!name.matches("[A-Za-z0-9_-]+")) {
                malformed("unsafe fixture name (use A-Za-z0-9_- only): " + name);
            }
            if (fixtures.containsKey(name)) {
                malformed("duplicate fixture name: " + name);
            }
            try {
                readJson.invoke(fields[2]);
            } catch (Exception exc) {
                throw new IllegalStateException(
                        "Malformed capabilities contract: fixture " + name
                                + " does not carry valid JSON: " + exc.getMessage(), exc);
            }
            fixtures.put(name, fields[2]);
        }
        return fixtures;
    }

    private static List<Trace> loadTraces(List<String> lines) {
        List<Trace> traces = new ArrayList<>();
        for (String line : lines) {
            if (line.isBlank() || line.startsWith("#") || !line.startsWith("trace\t")) {
                continue;
            }
            String[] fields = line.split("\t", 3);
            if (fields.length != 3 || fields[2].isEmpty()) {
                malformed("trace record needs a prefix depth and an argv template: " + line);
            }
            final int depth;
            try {
                depth = Integer.parseInt(fields[1]);
            } catch (NumberFormatException exc) {
                throw new IllegalStateException(
                        "Malformed capabilities contract: bad trace prefix depth in " + line, exc);
            }
            traces.add(new Trace(depth, fields[2]));
        }
        return traces;
    }

    private static String materializeFixture(Path fixturesDir, Map<String, String> fixtures,
                                             String part) {
        String name = part.substring("@fixture:".length());
        String json = fixtures.get(name);
        if (json == null) {
            malformed("trace references undeclared fixture: " + part);
        }
        try {
            return Files.writeString(fixturesDir.resolve(name + ".json"), json).toString();
        } catch (java.io.IOException exc) {
            throw new IllegalStateException("Could not materialize fixture " + name, exc);
        }
    }

    private static Path materializeProjectionRun(Path directory, Map<String, String> fixtures) {
        try {
            Files.createDirectories(directory);
            for (String name : List.of("projection-dag", "projection-routing", "projection-feature")) {
                String json = fixtures.get(name);
                if (json == null) malformed("projection run requires fixture " + name);
                Files.writeString(directory.resolve(name.substring("projection-".length()) + ".json"), json);
            }
            return directory;
        } catch (java.io.IOException exc) {
            throw new IllegalStateException("Could not materialize projection run", exc);
        }
    }

    public static void main(String[] args) throws Exception {
        loadHandlers();
        Object system = Clojure.var("impl-dag.system", "make-system").invoke();
        Path directory = Path.of(args[0]);
        Path dag = Files.writeString(directory.resolve("dag.json"), "{}");
        Path routing = Files.writeString(directory.resolve("routing.json"),
                "{\"cost_estimate\":{\"usd\":0.1},\"small\":1e-8}");
        Path contract = Path.of(args[1]);
        List<String> lines = Files.readAllLines(contract);
        Map<String, String> fixtures = loadFixtures(lines);
        Path fixturesDir = Files.createDirectories(directory.resolve("fixtures"));
        for (Trace trace : loadTraces(lines)) {
            List<String> argv = new ArrayList<>();
            for (String part : trace.template.split("\\|", -1)) {
                argv.add(switch (part) {
                    case "@dag" -> dag.toString();
                    case "@routing" -> routing.toString();
                    case "@out-dir" -> directory.resolve("trace-run").toString();
                    case "@projection-out-dir" -> materializeProjectionRun(directory.resolve("projection-run"), fixtures).toString();
                    default -> part.startsWith("@fixture:")
                            ? materializeFixture(fixturesDir, fixtures, part)
                            : part;
                });
            }
            if (!run(system, argv.toArray(String[]::new)).equals(0L)) {
                throw new IllegalStateException("Could not trace packaged CLI request: " + trace.template);
            }
        }
    }
}
