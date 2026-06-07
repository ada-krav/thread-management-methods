import java.util.ArrayList;
import java.util.List;

public class Benchmark {

    public record Result(
            String name,
            double averageMs,
            long minMs,
            long maxMs) {
    }

    public static Result run(
            String name,
            Runnable task,
            int iterations) {

        List<Long> times = new ArrayList<>();

        for (int i = 0; i < iterations; i++) {

            long start = System.nanoTime();

            task.run();

            long end = System.nanoTime();

            times.add((end - start) / 1_000_000);
        }

        double avg = times.stream()
                .mapToLong(Long::longValue)
                .average()
                .orElse(0);

        long min = times.stream()
                .mapToLong(Long::longValue)
                .min()
                .orElse(0);

        long max = times.stream()
                .mapToLong(Long::longValue)
                .max()
                .orElse(0);

        return new Result(
                name,
                avg,
                min,
                max);
    }

    public static void print(Result result) {

        System.out.printf(
                "%-15s avg=%8.2f ms  min=%6d ms  max=%6d ms%n",
                result.name(),
                result.averageMs(),
                result.minMs(),
                result.maxMs());
    }
}