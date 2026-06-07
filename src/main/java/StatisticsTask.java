import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.RecursiveTask;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

public class StatisticsTask {

    private static final int ARRAY_SIZE = 1_000_000;
    private static final int THRESHOLD = 50_000;

    public record StatisticsResult(
            double min,
            double max,
            double average,
            double median) {}

    private record PartialStats(
            double min,
            double max,
            double sum,
            long count) {}

    public static void runBenchmark() throws Exception {

        double[] data = generateData();

        System.out.println();
        System.out.println("Array Statistics");
        System.out.println("Elements: " + data.length);

        StatisticsResult seq = sequential(data);
        StatisticsResult mr = mapReduce(data);
        StatisticsResult fj = forkJoin(data);
        StatisticsResult wp = workerPool(data);

        validate(seq, mr, "MapReduce");
        validate(seq, fj, "ForkJoin");
        validate(seq, wp, "WorkerPool");

        Benchmark.print(Benchmark.run("Sequential",
                () -> sequential(data), 3));

        Benchmark.print(Benchmark.run("MapReduce",
                () -> mapReduce(data), 3));

        Benchmark.print(Benchmark.run("ForkJoin",
                () -> forkJoin(data), 3));

        Benchmark.print(Benchmark.run("WorkerPool",
                () -> {
                    try {
                        workerPool(data);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }, 3));

        System.out.println(seq);
    }

    private static double[] generateData() {
        Random r = new Random(42);
        double[] data = new double[ARRAY_SIZE];
        for (int i = 0; i < data.length; i++) {
            data[i] = r.nextDouble() * 1_000_000.0;
        }
        return data;
    }

    public static StatisticsResult sequential(double[] data) {

        double min = Double.MAX_VALUE;
        double max = -Double.MAX_VALUE;
        double sum = 0;

        for (double v : data) {
            min = Math.min(min, v);
            max = Math.max(max, v);
            sum += v;
        }

        double[] sorted = data.clone();
        Arrays.sort(sorted);

        return new StatisticsResult(
                min,
                max,
                sum / data.length,
                sorted[sorted.length / 2]);
    }

    public static StatisticsResult mapReduce(double[] data) {

        int workers = Runtime.getRuntime().availableProcessors();

        List<double[]> partitions =
                IntStream.range(0, workers)
                        .mapToObj(i -> {
                            int start = i * data.length / workers;
                            int end = (i + 1) * data.length / workers;
                            return Arrays.copyOfRange(data, start, end);
                        })
                        .collect(Collectors.toList());

        PartialStats stats = partitions.parallelStream()
                .map(StatisticsTask::statsForArray)
                .reduce(StatisticsTask::combine)
                .orElseThrow();

        List<double[]> sortedParts = partitions.parallelStream()
                .map(arr -> {
                    Arrays.sort(arr);
                    return arr;
                })
                .collect(Collectors.toList());

        double[] merged = sortedParts.get(0);

        for (int i = 1; i < sortedParts.size(); i++) {
            merged = mergeArrays(merged, sortedParts.get(i));
        }

        return new StatisticsResult(
                stats.min(),
                stats.max(),
                stats.sum() / stats.count(),
                merged[merged.length / 2]);
    }

    public static StatisticsResult workerPool(double[] data) throws Exception {

        int workers = Runtime.getRuntime().availableProcessors();
        ExecutorService pool = Executors.newFixedThreadPool(workers);

        List<Future<PartialStats>> statFutures = new ArrayList<>();
        List<Future<double[]>> sortFutures = new ArrayList<>();

        for (int i = 0; i < workers; i++) {

            int start = i * data.length / workers;
            int end = (i + 1) * data.length / workers;

            statFutures.add(pool.submit(() -> {
                double[] chunk = Arrays.copyOfRange(data, start, end);
                return statsForArray(chunk);
            }));

            sortFutures.add(pool.submit(() -> {
                double[] chunk = Arrays.copyOfRange(data, start, end);
                Arrays.sort(chunk);
                return chunk;
            }));
        }

        PartialStats stats = null;

        for (Future<PartialStats> f : statFutures) {
            stats = (stats == null) ? f.get() : combine(stats, f.get());
        }

        double[] merged = sortFutures.get(0).get();

        for (int i = 1; i < sortFutures.size(); i++) {
            merged = mergeArrays(merged, sortFutures.get(i).get());
        }

        pool.shutdown();

        return new StatisticsResult(
                stats.min(),
                stats.max(),
                stats.sum() / stats.count(),
                merged[merged.length / 2]);
    }

    public static StatisticsResult forkJoin(double[] data) {

        ForkJoinPool pool = new ForkJoinPool();

        PartialStats stats =
                pool.invoke(new StatsTask(data, 0, data.length));

        double[] sorted =
                pool.invoke(new MergeSortTask(data.clone()));

        return new StatisticsResult(
                stats.min(),
                stats.max(),
                stats.sum() / stats.count(),
                sorted[sorted.length / 2]);
    }

    private static class StatsTask extends RecursiveTask<PartialStats> {

        private final double[] data;
        private final int start;
        private final int end;

        StatsTask(double[] data, int start, int end) {
            this.data = data;
            this.start = start;
            this.end = end;
        }

        @Override
        protected PartialStats compute() {

            if (end - start <= THRESHOLD) {

                double min = Double.MAX_VALUE;
                double max = -Double.MAX_VALUE;
                double sum = 0;

                for (int i = start; i < end; i++) {
                    double v = data[i];
                    min = Math.min(min, v);
                    max = Math.max(max, v);
                    sum += v;
                }

                return new PartialStats(min, max, sum, end - start);
            }

            int mid = (start + end) / 2;

            StatsTask left = new StatsTask(data, start, mid);
            StatsTask right = new StatsTask(data, mid, end);

            left.fork();

            PartialStats r = right.compute();
            PartialStats l = left.join();

            return combine(l, r);
        }
    }

    private static class MergeSortTask extends RecursiveTask<double[]> {

        private final double[] data;

        MergeSortTask(double[] data) {
            this.data = data;
        }

        @Override
        protected double[] compute() {

            if (data.length <= THRESHOLD) {
                Arrays.sort(data);
                return data;
            }

            int mid = data.length / 2;

            MergeSortTask left =
                    new MergeSortTask(Arrays.copyOfRange(data, 0, mid));

            MergeSortTask right =
                    new MergeSortTask(Arrays.copyOfRange(data, mid, data.length));

            left.fork();

            double[] rightResult = right.compute();
            double[] leftResult = left.join();

            return mergeArrays(leftResult, rightResult);
        }
    }

    private static PartialStats statsForArray(double[] arr) {

        double min = Double.MAX_VALUE;
        double max = -Double.MAX_VALUE;
        double sum = 0;

        for (double v : arr) {
            min = Math.min(min, v);
            max = Math.max(max, v);
            sum += v;
        }

        return new PartialStats(min, max, sum, arr.length);
    }

    private static PartialStats combine(PartialStats a, PartialStats b) {
        return new PartialStats(
                Math.min(a.min(), b.min()),
                Math.max(a.max(), b.max()),
                a.sum() + b.sum(),
                a.count() + b.count());
    }

    private static double[] mergeArrays(double[] left, double[] right) {

        double[] result = new double[left.length + right.length];

        int i = 0, j = 0, k = 0;

        while (i < left.length && j < right.length) {
            result[k++] =
                    (left[i] <= right[j])
                            ? left[i++]
                            : right[j++];
        }

        while (i < left.length) result[k++] = left[i++];
        while (j < right.length) result[k++] = right[j++];

        return result;
    }

    private static void validate(
            StatisticsResult expected,
            StatisticsResult actual,
            String name) {

        double eps = 0.0001;

        if (Math.abs(expected.min() - actual.min()) > eps ||
                Math.abs(expected.max() - actual.max()) > eps ||
                Math.abs(expected.average() - actual.average()) > eps ||
                Math.abs(expected.median() - actual.median()) > eps) {

            throw new RuntimeException(name + " validation failed");
        }
    }
}
