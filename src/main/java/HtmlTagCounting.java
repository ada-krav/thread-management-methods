import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.jsoup.nodes.Element;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;

public class HtmlTagCounting {

        private static final int FORK_JOIN_THRESHOLD = 25;

        public static void runBenchmark() throws Exception {

                List<Path> files = Files.list(Path.of("data/html_dataset"))
                                .filter(Files::isRegularFile)
                                .collect(Collectors.toList());

                System.out.println();
                System.out.println("HTML Tag Counting");
                System.out.println("Files: " + files.size());

                Map<String, Integer> seq = sequential(files);
                Map<String, Integer> mr = mapReduce(files);
                Map<String, Integer> fj = forkJoin(files);
                Map<String, Integer> wp = workerPool(files);

                validate(seq, mr, "MapReduce");
                validate(seq, fj, "ForkJoin");
                validate(seq, wp, "WorkerPool");

                Benchmark.print(Benchmark.run(
                                "Sequential",
                                () -> {
                                        try {
                                                sequential(files);
                                        } catch (Exception e) {
                                                throw new RuntimeException(e);
                                        }
                                }, 3));

                Benchmark.print(Benchmark.run(
                                "MapReduce",
                                () -> mapReduce(files), 3));

                Benchmark.print(Benchmark.run(
                                "ForkJoin",
                                () -> forkJoin(files), 3));

                Benchmark.print(Benchmark.run(
                                "WorkerPool",
                                () -> {
                                        try {
                                                workerPool(files);
                                        } catch (Exception e) {
                                                throw new RuntimeException(e);
                                        }
                                }, 3));

                System.out.println("\nTop tags:");

                seq.entrySet()
                                .stream()
                                .sorted(Map.Entry.<String, Integer>comparingByValue().reversed())
                                .limit(10)
                                .forEach(System.out::println);
        }

        public static Map<String, Integer> sequential(
                        List<Path> files) throws Exception {

                Map<String, Integer> result = new HashMap<>();

                for (Path file : files) {
                        merge(result, countSingleFile(file));
                }

                return result;
        }

        public static Map<String, Integer> mapReduce(
                        List<Path> files) {

                int workers = Runtime.getRuntime().availableProcessors();

                return partitionFiles(files, workers)
                                .parallelStream()
                                .map(chunk -> {

                                        Map<String, Integer> local = new HashMap<>();

                                        for (Path file : chunk) {
                                                merge(local, countSingleFile(file));
                                        }

                                        return local;
                                })
                                .reduce(
                                                new HashMap<>(),
                                                HtmlTagCounting::mergedCopy);
        }

        public static Map<String, Integer> workerPool(
                        List<Path> files) throws Exception {

                int workers = Runtime.getRuntime().availableProcessors();

                ExecutorService executor = Executors.newFixedThreadPool(workers);

                List<List<Path>> chunks = partitionFiles(files, workers);

                List<Future<Map<String, Integer>>> futures = new ArrayList<>();

                for (List<Path> chunk : chunks) {

                        futures.add(executor.submit(() -> {

                                Map<String, Integer> local = new HashMap<>();

                                for (Path file : chunk) {
                                        merge(local, countSingleFile(file));
                                }

                                return local;
                        }));
                }

                Map<String, Integer> result = new HashMap<>();

                for (Future<Map<String, Integer>> future : futures) {
                        merge(result, future.get());
                }

                executor.shutdown();

                return result;
        }

        public static Map<String, Integer> forkJoin(
                        List<Path> files) {

                ForkJoinPool pool = new ForkJoinPool();

                return pool.invoke(new HtmlTask(files));
        }

        private static class HtmlTask
                        extends RecursiveTask<Map<String, Integer>> {

                private final List<Path> files;

                HtmlTask(List<Path> files) {
                        this.files = files;
                }

                @Override
                protected Map<String, Integer> compute() {

                        if (files.size() <= FORK_JOIN_THRESHOLD) {

                                Map<String, Integer> local = new HashMap<>();

                                for (Path file : files) {
                                        merge(local, countSingleFile(file));
                                }

                                return local;
                        }

                        int mid = files.size() / 2;

                        HtmlTask left = new HtmlTask(files.subList(0, mid));

                        HtmlTask right = new HtmlTask(files.subList(mid, files.size()));

                        left.fork();

                        Map<String, Integer> rightResult = right.compute();

                        Map<String, Integer> leftResult = left.join();

                        merge(leftResult, rightResult);

                        return leftResult;
                }
        }

        private static List<List<Path>> partitionFiles(
                        List<Path> files,
                        int partitions) {

                List<List<Path>> chunks = new ArrayList<>();

                int chunkSize = (int) Math.ceil(
                                (double) files.size()
                                                / partitions);

                for (int i = 0; i < files.size(); i += chunkSize) {

                        chunks.add(
                                        files.subList(
                                                        i,
                                                        Math.min(
                                                                        i + chunkSize,
                                                                        files.size())));
                }

                return chunks;
        }

        private static Map<String, Integer> countSingleFile(
                        Path file) {

                Map<String, Integer> tags = new HashMap<>();

                try {

                        Document doc = Jsoup.parse(file.toFile());

                        for (Element element : doc.getAllElements()) {

                                tags.merge(
                                                element.tagName(),
                                                1,
                                                Integer::sum);
                        }

                } catch (IOException e) {
                        throw new RuntimeException(e);
                }

                return tags;
        }

        private static void merge(
                        Map<String, Integer> target,
                        Map<String, Integer> source) {

                source.forEach(
                                (k, v) -> target.merge(
                                                k,
                                                v,
                                                Integer::sum));
        }

        private static HashMap<String, Integer> mergedCopy(
                        Map<String, Integer> a,
                        Map<String, Integer> b) {

                HashMap<String, Integer> result = new HashMap<>(a);

                merge(result, b);

                return result;
        }

        private static void validate(
                        Map<String, Integer> expected,
                        Map<String, Integer> actual,
                        String implementation) {

                if (!expected.equals(actual)) {

                        throw new RuntimeException(
                                        implementation +
                                                        " produced different results!");
                }
        }
}
