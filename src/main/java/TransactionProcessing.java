import java.io.BufferedReader;
import java.io.FileReader;
import java.time.LocalDate;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.DoubleAdder;

public class TransactionProcessing {

    private static final String FILE =
            "data/transactions/transactions.csv";
// is a value (sometimes called a poison pill) used to tell worker threads that no more real work is coming,
// so they do not hang forever
    private static final int POISON_USER = -1;

    private static final Map<String, Double> RATES =
            Map.of(
                    "USD", 1.0,
                    "EUR", 1.08,
                    "GBP", 1.27,
                    "UAH", 0.125,
                    "MXN", 0.0069
            );

    public record Transaction(
            long userId,
            double amount,
            String currency,
            LocalDate date,
            String productType
    ) {}

    public record ProcessingResult(
            long count,
            double total,
            double average
    ) {}

    public static void runBenchmark() throws Exception {

        List<Transaction> transactions =
                loadTransactions();

        System.out.println();
        System.out.println("Transaction Processing");
        System.out.println("Transactions: " + transactions.size());

        ProcessingResult seq =
                sequential(transactions);

        ProcessingResult pipeline =
                pipeline(transactions);

        ProcessingResult producerConsumer =
                producerConsumer(transactions);

        validate(seq, pipeline, "Pipeline");
        validate(seq, producerConsumer, "ProducerConsumer");

        Benchmark.print(
                Benchmark.run(
                        "Sequential",
                        () -> sequential(transactions),
                        3
                )
        );

        Benchmark.print(
                Benchmark.run(
                        "Pipeline",
                        () -> {
                            try {
                                pipeline(transactions);
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        },
                        3
                )
        );

        Benchmark.print(
                Benchmark.run(
                        "ProducerCons",
                        () -> {
                            try {
                                producerConsumer(transactions);
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        },
                        3
                )
        );

        System.out.println(seq);
    }

    private static List<Transaction> loadTransactions()
            throws Exception {

        List<Transaction> list =
                new ArrayList<>();

        try (BufferedReader reader =
                     new BufferedReader(
                             new FileReader(FILE))) {

            reader.readLine();

            String line;

            while ((line = reader.readLine()) != null) {

                String[] parts =
                        line.split(",");

                list.add(
                        new Transaction(
                                Long.parseLong(parts[0]),
                                Double.parseDouble(parts[1]),
                                parts[2],
                                LocalDate.parse(parts[3]),
                                parts[4]
                        )
                );
            }
        }

        return list;
    }

    public static ProcessingResult sequential(
            List<Transaction> transactions) {

        double total = 0;

        for (Transaction t : transactions) {

            double amount =
                    convertToUsd(t);

            amount =
                    applyRefund(
                            t.userId(),
                            amount);

            total += amount;
        }

        return new ProcessingResult(
                transactions.size(),
                total,
                total / transactions.size()
        );
    }

    public static ProcessingResult pipeline(
            List<Transaction> transactions)
            throws Exception {

        BlockingQueue<Transaction> input =
                new ArrayBlockingQueue<>(1000);

        BlockingQueue<Transaction> converted =
                new ArrayBlockingQueue<>(1000);

        BlockingQueue<Transaction> refunded =
                new ArrayBlockingQueue<>(1000);

        DoubleAdder total =
                new DoubleAdder();

        AtomicLongCounter counter =
                new AtomicLongCounter();

        Thread stage1 = new Thread(() -> {

            try {

                for (Transaction t : transactions) {
                    input.put(t);
                }

                input.put(poison());

            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        Thread stage2 = new Thread(() -> {

            try {

                while (true) {

                    Transaction t =
                            input.take();

                    if (isPoison(t)) {

                        converted.put(t);
                        break;
                    }

                    converted.put(
                            new Transaction(
                                    t.userId(),
                                    convertToUsd(t),
                                    "USD",
                                    t.date(),
                                    t.productType()
                            )
                    );
                }

            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        Thread stage3 = new Thread(() -> {

            try {

                while (true) {

                    Transaction t =
                            converted.take();

                    if (isPoison(t)) {

                        refunded.put(t);
                        break;
                    }

                    refunded.put(
                            new Transaction(
                                    t.userId(),
                                    applyRefund(
                                            t.userId(),
                                            t.amount()),
                                    "USD",
                                    t.date(),
                                    t.productType()
                            )
                    );
                }

            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        Thread stage4 = new Thread(() -> {

            try {

                while (true) {

                    Transaction t =
                            refunded.take();

                    if (isPoison(t)) {
                        break;
                    }

                    total.add(t.amount());
                    counter.increment();
                }

            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        stage1.start();
        stage2.start();
        stage3.start();
        stage4.start();

        stage1.join();
        stage2.join();
        stage3.join();
        stage4.join();

        return new ProcessingResult(
                counter.get(),
                total.sum(),
                total.sum() / counter.get()
        );
    }

    public static ProcessingResult producerConsumer(
            List<Transaction> transactions)
            throws Exception {

        int workers =
                Runtime.getRuntime()
                        .availableProcessors();

        BlockingQueue<Transaction> queue =
                new ArrayBlockingQueue<>(5000);

        DoubleAdder total =
                new DoubleAdder();

        AtomicLongCounter counter =
                new AtomicLongCounter();

        ExecutorService pool =
                Executors.newFixedThreadPool(workers);

        Thread producer = new Thread(() -> {

            try {

                for (Transaction t : transactions) {
                    queue.put(t);
                }

                for (int i = 0; i < workers; i++) {
                    queue.put(poison());
                }

            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        producer.start();

        List<Future<?>> futures =
                new ArrayList<>();

        for (int i = 0; i < workers; i++) {

            futures.add(
                    pool.submit(() -> {

                        try {

                            while (true) {

                                Transaction t =
                                        queue.take();

                                if (isPoison(t)) {
                                    break;
                                }

                                double amount =
                                        convertToUsd(t);

                                amount =
                                        applyRefund(
                                                t.userId(),
                                                amount);

                                total.add(amount);
                                counter.increment();
                            }

                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    })
            );
        }

        producer.join();

        for (Future<?> future : futures) {
            future.get();
        }

        pool.shutdown();

        return new ProcessingResult(
                counter.get(),
                total.sum(),
                total.sum() / counter.get()
        );
    }

    private static double convertToUsd(
            Transaction t) {

        return t.amount()
                * RATES.getOrDefault(
                t.currency(),
                1.0);
    }

    private static double applyRefund(
            long userId,
            double amount) {

        if (userId % 10 == 0) {
            return amount * 0.8;
        }

        return amount;
    }

    private static Transaction poison() {

        return new Transaction(
                POISON_USER,
                0,
                "",
                LocalDate.now(),
                ""
        );
    }

    private static boolean isPoison(
            Transaction t) {

        return t.userId() == POISON_USER;
    }

    private static void validate(
            ProcessingResult expected,
            ProcessingResult actual,
            String implementation) {

        double eps = 0.0001;

        if (expected.count() != actual.count()
                || Math.abs(
                expected.total()
                        - actual.total())
                > eps) {

            throw new RuntimeException(
                    implementation
                            + " validation failed");
        }
    }

    private static class AtomicLongCounter {

        private long value;

        public synchronized void increment() {
            value++;
        }

        public synchronized long get() {
            return value;
        }
    }
}
