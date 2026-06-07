import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.RecursiveAction;
import java.util.stream.IntStream;

public class MatrixMultiplication {

    private static final int MATRIX_SIZE = 1000;
    private static final int THRESHOLD = 50;

    public static void runBenchmark() throws Exception {

        double[][] a = generateMatrix(42);
        double[][] b = generateMatrix(84);

        System.out.println();
        System.out.println("Matrix Multiplication");
        System.out.println("Size: " + MATRIX_SIZE + " x " + MATRIX_SIZE);

        double[][] seq = sequential(a, b);
        double checksum = checksum(seq);

        validate(checksum, checksum(mapReduce(a, b)), "MapReduce");
        validate(checksum, checksum(workerPool(a, b)), "WorkerPool");
        validate(checksum, checksum(forkJoin(a, b)), "ForkJoin");

        Benchmark.print(Benchmark.run(
                "Sequential",
                () -> sequential(a, b),
                3));

        Benchmark.print(Benchmark.run(
                "MapReduce",
                () -> mapReduce(a, b),
                3));

        Benchmark.print(Benchmark.run(
                "ForkJoin",
                () -> forkJoin(a, b),
                3));

        Benchmark.print(Benchmark.run(
                "WorkerPool",
                () -> {
                    try {
                        workerPool(a, b);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                },
                3));

        System.out.printf("Checksum: %.4f%n", checksum);
    }

    private static double[][] generateMatrix(long seed) {

        Random random = new Random(seed);

        double[][] matrix = new double[MATRIX_SIZE][MATRIX_SIZE];

        for (int i = 0; i < MATRIX_SIZE; i++) {
            for (int j = 0; j < MATRIX_SIZE; j++) {
                matrix[i][j] = random.nextDouble() * 100.0;
            }
        }

        return matrix;
    }

    public static double[][] sequential(
            double[][] a,
            double[][] b) {

        double[][] result =
                new double[MATRIX_SIZE][MATRIX_SIZE];

        multiplyRows(
                a, b, result,
                0, MATRIX_SIZE);

        return result;
    }

    public static double[][] mapReduce(
            double[][] a,
            double[][] b) {

        double[][] result =
                new double[MATRIX_SIZE][MATRIX_SIZE];

        IntStream.range(0, MATRIX_SIZE)
                .parallel()
                .forEach(row -> {

                    for (int col = 0; col < MATRIX_SIZE; col++) {

                        double sum = 0;

                        for (int k = 0; k < MATRIX_SIZE; k++) {
                            sum += a[row][k] * b[k][col];
                        }

                        result[row][col] = sum;
                    }
                });

        return result;
    }

    public static double[][] workerPool(
            double[][] a,
            double[][] b) throws Exception {

        double[][] result =
                new double[MATRIX_SIZE][MATRIX_SIZE];

        int workers =
                Runtime.getRuntime()
                        .availableProcessors();

        ExecutorService pool =
                Executors.newFixedThreadPool(workers);

        List<Future<?>> futures =
                new ArrayList<>();

        for (int w = 0; w < workers; w++) {

            int start =
                    w * MATRIX_SIZE / workers;

            int end =
                    (w + 1) * MATRIX_SIZE / workers;

            futures.add(
                    pool.submit(() ->
                            multiplyRows(
                                    a, b, result,
                                    start, end)));
        }

        for (Future<?> future : futures) {
            future.get();
        }

        pool.shutdown();

        return result;
    }

    public static double[][] forkJoin(
            double[][] a,
            double[][] b) {

        double[][] result =
                new double[MATRIX_SIZE][MATRIX_SIZE];

        ForkJoinPool pool =
                new ForkJoinPool();

        pool.invoke(
                new MatrixTask(
                        a, b, result,
                        0, MATRIX_SIZE));

        return result;
    }

    private static class MatrixTask
            extends RecursiveAction {

        private final double[][] a;
        private final double[][] b;
        private final double[][] result;
        private final int startRow;
        private final int endRow;

        MatrixTask(
                double[][] a,
                double[][] b,
                double[][] result,
                int startRow,
                int endRow) {

            this.a = a;
            this.b = b;
            this.result = result;
            this.startRow = startRow;
            this.endRow = endRow;
        }

        @Override
        protected void compute() {

            if (endRow - startRow <= THRESHOLD) {

                multiplyRows(
                        a, b, result,
                        startRow, endRow);

                return;
            }

            int mid =
                    (startRow + endRow) / 2;

            invokeAll(
                    new MatrixTask(
                            a, b, result,
                            startRow, mid),

                    new MatrixTask(
                            a, b, result,
                            mid, endRow));
        }
    }

    private static void multiplyRows(
            double[][] a,
            double[][] b,
            double[][] result,
            int startRow,
            int endRow) {

        for (int row = startRow; row < endRow; row++) {

            for (int col = 0; col < MATRIX_SIZE; col++) {

                double sum = 0;

                for (int k = 0; k < MATRIX_SIZE; k++) {
                    sum += a[row][k] * b[k][col];
                }

                result[row][col] = sum;
            }
        }
    }

    private static double checksum(
            double[][] matrix) {

        double sum = 0;

        for (double[] row : matrix) {
            for (double value : row) {
                sum += value;
            }
        }

        return sum;
    }

    private static void validate(
            double expected,
            double actual,
            String implementation) {

        double eps = 0.001;

        if (Math.abs(expected - actual) > eps) {
            throw new RuntimeException(
                    implementation + " validation failed");
        }
    }
}
