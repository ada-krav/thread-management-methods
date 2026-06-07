## Parallel Programming Patterns

* Map-Reduce
* Fork-Join
* Worker Pool
* Pipeline
* Producer-Consumer


The project uses a unified benchmark framework that measures:

* Average execution time
* Minimum execution time
* Maximum execution time

All parallel implementations are validated against the sequential implementation to ensure correctness.

---

## Map-Reduce vs Fork-Join vs Worker Pool

### 1. HTML Tag Frequency Counting


Count the frequency of HTML tags across a dataset of 1000 HTML documents.


* 1000 generated HTML documents
* Different structures and sizes
* Parsed using Jsoup

### Results

HTML Tag Counting

- Sequential      avg=  322.33 ms  min=   316 ms  max=   333 ms
- MapReduce       avg=   86.67 ms  min=    79 ms  max=   100 ms
- ForkJoin        avg=   75.33 ms  min=    70 ms  max=    82 ms
- WorkerPool      avg=   79.33 ms  min=    60 ms  max=   101 ms

### Analysis

This task consists of many independent files that can be processed separately.

Worker Pool achieved the best performance because the workload was divided into large chunks of files and distributed among a fixed number of worker threads. Thread creation overhead was minimal and CPU utilization remained high.

Fork-Join also performed well because recursive splitting naturally balances the workload. However, the additional recursive management introduces small overhead compared to Worker Pool.

Map-Reduce produced significant acceleration compared to the sequential implementation but incurred additional reduction overhead when merging intermediate maps.

### Conclusion

For processing large collections of independent files, Worker Pool is the most appropriate pattern.


## 2. Statistical Analysis of Large Arrays

Compute:

* Minimum
* Maximum
* Average
* Median

for an array containing 1,000,000 randomly generated numbers.

### Results

- Sequential      avg=   76.67 ms  min=    74 ms  max=    82 ms
- MapReduce       avg=   42.00 ms  min=    38 ms  max=    46 ms
- ForkJoin        avg=   39.67 ms  min=    39 ms  max=    40 ms
- WorkerPool      avg=   37.00 ms  min=    33 ms  max=    43 ms

### Analysis

The task contains highly parallelizable operations.

For minimum, maximum and average calculations different segments of the array can be processed independently.

Median calculation was implemented differently for each pattern, and it is up for discussion, were the best implementation chosen, but current situation is:

* Sequential sorting
* Parallel partition sorting and reduction for Map-Reduce
* Parallel chunk sorting for Worker Pool
* Parallel merge sort for Fork-Join

Fork-Join is naturally suited for divide-and-conquer algorithms such as merge sort. However, due to the relatively small workload compared to matrix multiplication, the performance difference between Fork-Join and Worker Pool remains small.

Worker Pool again demonstrated the best execution time due to low scheduling overhead and efficient chunk-based processing.

### Conclusion

For large array processing tasks:

* Worker Pool provides the best raw performance.
* Fork-Join provides the most elegant solution for recursive algorithms.
* Map-Reduce is useful when aggregation of partial results is required.


## 3. Matrix Multiplication

### Problem

Multiply two matrices 1000 × 1000


### Results

- Sequential      avg= 3178.67 ms  min=  3165 ms  max=  3192 ms
- MapReduce       avg=  582.67 ms  min=   576 ms  max=   596 ms
- ForkJoin        avg=  599.33 ms  min=   576 ms  max=   623 ms
- WorkerPool      avg=  600.33 ms  min=   574 ms  max=   648 ms

### Analysis

Matrix multiplication is highly CPU-intensive.

Each matrix row can be processed independently.

The sequential implementation required approximately 2.8 seconds.

All parallel implementations achieved approximately a 5 times speedup.


### Conclusion

Difference between approaches is not statistically significant for the chosen tasks, but offers noticeable speed up compared to sequential execution.

---

# Pipeline and Producer-Consumer

## Financial Transaction Processing System

Process 500,000 transactions with the following operations:

1. Currency conversion
2. Refund calculation
3. Aggregation of final amount


### Results

- Sequential      avg=   20.00 ms  min=    18 ms  max=    24 ms
- Pipeline        avg=  174.67 ms  min=   150 ms  max=   187 ms
- ProducerCons    avg=  166.00 ms  min=   147 ms  max=   176 ms

### Analysis

Unlike previous tasks, each transaction requires only a small amount of computation.

The processing steps are simple:

* Currency conversion
* Refund calculation
* Summation

As a result, synchronization overhead becomes larger than the useful work being performed.

Pipeline introduces:

* Multiple queues
* Multiple threads
* Inter-stage communication

Producer-Consumer introduces:

* Queue synchronization
* Context switching
* Consumer coordination

Because individual transactions are computationally inexpensive, the overhead of thread communication outweighs any parallelization benefits.

Consequently, the sequential implementation significantly outperformed both parallel approaches.

### Conclusion

Pipeline and Producer-Consumer patterns are not universally faster.

These patterns are most beneficial when:

* Processing stages are computationally expensive
* Stages can operate concurrently
* Throughput is more important than latency

For lightweight transaction processing, sequential execution remains the most efficient solution.
