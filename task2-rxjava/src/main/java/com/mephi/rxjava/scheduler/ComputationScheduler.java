package com.mephi.rxjava.scheduler;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Аналог Schedulers.computation(): FixedThreadPool размером с число ядер CPU.
 * Подходит для CPU-bound задач: парсинг, агрегации, числодробление.
 */
public class ComputationScheduler implements Scheduler {

    private static final AtomicInteger COUNT = new AtomicInteger(0);
    private final ExecutorService pool;

    public ComputationScheduler() {
        this(Runtime.getRuntime().availableProcessors());
    }

    public ComputationScheduler(int parallelism) {
        this.pool = Executors.newFixedThreadPool(parallelism, r -> {
            Thread t = new Thread(r, "rx-comp-" + COUNT.incrementAndGet());
            t.setDaemon(true);
            return t;
        });
    }

    @Override
    public void execute(Runnable task) {
        pool.execute(task);
    }

    @Override
    public void shutdown() {
        pool.shutdown();
    }
}
