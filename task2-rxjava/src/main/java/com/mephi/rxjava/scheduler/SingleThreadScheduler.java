package com.mephi.rxjava.scheduler;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Аналог Schedulers.single(): один поток, задачи строго упорядочены.
 * Полезно, когда важна последовательность операций или нужно избежать гонок.
 */
public class SingleThreadScheduler implements Scheduler {

    private static final AtomicInteger COUNT = new AtomicInteger(0);
    private final ExecutorService pool;

    public SingleThreadScheduler() {
        this.pool = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "rx-single-" + COUNT.incrementAndGet());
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
