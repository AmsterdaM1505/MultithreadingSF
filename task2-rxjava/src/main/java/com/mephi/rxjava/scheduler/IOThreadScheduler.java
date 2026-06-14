package com.mephi.rxjava.scheduler;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Аналог Schedulers.io(): CachedThreadPool — эластичный пул с переиспользованием
 * потоков. Подходит для блокирующих I/O-операций (HTTP-запросы, доступ к диску).
 */
public class IOThreadScheduler implements Scheduler {

    private static final AtomicInteger COUNT = new AtomicInteger(0);
    private final ExecutorService pool;

    public IOThreadScheduler() {
        this.pool = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "rx-io-" + COUNT.incrementAndGet());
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
