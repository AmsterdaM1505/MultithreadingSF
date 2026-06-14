package com.mephi.threadpool;

import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Фабрика потоков: присваивает каждому потоку уникальное имя вида
 * {@code <poolName>-worker-N} и пишет в лог факт создания, чтобы при
 * разборе работы пула можно было точно сказать, какой воркер когда родился.
 */
public class CustomThreadFactory implements ThreadFactory {

    private final String poolName;
    private final AtomicInteger counter = new AtomicInteger(1);

    public CustomThreadFactory(String poolName) {
        this.poolName = poolName;
    }

    @Override
    public Thread newThread(Runnable r) {
        String threadName = poolName + "-worker-" + counter.getAndIncrement();
        Thread thread = new Thread(r, threadName);
        thread.setDaemon(false);
        PoolLogger.log("[ThreadFactory] Creating new thread: " + threadName);
        return thread;
    }

    public String getPoolName() {
        return poolName;
    }
}
