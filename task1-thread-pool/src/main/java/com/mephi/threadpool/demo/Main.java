package com.mephi.threadpool.demo;

import com.mephi.threadpool.CustomThreadPool;
import com.mephi.threadpool.PoolLogger;

import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Демонстрация работы CustomThreadPool:
 *  1) обычная обработка пачки задач;
 *  2) исчерпание очередей и срабатывание политики отказа (CallerRuns);
 *  3) submit с возвращаемым значением;
 *  4) idle timeout — лишние воркеры завершаются;
 *  5) graceful shutdown.
 */
public class Main {

    public static void main(String[] args) throws Exception {
        CustomThreadPool pool = CustomThreadPool.builder()
                .corePoolSize(2)
                .maxPoolSize(4)
                .queueSize(5)
                .keepAliveTime(5, TimeUnit.SECONDS)
                .minSpareThreads(1)
                .poolName("MyPool")
                .rejectionPolicy(CustomThreadPool.RejectionPolicy.callerRuns())
                .build();

        // --- 1. обычный поток задач ---
        PoolLogger.log("=== Phase 1: посылаем 8 коротких задач ===");
        for (int i = 1; i <= 8; i++) {
            pool.execute(new SleepyTask("task-" + i, 800));
        }
        Thread.sleep(500);
        PoolLogger.log("Snapshot: " + pool.snapshot());

        // --- 2. перегрузка: пытаемся затолкнуть много задач, чтобы сработала политика ---
        PoolLogger.log("=== Phase 2: пытаемся перегрузить пул (30 задач) ===");
        for (int i = 9; i <= 38; i++) {
            try {
                pool.execute(new SleepyTask("burst-" + i, 400));
            } catch (RuntimeException ex) {
                PoolLogger.log("Caught rejection: " + ex.getMessage());
            }
        }
        PoolLogger.log("Snapshot after burst: " + pool.snapshot());

        // --- 3. submit с результатом ---
        PoolLogger.log("=== Phase 3: submit Callable ===");
        Future<Integer> sumFuture = pool.submit(() -> {
            int s = 0;
            for (int i = 1; i <= 100; i++) s += i;
            return s;
        });
        PoolLogger.log("Sum 1..100 = " + sumFuture.get());

        // --- 4. ждём, пока пул отработает, и наблюдаем idle timeout ---
        PoolLogger.log("=== Phase 4: пауза 7 секунд, ожидаем idle timeout ===");
        Thread.sleep(7_000);
        PoolLogger.log("Snapshot after idle: " + pool.snapshot());

        // --- 5. shutdown ---
        PoolLogger.log("=== Phase 5: shutdown ===");
        pool.shutdown();
        boolean drained = pool.awaitTermination(10, TimeUnit.SECONDS);
        PoolLogger.log("Pool drained=" + drained + ", snapshot: " + pool.snapshot());
    }

    /** Простая задача-имитация: спит и логирует начало/окончание. */
    static class SleepyTask implements Runnable {
        private final String name;
        private final long sleepMs;

        SleepyTask(String name, long sleepMs) {
            this.name = name;
            this.sleepMs = sleepMs;
        }

        @Override
        public void run() {
            PoolLogger.log("  >> " + name + " start in " + Thread.currentThread().getName());
            try {
                Thread.sleep(sleepMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                PoolLogger.log("  !! " + name + " interrupted");
                return;
            }
            PoolLogger.log("  << " + name + " done");
        }

        @Override
        public String toString() {
            return name;
        }
    }
}
