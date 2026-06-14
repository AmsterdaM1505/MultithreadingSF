package com.mephi.threadpool;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * Рабочий поток. У каждого воркера — собственная очередь задач, что
 * позволяет применять Round Robin и точно знать "загруженность" воркера
 * как размер его очереди.
 *
 * Жизненный цикл:
 *   - poll(keepAliveTime): если задача пришла — выполняем.
 *   - если poll вернул null (idle timeout) и потоков больше {@code corePoolSize}
 *     — корректно завершаемся.
 *   - перед выполнением проверяем shutdown-флаг пула.
 */
public class Worker implements Runnable {

    private final int id;
    private final BlockingQueue<Runnable> queue;
    private final CustomThreadPool pool;
    private final long keepAliveTime;
    private final TimeUnit timeUnit;

    private volatile Thread thread;
    private volatile boolean stopped = false;

    public Worker(int id, int queueCapacity, CustomThreadPool pool,
                  long keepAliveTime, TimeUnit timeUnit) {
        this.id = id;
        this.queue = new LinkedBlockingQueue<>(queueCapacity);
        this.pool = pool;
        this.keepAliveTime = keepAliveTime;
        this.timeUnit = timeUnit;
    }

    public int getId() {
        return id;
    }

    public BlockingQueue<Runnable> getQueue() {
        return queue;
    }

    public int queueSize() {
        return queue.size();
    }

    public boolean offerTask(Runnable task) {
        return queue.offer(task);
    }

    public void start(Thread thread) {
        this.thread = thread;
        thread.start();
    }

    public Thread getThread() {
        return thread;
    }

    public void interrupt() {
        stopped = true;
        if (thread != null) {
            thread.interrupt();
        }
    }

    @Override
    public void run() {
        String name = Thread.currentThread().getName();
        try {
            while (!stopped) {
                Runnable task;
                try {
                    task = queue.poll(keepAliveTime, timeUnit);
                } catch (InterruptedException e) {
                    // interrupt от shutdown/shutdownNow. Если пул свернулся — выходим.
                    if (stopped || pool.isShutdownNow()) {
                        break;
                    }
                    if (pool.isShutdown() && queue.isEmpty()) {
                        break;
                    }
                    // Иначе — это посторонний interrupt, продолжаем работать.
                    continue;
                }

                if (task == null) {
                    // 1) Пул в shutdown и очередь пуста → выходим, какой бы ни был corePoolSize.
                    if (pool.isShutdown() && queue.isEmpty()) {
                        return;
                    }
                    // 2) Обычный idle timeout. Завершаемся, только если пул переживёт это
                    //    и при этом не нарушим minSpareThreads.
                    if (pool.tryRetireWorker(this)) {
                        PoolLogger.log("[Worker] " + name + " idle timeout, stopping.");
                        return;
                    }
                    // Иначе остаёмся (мы — резерв либо part of corePoolSize).
                    continue;
                }

                // Перед выполнением проверяем, что пул не завершён аварийно.
                if (pool.isShutdownNow()) {
                    break;
                }

                pool.onTaskStart();
                try {
                    PoolLogger.log("[Worker] " + name + " executes " + describe(task));
                    task.run();
                } catch (Throwable t) {
                    PoolLogger.log("[Worker] " + name + " task threw: " + t);
                } finally {
                    pool.onTaskEnd();
                }
            }
        } finally {
            pool.workerTerminated(this);
            PoolLogger.log("[Worker] " + name + " terminated.");
        }
    }

    private static String describe(Runnable task) {
        return task.toString();
    }
}
