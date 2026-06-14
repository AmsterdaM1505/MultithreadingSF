package com.mephi.threadpool;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Пул потоков с настраиваемыми параметрами, индивидуальной очередью на
 * каждого воркера и алгоритмом распределения задач Round Robin.
 *
 * <p>Реализованные политики:
 * <ul>
 *   <li>{@code minSpareThreads} — поддержание минимального запаса воркеров;</li>
 *   <li>idle timeout — лишние (сверх corePoolSize) воркеры завершаются;</li>
 *   <li>политика отказа — CallerRuns (см. README).</li>
 * </ul>
 */
public class CustomThreadPool implements CustomExecutor {

    private final int corePoolSize;
    private final int maxPoolSize;
    private final long keepAliveTime;
    private final TimeUnit timeUnit;
    private final int queueSize;
    private final int minSpareThreads;

    private final CustomThreadFactory threadFactory;
    private final RejectionPolicy rejectionPolicy;

    private final List<Worker> workers = new ArrayList<>();
    private final ReentrantLock workersLock = new ReentrantLock();
    private final java.util.concurrent.locks.Condition terminationCondition = workersLock.newCondition();

    private final AtomicInteger rrCounter = new AtomicInteger(0);
    /** Сколько воркеров в данный момент выполняют задачу (а не висят на poll). */
    private final AtomicInteger activeWorkers = new AtomicInteger(0);

    private volatile boolean shutdown = false;
    private volatile boolean shutdownNow = false;

    public CustomThreadPool(int corePoolSize,
                            int maxPoolSize,
                            long keepAliveTime,
                            TimeUnit timeUnit,
                            int queueSize,
                            int minSpareThreads,
                            String poolName,
                            RejectionPolicy rejectionPolicy) {
        if (corePoolSize < 0 || maxPoolSize <= 0 || maxPoolSize < corePoolSize) {
            throw new IllegalArgumentException("Invalid pool size configuration");
        }
        if (queueSize <= 0) {
            throw new IllegalArgumentException("queueSize must be > 0");
        }
        if (minSpareThreads < 0 || minSpareThreads > maxPoolSize) {
            throw new IllegalArgumentException("Invalid minSpareThreads");
        }
        this.corePoolSize = corePoolSize;
        this.maxPoolSize = maxPoolSize;
        this.keepAliveTime = keepAliveTime;
        this.timeUnit = timeUnit;
        this.queueSize = queueSize;
        this.minSpareThreads = minSpareThreads;
        this.threadFactory = new CustomThreadFactory(poolName);
        this.rejectionPolicy = rejectionPolicy;

        // Прогреваем corePoolSize воркеров заранее.
        for (int i = 0; i < corePoolSize; i++) {
            addWorker();
        }
    }

    @Override
    public void execute(Runnable command) {
        if (command == null) {
            throw new NullPointerException("command");
        }
        if (shutdown || shutdownNow) {
            PoolLogger.log("[Rejected] Task " + command + " rejected: pool is shutting down");
            rejectionPolicy.reject(command, this);
            return;
        }

        // Если число свободных воркеров упало ниже резерва — добавляем нового
        // (но не выше maxPoolSize). Это покрывает требование minSpareThreads.
        ensureSpareWorkers();

        Worker target = pickWorkerRoundRobin();
        if (target != null && target.offerTask(command)) {
            PoolLogger.log("[Pool] Task accepted into queue #" + target.getId() + ": " + command);
            return;
        }

        // Все очереди заполнены. Пробуем поднять ещё один воркер,
        // если у пула есть запас по maxPoolSize.
        Worker fresh = addWorkerIfPossible();
        if (fresh != null && fresh.offerTask(command)) {
            PoolLogger.log("[Pool] Task accepted into queue #" + fresh.getId()
                    + " (new worker): " + command);
            return;
        }

        // Перегрузка — применяем политику отказа.
        PoolLogger.log("[Rejected] Task " + command + " was rejected due to overload!");
        rejectionPolicy.reject(command, this);
    }

    @Override
    public <T> Future<T> submit(Callable<T> callable) {
        if (callable == null) {
            throw new NullPointerException("callable");
        }
        FutureTask<T> future = new FutureTask<>(callable);
        execute(future);
        return future;
    }

    @Override
    public void shutdown() {
        shutdown = true;
        PoolLogger.log("[Pool] shutdown() initiated; waiting for tasks to drain");
        // Будим тех, кто висит на poll: они сами проверят isShutdown+empty queue
        // и завершатся. Уже занятых задачей мы не дёргаем — они дойдут сами.
        workersLock.lock();
        try {
            for (Worker w : workers) {
                if (w.queueSize() == 0) {
                    w.getThread().interrupt();
                }
            }
        } finally {
            workersLock.unlock();
        }
    }

    @Override
    public void shutdownNow() {
        shutdown = true;
        shutdownNow = true;
        PoolLogger.log("[Pool] shutdownNow() initiated; interrupting workers");
        workersLock.lock();
        try {
            for (Worker w : workers) {
                w.interrupt();
            }
        } finally {
            workersLock.unlock();
        }
    }

    public boolean isShutdown() {
        return shutdown;
    }

    public boolean isShutdownNow() {
        return shutdownNow;
    }

    public int getPoolSize() {
        workersLock.lock();
        try {
            return workers.size();
        } finally {
            workersLock.unlock();
        }
    }

    /**
     * Ожидание завершения всех воркеров. Возвращает {@code true},
     * если уложились в таймаут.
     */
    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
        long deadline = System.nanoTime() + unit.toNanos(timeout);
        workersLock.lock();
        try {
            while (!workers.isEmpty()) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    return false;
                }
                // Ждём с таймаутом, пока кто-то не уведомит об уходе.
                terminationCondition.awaitNanos(remaining);
            }
            return true;
        } finally {
            workersLock.unlock();
        }
    }

    // -------------------- внутренняя логика --------------------

    private void ensureSpareWorkers() {
        // "Спарный" воркер — это тот, чья очередь пуста и кто не выполняет задачу прямо сейчас.
        // Используем приближённую оценку: idleWorkers = poolSize - activeWorkers.
        workersLock.lock();
        try {
            int current = workers.size();
            int idle = current - activeWorkers.get();
            int needed = minSpareThreads - idle;
            while (needed > 0 && current < maxPoolSize) {
                addWorkerLocked();
                current++;
                needed--;
            }
        } finally {
            workersLock.unlock();
        }
    }

    private Worker pickWorkerRoundRobin() {
        workersLock.lock();
        try {
            if (workers.isEmpty()) {
                return null;
            }
            int size = workers.size();
            // Полный круг: ищем первого, у кого есть место в очереди.
            for (int i = 0; i < size; i++) {
                int idx = Math.floorMod(rrCounter.getAndIncrement(), size);
                Worker w = workers.get(idx);
                if (w.queueSize() < queueSize) {
                    return w;
                }
            }
            return null;
        } finally {
            workersLock.unlock();
        }
    }

    private Worker addWorkerIfPossible() {
        workersLock.lock();
        try {
            if (workers.size() >= maxPoolSize) {
                return null;
            }
            return addWorkerLocked();
        } finally {
            workersLock.unlock();
        }
    }

    private Worker addWorker() {
        workersLock.lock();
        try {
            return addWorkerLocked();
        } finally {
            workersLock.unlock();
        }
    }

    private Worker addWorkerLocked() {
        int id = workers.size() + 1;
        Worker w = new Worker(id, queueSize, this, keepAliveTime, timeUnit);
        Thread t = threadFactory.newThread(w);
        workers.add(w);
        w.start(t);
        return w;
    }

    /** Воркер сообщает, что хочет завершиться по idle timeout. */
    boolean tryRetireWorker(Worker w) {
        workersLock.lock();
        try {
            int size = workers.size();
            if (size <= corePoolSize) {
                return false;
            }
            int idle = size - activeWorkers.get();
            // После ухода: idle' = idle - 1 (он сам сейчас idle), но нужно убедиться,
            // что мы не нарушаем minSpareThreads.
            if (idle - 1 < minSpareThreads) {
                return false;
            }
            workers.remove(w);
            terminationCondition.signalAll();
            return true;
        } finally {
            workersLock.unlock();
        }
    }

    /** Вызывается воркером при окончательном завершении. */
    void workerTerminated(Worker w) {
        workersLock.lock();
        try {
            workers.remove(w);
            terminationCondition.signalAll();
        } finally {
            workersLock.unlock();
        }
    }

    /** Хуки активности задач (вызываются из Worker через рефлекторно вынесенный счётчик). */
    void onTaskStart() {
        activeWorkers.incrementAndGet();
    }

    void onTaskEnd() {
        activeWorkers.decrementAndGet();
    }

    /**
     * Снимок состояния пула для отладки/демонстрации.
     */
    public String snapshot() {
        workersLock.lock();
        try {
            StringBuilder sb = new StringBuilder("Pool[size=").append(workers.size())
                    .append(", active=").append(activeWorkers.get())
                    .append(", queues=");
            for (Iterator<Worker> it = workers.iterator(); it.hasNext(); ) {
                Worker w = it.next();
                sb.append('#').append(w.getId()).append(':').append(w.queueSize());
                if (it.hasNext()) sb.append(',');
            }
            return sb.append(']').toString();
        } finally {
            workersLock.unlock();
        }
    }

    // ---- builder для удобства ----

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private int corePoolSize = 2;
        private int maxPoolSize = 4;
        private long keepAliveTime = 5;
        private TimeUnit timeUnit = TimeUnit.SECONDS;
        private int queueSize = 5;
        private int minSpareThreads = 1;
        private String poolName = "MyPool";
        private RejectionPolicy rejectionPolicy = RejectionPolicy.callerRuns();

        public Builder corePoolSize(int v) { this.corePoolSize = v; return this; }
        public Builder maxPoolSize(int v) { this.maxPoolSize = v; return this; }
        public Builder keepAliveTime(long v, TimeUnit u) { this.keepAliveTime = v; this.timeUnit = u; return this; }
        public Builder queueSize(int v) { this.queueSize = v; return this; }
        public Builder minSpareThreads(int v) { this.minSpareThreads = v; return this; }
        public Builder poolName(String v) { this.poolName = v; return this; }
        public Builder rejectionPolicy(RejectionPolicy p) { this.rejectionPolicy = p; return this; }

        public CustomThreadPool build() {
            return new CustomThreadPool(corePoolSize, maxPoolSize, keepAliveTime, timeUnit,
                    queueSize, minSpareThreads, poolName, rejectionPolicy);
        }
    }

    /** Политика отказа — функциональный интерфейс, чтобы легко подменять. */
    @FunctionalInterface
    public interface RejectionPolicy {
        void reject(Runnable task, CustomThreadPool pool);

        /** CallerRuns: задача выполняется в потоке, который её отправил. */
        static RejectionPolicy callerRuns() {
            return (task, pool) -> {
                if (!pool.isShutdown()) {
                    PoolLogger.log("[Rejected->CallerRuns] Executing " + task + " in caller thread "
                            + Thread.currentThread().getName());
                    task.run();
                }
            };
        }

        /** Abort: выбрасываем RejectedExecutionException. */
        static RejectionPolicy abort() {
            return (task, pool) -> {
                throw new RejectedExecutionException("Task " + task + " rejected");
            };
        }

        /** Discard: молча игнорируем задачу. */
        static RejectionPolicy discard() {
            return (task, pool) -> { /* drop */ };
        }
    }
}
