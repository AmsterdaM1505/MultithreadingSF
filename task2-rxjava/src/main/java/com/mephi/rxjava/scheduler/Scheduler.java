package com.mephi.rxjava.scheduler;

/**
 * Абстракция планировщика — куда сместить выполнение задачи.
 * Намеренно минимальный API: один метод {@code execute}.
 */
public interface Scheduler {
    void execute(Runnable task);

    /** Освобождает внутренние ресурсы (пулы потоков). */
    default void shutdown() {
        // по умолчанию ничего
    }
}
