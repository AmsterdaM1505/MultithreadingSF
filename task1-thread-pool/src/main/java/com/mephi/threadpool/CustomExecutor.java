package com.mephi.threadpool;

import java.util.concurrent.Callable;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;

/**
 * Расширение стандартного {@link Executor}, добавляющее метод {@code submit}
 * для задач, возвращающих результат, и методы управления жизненным циклом пула.
 */
public interface CustomExecutor extends Executor {

    @Override
    void execute(Runnable command);

    <T> Future<T> submit(Callable<T> callable);

    void shutdown();

    void shutdownNow();
}
