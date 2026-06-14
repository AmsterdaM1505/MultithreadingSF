package com.mephi.rxjava.scheduler;

/**
 * Удобная фасада для получения готовых синглтонов планировщиков
 * (по примеру {@code rx.Schedulers}).
 */
public final class Schedulers {

    private Schedulers() {}

    private static final IOThreadScheduler IO = new IOThreadScheduler();
    private static final ComputationScheduler COMP = new ComputationScheduler();
    private static final SingleThreadScheduler SINGLE = new SingleThreadScheduler();

    public static Scheduler io() {
        return IO;
    }

    public static Scheduler computation() {
        return COMP;
    }

    public static Scheduler single() {
        return SINGLE;
    }
}
