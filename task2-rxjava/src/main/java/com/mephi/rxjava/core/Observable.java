package com.mephi.rxjava.core;

import com.mephi.rxjava.scheduler.Scheduler;

import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Реактивный поток данных, ленивый и push-ориентированный.
 *
 * <p>Источник ({@link OnSubscribe}) запускается только в момент подписки.
 * Каждый оператор ({@code map}, {@code filter}, {@code flatMap},
 * {@code subscribeOn}, {@code observeOn}) возвращает новый Observable
 * с обёрнутым источником — это позволяет строить пайплайны простой композицией.
 */
public class Observable<T> {

    private final OnSubscribe<T> source;

    protected Observable(OnSubscribe<T> source) {
        this.source = source;
    }

    /** Базовая фабрика. Пользователь сам решает, что и когда эмитить. */
    public static <T> Observable<T> create(OnSubscribe<T> source) {
        return new Observable<>(source);
    }

    // ------------------- подписка -------------------

    /** Подписка с тремя коллбэками. */
    public Disposable subscribe(Observer<? super T> observer) {
        SafeObserver<T> safe = new SafeObserver<>(observer);
        try {
            source.subscribe(safe);
        } catch (Throwable t) {
            safe.onError(t);
        }
        return safe;
    }

    /** Упрощённая подписка только на onNext. */
    public Disposable subscribe(java.util.function.Consumer<? super T> onNext) {
        return subscribe(onNext, Throwable::printStackTrace, () -> {});
    }

    /** Упрощённая подписка на onNext + onError. */
    public Disposable subscribe(java.util.function.Consumer<? super T> onNext,
                                java.util.function.Consumer<? super Throwable> onError) {
        return subscribe(onNext, onError, () -> {});
    }

    /** Полная функциональная подписка. */
    public Disposable subscribe(java.util.function.Consumer<? super T> onNext,
                                java.util.function.Consumer<? super Throwable> onError,
                                Runnable onComplete) {
        return subscribe(new Observer<T>() {
            @Override public void onNext(T item) { onNext.accept(item); }
            @Override public void onError(Throwable t) { onError.accept(t); }
            @Override public void onComplete() { onComplete.run(); }
        });
    }

    // ------------------- операторы преобразования -------------------

    public <R> Observable<R> map(Function<? super T, ? extends R> mapper) {
        return new Observable<>(downstream -> source.subscribe(new Observer<T>() {
            @Override public void onNext(T item) {
                try {
                    downstream.onNext(mapper.apply(item));
                } catch (Throwable t) {
                    downstream.onError(t);
                }
            }
            @Override public void onError(Throwable t) { downstream.onError(t); }
            @Override public void onComplete() { downstream.onComplete(); }
        }));
    }

    public Observable<T> filter(Predicate<? super T> predicate) {
        return new Observable<>(downstream -> source.subscribe(new Observer<T>() {
            @Override public void onNext(T item) {
                try {
                    if (predicate.test(item)) {
                        downstream.onNext(item);
                    }
                } catch (Throwable t) {
                    downstream.onError(t);
                }
            }
            @Override public void onError(Throwable t) { downstream.onError(t); }
            @Override public void onComplete() { downstream.onComplete(); }
        }));
    }

    /**
     * flatMap: каждый входящий элемент превращается во вложенный Observable,
     * элементы из которого транслируются дальше. Завершение вниз — только
     * когда внешний поток закончен и все внутренние подписки тоже закрыты.
     *
     * Реализация sequential (концат): достаточно для семантики курсовой и
     * не вносит проблем с порядком.
     */
    public <R> Observable<R> flatMap(Function<? super T, ? extends Observable<? extends R>> mapper) {
        return new Observable<>(downstream -> source.subscribe(new Observer<T>() {
            private final java.util.concurrent.atomic.AtomicInteger active =
                    new java.util.concurrent.atomic.AtomicInteger(1); // +1 за внешний поток
            private final java.util.concurrent.atomic.AtomicBoolean terminated =
                    new java.util.concurrent.atomic.AtomicBoolean(false);

            @Override
            public void onNext(T item) {
                Observable<? extends R> inner;
                try {
                    inner = mapper.apply(item);
                } catch (Throwable t) {
                    fail(t);
                    return;
                }
                active.incrementAndGet();
                inner.subscribe(new Observer<R>() {
                    @Override public void onNext(R r) {
                        if (!terminated.get()) downstream.onNext(r);
                    }
                    @Override public void onError(Throwable t) { fail(t); }
                    @Override public void onComplete() { maybeFinish(); }
                });
            }

            @Override public void onError(Throwable t) { fail(t); }

            @Override public void onComplete() { maybeFinish(); }

            private void maybeFinish() {
                if (active.decrementAndGet() == 0 && terminated.compareAndSet(false, true)) {
                    downstream.onComplete();
                }
            }

            private void fail(Throwable t) {
                if (terminated.compareAndSet(false, true)) {
                    downstream.onError(t);
                }
            }
        }));
    }

    // ------------------- управление потоками -------------------

    /**
     * Подписка (т.е. запуск источника) переносится на указанный Scheduler.
     * Полезно для «тяжёлых» источников, которые читают I/O или долго грузят
     * данные — чтобы не блокировать вызывающий поток.
     */
    public Observable<T> subscribeOn(Scheduler scheduler) {
        return new Observable<>(downstream ->
                scheduler.execute(() -> {
                    try {
                        source.subscribe(downstream);
                    } catch (Throwable t) {
                        downstream.onError(t);
                    }
                }));
    }

    /**
     * Доставка событий downstream-у переносится на указанный Scheduler.
     * Полезно, когда обработка элементов должна выполняться на другом пуле
     * (например, источник на IO, дальше — computation).
     */
    public Observable<T> observeOn(Scheduler scheduler) {
        return new Observable<>(downstream -> source.subscribe(new Observer<T>() {
            @Override public void onNext(T item) {
                scheduler.execute(() -> downstream.onNext(item));
            }
            @Override public void onError(Throwable t) {
                scheduler.execute(() -> downstream.onError(t));
            }
            @Override public void onComplete() {
                scheduler.execute(downstream::onComplete);
            }
        }));
    }
}
