package com.mephi.rxjava.core;

/**
 * Декоратор Observer, обеспечивающий два правила контракта:
 *  1. после dispose() сигналы вниз больше не идут;
 *  2. после первого терминального события (onError/onComplete) других не пропускаем.
 *
 * Сам наследует Disposable, поэтому может использоваться как ручка для отмены подписки.
 */
public class SafeObserver<T> implements Observer<T>, Disposable {

    private final Observer<? super T> downstream;
    private volatile boolean done = false;
    private volatile boolean disposed = false;

    public SafeObserver(Observer<? super T> downstream) {
        this.downstream = downstream;
    }

    @Override
    public void onNext(T item) {
        if (done || disposed) return;
        try {
            downstream.onNext(item);
        } catch (Throwable t) {
            onError(t);
        }
    }

    @Override
    public void onError(Throwable t) {
        if (done || disposed) return;
        done = true;
        try {
            downstream.onError(t);
        } catch (Throwable ignored) {
            // downstream сломан — больше делать нечего.
        }
    }

    @Override
    public void onComplete() {
        if (done || disposed) return;
        done = true;
        try {
            downstream.onComplete();
        } catch (Throwable ignored) {
            // тот же случай
        }
    }

    @Override
    public void dispose() {
        disposed = true;
    }

    @Override
    public boolean isDisposed() {
        return disposed || done;
    }
}
