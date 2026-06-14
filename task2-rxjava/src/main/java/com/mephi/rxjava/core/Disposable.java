package com.mephi.rxjava.core;

/**
 * Позволяет отменить подписку. После {@code dispose()} обертка-Observer
 * перестаёт пробрасывать вниз сигналы {@code onNext/onError/onComplete}.
 */
public interface Disposable {
    void dispose();
    boolean isDisposed();

    static Disposable empty() {
        return new Disposable() {
            private volatile boolean disposed = false;
            @Override public void dispose() { disposed = true; }
            @Override public boolean isDisposed() { return disposed; }
        };
    }
}
