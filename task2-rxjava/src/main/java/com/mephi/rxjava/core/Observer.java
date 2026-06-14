package com.mephi.rxjava.core;

/**
 * Подписчик в реактивном потоке.
 *
 * Контракт совпадает с rx-классикой:
 *   onNext*    (любое число элементов)
 *   onComplete | onError   (ровно одно терминальное событие, после него — тишина)
 */
public interface Observer<T> {
    void onNext(T item);
    void onError(Throwable t);
    void onComplete();
}
