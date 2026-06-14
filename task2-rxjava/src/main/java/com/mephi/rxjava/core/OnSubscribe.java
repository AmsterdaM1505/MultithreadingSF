package com.mephi.rxjava.core;

/**
 * Источник элементов Observable. Вызывается в момент подписки —
 * лямбда получает Observer и эмитит в него данные.
 */
@FunctionalInterface
public interface OnSubscribe<T> {
    void subscribe(Observer<? super T> observer) throws Throwable;
}
