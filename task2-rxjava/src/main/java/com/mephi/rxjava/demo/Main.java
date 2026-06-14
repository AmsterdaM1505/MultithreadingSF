package com.mephi.rxjava.demo;

import com.mephi.rxjava.core.Disposable;
import com.mephi.rxjava.core.Observable;
import com.mephi.rxjava.scheduler.Schedulers;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Демонстрация работы своей RxJava. Запуск:
 *   mvn -q exec:java
 * либо
 *   java -cp target/classes com.mephi.rxjava.demo.Main
 */
public class Main {

    public static void main(String[] args) throws Exception {
        // 1) Простейший поток
        System.out.println("=== 1) create + subscribe ===");
        Observable.create(o -> {
            o.onNext("hello");
            o.onNext("rx");
            o.onComplete();
        }).subscribe(
                x -> System.out.println("got: " + x),
                err -> System.err.println("err: " + err),
                () -> System.out.println("done")
        );

        // 2) map + filter
        System.out.println("\n=== 2) map + filter ===");
        Observable.<Integer>create(o -> {
                    for (int i = 1; i <= 10; i++) o.onNext(i);
                    o.onComplete();
                })
                .filter(x -> x % 2 == 0)
                .map(x -> "even=" + x)
                .subscribe(System.out::println);

        // 3) flatMap
        System.out.println("\n=== 3) flatMap ===");
        Observable.<Integer>create(o -> {
                    o.onNext(1);
                    o.onNext(2);
                    o.onNext(3);
                    o.onComplete();
                })
                .flatMap(n -> Observable.<String>create(inner -> {
                    inner.onNext(n + "-a");
                    inner.onNext(n + "-b");
                    inner.onComplete();
                }))
                .subscribe(System.out::println);

        // 4) Обработка ошибок
        System.out.println("\n=== 4) onError ===");
        Observable.<Integer>create(o -> {
                    o.onNext(1);
                    o.onNext(2);
                    throw new RuntimeException("boom");
                })
                .map(x -> x * 10)
                .subscribe(
                        x -> System.out.println("ok: " + x),
                        err -> System.out.println("caught: " + err.getMessage())
                );

        // 5) subscribeOn + observeOn
        System.out.println("\n=== 5) subscribeOn(io) + observeOn(computation) ===");
        CountDownLatch latch = new CountDownLatch(1);
        Observable.<Integer>create(o -> {
                    System.out.println("  produce in: " + Thread.currentThread().getName());
                    for (int i = 1; i <= 3; i++) o.onNext(i);
                    o.onComplete();
                })
                .subscribeOn(Schedulers.io())
                .map(x -> {
                    System.out.println("  map in:    " + Thread.currentThread().getName() + " -> " + x);
                    return x * x;
                })
                .observeOn(Schedulers.computation())
                .subscribe(
                        x -> System.out.println("  consume in: " + Thread.currentThread().getName() + " value=" + x),
                        Throwable::printStackTrace,
                        latch::countDown
                );
        latch.await(5, TimeUnit.SECONDS);

        // 6) Disposable
        System.out.println("\n=== 6) Disposable: отписываемся после первого элемента ===");
        Disposable d = Observable.<Integer>create(o -> {
                    for (int i = 1; i <= 5; i++) {
                        o.onNext(i);
                        Thread.sleep(50);
                    }
                    o.onComplete();
                })
                .subscribeOn(Schedulers.io())
                .subscribe(x -> System.out.println("  got: " + x));
        Thread.sleep(120);
        d.dispose();
        System.out.println("  disposed = " + d.isDisposed());
        Thread.sleep(400);

        System.out.println("\nAll demos finished.");
        System.exit(0);
    }
}
