package com.mephi.rxjava;

import com.mephi.rxjava.core.Disposable;
import com.mephi.rxjava.core.Observable;
import com.mephi.rxjava.scheduler.IOThreadScheduler;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class DisposableTest {

    @Test
    void disposeStopsDeliveryOfSubsequentItems() throws Exception {
        IOThreadScheduler scheduler = new IOThreadScheduler();
        AtomicInteger received = new AtomicInteger(0);
        CountDownLatch firstItem = new CountDownLatch(1);

        Disposable d = Observable.<Integer>create(o -> {
                    for (int i = 0; i < 100; i++) {
                        o.onNext(i);
                        Thread.sleep(20);
                    }
                    o.onComplete();
                })
                .subscribeOn(scheduler)
                .subscribe(x -> {
                    received.incrementAndGet();
                    firstItem.countDown();
                });

        // дожидаемся хотя бы одного элемента и отписываемся
        assertTrue(firstItem.await(1, TimeUnit.SECONDS));
        d.dispose();
        assertTrue(d.isDisposed());

        int snapshot = received.get();
        Thread.sleep(300);
        // больше пары-тройки элементов после dispose() не должно прийти —
        // источник продолжает работать, но SafeObserver глушит сигнал вниз.
        assertTrue(received.get() - snapshot <= 1,
                "received grew too much after dispose: " + snapshot + " -> " + received.get());
        scheduler.shutdown();
    }

    @Test
    void disposableEmptyToggles() {
        Disposable d = Disposable.empty();
        assertFalse(d.isDisposed());
        d.dispose();
        assertTrue(d.isDisposed());
    }
}
