package com.mephi.rxjava;

import com.mephi.rxjava.core.Observable;
import com.mephi.rxjava.scheduler.ComputationScheduler;
import com.mephi.rxjava.scheduler.IOThreadScheduler;
import com.mephi.rxjava.scheduler.SingleThreadScheduler;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class SchedulerTest {

    @Test
    void subscribeOnRunsSourceOnSchedulerThread() throws Exception {
        IOThreadScheduler scheduler = new IOThreadScheduler();
        AtomicReference<String> producerThread = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(1);

        Observable.<Integer>create(o -> {
                    producerThread.set(Thread.currentThread().getName());
                    o.onNext(1);
                    o.onComplete();
                })
                .subscribeOn(scheduler)
                .subscribe(x -> {}, t -> {}, latch::countDown);

        assertTrue(latch.await(2, TimeUnit.SECONDS), "timed out");
        assertNotEquals(Thread.currentThread().getName(), producerThread.get());
        assertTrue(producerThread.get().startsWith("rx-io-"));
        scheduler.shutdown();
    }

    @Test
    void observeOnSwitchesConsumerThread() throws Exception {
        ComputationScheduler scheduler = new ComputationScheduler(2);
        AtomicReference<String> consumerThread = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(1);

        Observable.<Integer>create(o -> { o.onNext(42); o.onComplete(); })
                .observeOn(scheduler)
                .subscribe(
                        x -> consumerThread.set(Thread.currentThread().getName()),
                        t -> {},
                        latch::countDown
                );

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertTrue(consumerThread.get().startsWith("rx-comp-"));
        scheduler.shutdown();
    }

    @Test
    void singleThreadSchedulerExecutesSequentially() throws Exception {
        SingleThreadScheduler scheduler = new SingleThreadScheduler();
        Set<String> threads = java.util.Collections.synchronizedSet(new HashSet<>());
        CountDownLatch latch = new CountDownLatch(1);

        Observable.<Integer>create(o -> {
                    for (int i = 0; i < 100; i++) o.onNext(i);
                    o.onComplete();
                })
                .observeOn(scheduler)
                .subscribe(
                        x -> threads.add(Thread.currentThread().getName()),
                        t -> {},
                        latch::countDown
                );

        assertTrue(latch.await(3, TimeUnit.SECONDS));
        assertEquals(1, threads.size(), "all callbacks must run on a single thread");
        assertTrue(threads.iterator().next().startsWith("rx-single-"));
        scheduler.shutdown();
    }

    @Test
    void subscribeOnAndObserveOnCombine() throws Exception {
        IOThreadScheduler io = new IOThreadScheduler();
        ComputationScheduler comp = new ComputationScheduler(2);
        AtomicReference<String> produceThread = new AtomicReference<>();
        AtomicReference<String> consumeThread = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(1);

        Observable.<Integer>create(o -> {
                    produceThread.set(Thread.currentThread().getName());
                    o.onNext(1);
                    o.onComplete();
                })
                .subscribeOn(io)
                .observeOn(comp)
                .subscribe(
                        x -> consumeThread.set(Thread.currentThread().getName()),
                        t -> {},
                        latch::countDown
                );

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertTrue(produceThread.get().startsWith("rx-io-"));
        assertTrue(consumeThread.get().startsWith("rx-comp-"));
        io.shutdown();
        comp.shutdown();
    }
}
