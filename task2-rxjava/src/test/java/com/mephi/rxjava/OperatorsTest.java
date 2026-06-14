package com.mephi.rxjava;

import com.mephi.rxjava.core.Observable;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class OperatorsTest {

    @Test
    void mapTransformsValues() {
        List<String> got = new ArrayList<>();
        Observable.<Integer>create(o -> {
                    o.onNext(1); o.onNext(2); o.onNext(3); o.onComplete();
                })
                .map(x -> "v" + x)
                .subscribe(got::add);
        assertEquals(List.of("v1", "v2", "v3"), got);
    }

    @Test
    void filterDropsByPredicate() {
        List<Integer> got = new ArrayList<>();
        Observable.<Integer>create(o -> {
                    for (int i = 1; i <= 6; i++) o.onNext(i);
                    o.onComplete();
                })
                .filter(x -> x % 2 == 0)
                .subscribe(got::add);
        assertEquals(List.of(2, 4, 6), got);
    }

    @Test
    void mapAndFilterChain() {
        List<Integer> got = new ArrayList<>();
        AtomicBoolean done = new AtomicBoolean(false);
        Observable.<Integer>create(o -> {
                    for (int i = 1; i <= 5; i++) o.onNext(i);
                    o.onComplete();
                })
                .map(x -> x * x)            // 1,4,9,16,25
                .filter(x -> x > 5)          //   9,16,25
                .subscribe(got::add, t -> fail(t), () -> done.set(true));
        assertEquals(List.of(9, 16, 25), got);
        assertTrue(done.get());
    }

    @Test
    void mapPropagatesErrorFromMapper() {
        AtomicReference<Throwable> err = new AtomicReference<>();
        Observable.<Integer>create(o -> { o.onNext(1); o.onComplete(); })
                .map(x -> { throw new IllegalArgumentException("bad"); })
                .subscribe(x -> fail("no value expected"), err::set);
        assertNotNull(err.get());
        assertEquals("bad", err.get().getMessage());
    }

    @Test
    void flatMapExpandsEachValue() {
        List<String> got = new ArrayList<>();
        Observable.<Integer>create(o -> {
                    o.onNext(1); o.onNext(2); o.onComplete();
                })
                .flatMap(n -> Observable.<String>create(inner -> {
                    inner.onNext(n + "a");
                    inner.onNext(n + "b");
                    inner.onComplete();
                }))
                .subscribe(got::add);
        assertEquals(List.of("1a", "1b", "2a", "2b"), got);
    }

    @Test
    void flatMapPropagatesInnerError() {
        AtomicReference<Throwable> err = new AtomicReference<>();
        Observable.<Integer>create(o -> { o.onNext(1); o.onComplete(); })
                .flatMap(n -> Observable.<Integer>create(inner -> {
                    inner.onNext(10);
                    inner.onError(new RuntimeException("inner-fail"));
                }))
                .subscribe(x -> {}, err::set);
        assertNotNull(err.get());
        assertEquals("inner-fail", err.get().getMessage());
    }
}
