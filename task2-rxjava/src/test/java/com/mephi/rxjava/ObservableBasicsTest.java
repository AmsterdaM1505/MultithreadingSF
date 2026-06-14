package com.mephi.rxjava;

import com.mephi.rxjava.core.Observable;
import com.mephi.rxjava.core.Observer;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class ObservableBasicsTest {

    @Test
    void emitsItemsAndCompletes() {
        List<Integer> received = new ArrayList<>();
        AtomicBoolean completed = new AtomicBoolean(false);

        Observable.<Integer>create(o -> {
            o.onNext(1);
            o.onNext(2);
            o.onNext(3);
            o.onComplete();
        }).subscribe(
                received::add,
                err -> fail("unexpected error"),
                () -> completed.set(true)
        );

        assertEquals(List.of(1, 2, 3), received);
        assertTrue(completed.get());
    }

    @Test
    void emitsErrorAndStops() {
        List<Integer> received = new ArrayList<>();
        AtomicReference<Throwable> err = new AtomicReference<>();

        Observable.<Integer>create(o -> {
            o.onNext(1);
            o.onError(new IllegalStateException("nope"));
            o.onNext(2); // должен быть отброшен SafeObserver
        }).subscribe(received::add, err::set);

        assertEquals(List.of(1), received);
        assertNotNull(err.get());
        assertEquals("nope", err.get().getMessage());
    }

    @Test
    void throwInSourceConvertedToOnError() {
        AtomicReference<Throwable> err = new AtomicReference<>();
        Observable.<Integer>create(o -> { throw new RuntimeException("boom"); })
                .subscribe(x -> {}, err::set);
        assertNotNull(err.get());
        assertEquals("boom", err.get().getMessage());
    }

    @Test
    void noEmissionsAfterCompleteEvenIfSourceMisbehaves() {
        List<Integer> received = new ArrayList<>();

        Observable.<Integer>create(o -> {
            o.onNext(1);
            o.onComplete();
            o.onNext(2);    // должен быть отброшен
            o.onComplete(); // дубль игнорируется
        }).subscribe(new Observer<Integer>() {
            @Override public void onNext(Integer item) { received.add(item); }
            @Override public void onError(Throwable t) { fail(t); }
            @Override public void onComplete() { /* ok */ }
        });

        assertEquals(List.of(1), received);
    }
}
