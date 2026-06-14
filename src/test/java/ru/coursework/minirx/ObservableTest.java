package ru.coursework.minirx;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class ObservableTest {
    @Test
    void shouldEmitItemsAndComplete() {
        List<Integer> result = new ArrayList<>();
        AtomicReference<Boolean> completed = new AtomicReference<>(false);

        Observable.just(1, 2, 3)
                .subscribe(new Observer<>() {
                    @Override
                    public void onNext(Integer item) {
                        result.add(item);
                    }

                    @Override
                    public void onError(Throwable t) {
                        fail(t);
                    }

                    @Override
                    public void onComplete() {
                        completed.set(true);
                    }
                });

        assertEquals(List.of(1, 2, 3), result);
        assertTrue(completed.get());
    }

    @Test
    void shouldMapItems() {
        List<Integer> result = new ArrayList<>();

        Observable.just(1, 2, 3)
                .map(number -> number * 2)
                .subscribe(new TestObserver<>(result));

        assertEquals(List.of(2, 4, 6), result);
    }

    @Test
    void shouldFilterItems() {
        List<Integer> result = new ArrayList<>();

        Observable.just(1, 2, 3, 4, 5)
                .filter(number -> number % 2 == 0)
                .subscribe(new TestObserver<>(result));

        assertEquals(List.of(2, 4), result);
    }

    @Test
    void shouldFlatMapItems() {
        List<String> result = new ArrayList<>();

        Observable.just("A", "B")
                .flatMap(letter -> Observable.just(letter + "1", letter + "2"))
                .subscribe(new TestObserver<>(result));

        assertEquals(List.of("A1", "A2", "B1", "B2"), result);
    }

    @Test
    void shouldSendErrorsToOnError() {
        AtomicReference<Throwable> error = new AtomicReference<>();

        Observable.just(1, 0)
                .map(number -> 10 / number)
                .subscribe(new Observer<>() {
                    @Override
                    public void onNext(Integer item) {
                    }

                    @Override
                    public void onError(Throwable t) {
                        error.set(t);
                    }

                    @Override
                    public void onComplete() {
                    }
                });

        assertNotNull(error.get());
        assertInstanceOf(ArithmeticException.class, error.get());
    }

    @Test
    void shouldUseSubscribeOnScheduler() throws InterruptedException {
        Scheduler scheduler = new SingleThreadScheduler();
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> threadName = new AtomicReference<>();

        Observable.<Integer>create(emitter -> {
                    threadName.set(Thread.currentThread().getName());
                    emitter.onNext(1);
                    emitter.onComplete();
                })
                .subscribeOn(scheduler)
                .subscribe(new Observer<>() {
                    @Override
                    public void onNext(Integer item) {
                    }

                    @Override
                    public void onError(Throwable t) {
                        fail(t);
                    }

                    @Override
                    public void onComplete() {
                        latch.countDown();
                    }
                });

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertTrue(threadName.get().startsWith("single-scheduler-"));

        scheduler.shutdown();
    }

    @Test
    void shouldUseObserveOnScheduler() throws InterruptedException {
        Scheduler scheduler = new SingleThreadScheduler();
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> threadName = new AtomicReference<>();

        Observable.just(1)
                .observeOn(scheduler)
                .subscribe(new Observer<>() {
                    @Override
                    public void onNext(Integer item) {
                        threadName.set(Thread.currentThread().getName());
                    }

                    @Override
                    public void onError(Throwable t) {
                        fail(t);
                    }

                    @Override
                    public void onComplete() {
                        latch.countDown();
                    }
                });

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertTrue(threadName.get().startsWith("single-scheduler-"));

        scheduler.shutdown();
    }

    @Test
    void shouldStopEmittingAfterDispose() {
        List<Integer> result = new ArrayList<>();

        final Disposable[] disposableRef = new Disposable[1];

        disposableRef[0] = Observable.<Integer>create(emitter -> {
                    emitter.onNext(1);
                    emitter.onNext(2);
                    emitter.onNext(3);
                    emitter.onComplete();
                })
                .subscribe(new Observer<>() {
                    @Override
                    public void onNext(Integer item) {
                        result.add(item);
                        if (item == 1) {
                            disposableRef[0].dispose();
                        }
                    }

                    @Override
                    public void onError(Throwable t) {
                        fail(t);
                    }

                    @Override
                    public void onComplete() {
                    }
                });

        assertEquals(List.of(1), result);
        assertTrue(disposableRef[0].isDisposed());
    }

    private static class TestObserver<T> implements Observer<T> {
        private final List<T> result;

        private TestObserver(List<T> result) {
            this.result = result;
        }

        @Override
        public void onNext(T item) {
            result.add(item);
        }

        @Override
        public void onError(Throwable t) {
            fail(t);
        }

        @Override
        public void onComplete() {
        }
    }
}
