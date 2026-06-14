package ru.coursework.minirx;

import java.util.Objects;
import java.util.function.Function;
import java.util.function.Predicate;

public class Observable<T> {
    private final OnSubscribe<T> source;
    private final Scheduler subscribeScheduler;
    private final Scheduler observeScheduler;

    private Observable(OnSubscribe<T> source, Scheduler subscribeScheduler, Scheduler observeScheduler) {
        this.source = Objects.requireNonNull(source);
        this.subscribeScheduler = subscribeScheduler;
        this.observeScheduler = observeScheduler;
    }

    public static <T> Observable<T> create(OnSubscribe<T> source) {
        return new Observable<>(source, null, null);
    }

    @SafeVarargs
    public static <T> Observable<T> just(T... items) {
        return create(emitter -> {
            for (T item : items) {
                if (emitter.isDisposed()) {
                    return;
                }
                emitter.onNext(item);
            }

            if (!emitter.isDisposed()) {
                emitter.onComplete();
            }
        });
    }

    public Disposable subscribe(Observer<T> observer) {
        Objects.requireNonNull(observer);

        SimpleDisposable disposable = new SimpleDisposable();

        Runnable subscribeTask = () -> {
            if (disposable.isDisposed()) {
                return;
            }

            try {
                source.subscribe(new SafeEmitter<>(observer, disposable, observeScheduler));
            } catch (Throwable t) {
                if (!disposable.isDisposed()) {
                    deliverError(observer, disposable, t);
                }
            }
        };

        if (subscribeScheduler != null) {
            subscribeScheduler.execute(subscribeTask);
        } else {
            subscribeTask.run();
        }

        return disposable;
    }

    public <R> Observable<R> map(Function<? super T, ? extends R> mapper) {
        Objects.requireNonNull(mapper);

        return new Observable<>(emitter -> Observable.this.subscribe(new Observer<>() {
            @Override
            public void onNext(T item) {
                if (emitter.isDisposed()) {
                    return;
                }

                try {
                    emitter.onNext(mapper.apply(item));
                } catch (Throwable t) {
                    emitter.onError(t);
                }
            }

            @Override
            public void onError(Throwable t) {
                emitter.onError(t);
            }

            @Override
            public void onComplete() {
                emitter.onComplete();
            }
        }), subscribeScheduler, observeScheduler);
    }

    public Observable<T> filter(Predicate<? super T> predicate) {
        Objects.requireNonNull(predicate);

        return new Observable<>(emitter -> Observable.this.subscribe(new Observer<>() {
            @Override
            public void onNext(T item) {
                if (emitter.isDisposed()) {
                    return;
                }

                try {
                    if (predicate.test(item)) {
                        emitter.onNext(item);
                    }
                } catch (Throwable t) {
                    emitter.onError(t);
                }
            }

            @Override
            public void onError(Throwable t) {
                emitter.onError(t);
            }

            @Override
            public void onComplete() {
                emitter.onComplete();
            }
        }), subscribeScheduler, observeScheduler);
    }

    public <R> Observable<R> flatMap(Function<? super T, Observable<R>> mapper) {
        Objects.requireNonNull(mapper);

        return new Observable<>(emitter -> Observable.this.subscribe(new Observer<>() {
            @Override
            public void onNext(T item) {
                if (emitter.isDisposed()) {
                    return;
                }

                try {
                    Observable<R> innerObservable = mapper.apply(item);
                    innerObservable.subscribe(new Observer<>() {
                        @Override
                        public void onNext(R innerItem) {
                            emitter.onNext(innerItem);
                        }

                        @Override
                        public void onError(Throwable t) {
                            emitter.onError(t);
                        }

                        @Override
                        public void onComplete() {
                            // Завершение внутреннего Observable не завершает внешний поток.
                        }
                    });
                } catch (Throwable t) {
                    emitter.onError(t);
                }
            }

            @Override
            public void onError(Throwable t) {
                emitter.onError(t);
            }

            @Override
            public void onComplete() {
                emitter.onComplete();
            }
        }), subscribeScheduler, observeScheduler);
    }

    public Observable<T> subscribeOn(Scheduler scheduler) {
        return new Observable<>(source, Objects.requireNonNull(scheduler), observeScheduler);
    }

    public Observable<T> observeOn(Scheduler scheduler) {
        return new Observable<>(source, subscribeScheduler, Objects.requireNonNull(scheduler));
    }

    private void deliverError(Observer<T> observer, SimpleDisposable disposable, Throwable t) {
        Runnable task = () -> {
            if (!disposable.isDisposed()) {
                observer.onError(t);
                disposable.dispose();
            }
        };

        if (observeScheduler != null) {
            observeScheduler.execute(task);
        } else {
            task.run();
        }
    }

    private static class SafeEmitter<T> implements Emitter<T> {
        private final Observer<T> observer;
        private final SimpleDisposable disposable;
        private final Scheduler observeScheduler;

        private SafeEmitter(Observer<T> observer, SimpleDisposable disposable, Scheduler observeScheduler) {
            this.observer = observer;
            this.disposable = disposable;
            this.observeScheduler = observeScheduler;
        }

        @Override
        public void onNext(T item) {
            if (disposable.isDisposed()) {
                return;
            }

            Runnable task = () -> {
                if (!disposable.isDisposed()) {
                    observer.onNext(item);
                }
            };

            executeTask(task);
        }

        @Override
        public void onError(Throwable t) {
            if (disposable.isDisposed()) {
                return;
            }

            Runnable task = () -> {
                if (!disposable.isDisposed()) {
                    observer.onError(t);
                    disposable.dispose();
                }
            };

            executeTask(task);
        }

        @Override
        public void onComplete() {
            if (disposable.isDisposed()) {
                return;
            }

            Runnable task = () -> {
                if (!disposable.isDisposed()) {
                    observer.onComplete();
                    disposable.dispose();
                }
            };

            executeTask(task);
        }

        @Override
        public boolean isDisposed() {
            return disposable.isDisposed();
        }

        private void executeTask(Runnable task) {
            if (observeScheduler != null) {
                observeScheduler.execute(task);
            } else {
                task.run();
            }
        }
    }
}
