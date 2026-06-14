package ru.coursework.minirx;

public class Main {
    public static void main(String[] args) throws InterruptedException {
        Scheduler ioScheduler = new IOThreadScheduler();
        Scheduler computationScheduler = new ComputationScheduler(2);
        Scheduler singleScheduler = new SingleThreadScheduler();

        System.out.println("===== Demo 1: map + filter =====");

        Observable.just(1, 2, 3, 4, 5)
                .map(number -> number * 10)
                .filter(number -> number >= 30)
                .subscribe(new Observer<>() {
                    @Override
                    public void onNext(Integer item) {
                        System.out.println("[map/filter] value = " + item + ", thread = " + Thread.currentThread().getName());
                    }

                    @Override
                    public void onError(Throwable t) {
                        System.out.println("[map/filter] error = " + t.getMessage());
                    }

                    @Override
                    public void onComplete() {
                        System.out.println("[map/filter] complete");
                    }
                });

        System.out.println();
        System.out.println("===== Demo 2: subscribeOn + observeOn =====");

        Observable.<String>create(emitter -> {
                    System.out.println("[source] running in " + Thread.currentThread().getName());
                    emitter.onNext("hello");
                    emitter.onNext("reactive");
                    emitter.onComplete();
                })
                .subscribeOn(ioScheduler)
                .observeOn(singleScheduler)
                .subscribe(new Observer<>() {
                    @Override
                    public void onNext(String item) {
                        System.out.println("[observeOn] item = " + item + ", thread = " + Thread.currentThread().getName());
                    }

                    @Override
                    public void onError(Throwable t) {
                        System.out.println("[observeOn] error = " + t.getMessage());
                    }

                    @Override
                    public void onComplete() {
                        System.out.println("[observeOn] complete in " + Thread.currentThread().getName());
                    }
                });

        Thread.sleep(1000);

        System.out.println();
        System.out.println("===== Demo 3: flatMap =====");

        Observable.just("A", "B")
                .flatMap(letter -> Observable.just(letter + "1", letter + "2"))
                .subscribe(new Observer<>() {
                    @Override
                    public void onNext(String item) {
                        System.out.println("[flatMap] " + item);
                    }

                    @Override
                    public void onError(Throwable t) {
                        System.out.println("[flatMap] error = " + t.getMessage());
                    }

                    @Override
                    public void onComplete() {
                        System.out.println("[flatMap] complete");
                    }
                });

        System.out.println();
        System.out.println("===== Demo 4: error handling =====");

        Observable.just(1, 2, 0, 4)
                .map(number -> 10 / number)
                .subscribe(new Observer<>() {
                    @Override
                    public void onNext(Integer item) {
                        System.out.println("[error-demo] value = " + item);
                    }

                    @Override
                    public void onError(Throwable t) {
                        System.out.println("[error-demo] error = " + t.getClass().getSimpleName() + ": " + t.getMessage());
                    }

                    @Override
                    public void onComplete() {
                        System.out.println("[error-demo] complete");
                    }
                });

        System.out.println();
        System.out.println("===== Demo 5: disposable =====");

        Disposable disposable = Observable.just(1, 2, 3, 4, 5)
                .subscribe(new Observer<>() {
                    @Override
                    public void onNext(Integer item) {
                        System.out.println("[disposable] value = " + item);
                    }

                    @Override
                    public void onError(Throwable t) {
                        System.out.println("[disposable] error = " + t.getMessage());
                    }

                    @Override
                    public void onComplete() {
                        System.out.println("[disposable] complete");
                    }
                });

        System.out.println("[disposable] isDisposed after complete = " + disposable.isDisposed());

        Thread.sleep(500);

        ioScheduler.shutdown();
        computationScheduler.shutdown();
        singleScheduler.shutdown();
    }
}
