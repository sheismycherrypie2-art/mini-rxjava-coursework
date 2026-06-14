package ru.coursework.minirx;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class ComputationScheduler implements Scheduler {
    private final ExecutorService executorService;

    public ComputationScheduler() {
        int threads = Math.max(1, Runtime.getRuntime().availableProcessors());
        this.executorService = createExecutor(threads);
    }

    public ComputationScheduler(int threads) {
        this.executorService = createExecutor(Math.max(1, threads));
    }

    private ExecutorService createExecutor(int threads) {
        return Executors.newFixedThreadPool(threads, r -> {
            Thread thread = new Thread(r);
            thread.setName("computation-scheduler-" + thread.getId());
            return thread;
        });
    }

    @Override
    public void execute(Runnable task) {
        executorService.execute(task);
    }

    @Override
    public void shutdown() {
        executorService.shutdown();
    }
}
