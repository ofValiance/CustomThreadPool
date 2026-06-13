package dev.threadpool;

import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;


public class CustomThreadFactory implements ThreadFactory {

    private final String poolName;
    private final AtomicInteger threadCreationCounter = new AtomicInteger();

    public CustomThreadFactory(String poolName) {
        this.poolName = poolName;
    }

    @Override
    public Thread newThread(Runnable r) {
        int threadNumber = threadCreationCounter.incrementAndGet();
        String threadName = poolName + "-worker-" + threadNumber;

        Thread workerThread = new Thread(r, threadName);
        workerThread.setUncaughtExceptionHandler((t, e) -> {
            System.out.println("[Worker] " + t.getName() + " terminated due to uncaught exception: " + e.getMessage());
        });

        System.out.println("[ThreadFactory] Creating new thread: " + threadName);
        return workerThread;
    }
}
