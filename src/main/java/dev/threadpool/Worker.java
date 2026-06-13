package dev.threadpool;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;


public class Worker implements Runnable {

    private final CustomThreadPool pool;
    private final BlockingQueue<Runnable> queue;
    private final long keepAliveTime;
    private final TimeUnit timeUnit;
    private Thread thread;

    public Worker(CustomThreadPool pool, BlockingQueue<Runnable> queue, long keepAliveTime, TimeUnit timeUnit) {
        this.pool = pool;
        this.queue = queue;
        this.keepAliveTime = keepAliveTime;
        this.timeUnit = timeUnit;
    }

    public void setThread(Thread thread) {
        this.thread = thread;
    }

    public void interrupt() {
        if (thread != null) {
            thread.interrupt();
        }
    }

    @Override
    public void run() {
        try {
            while (!pool.isShutdown()) {
                Runnable task = queue.poll(keepAliveTime, timeUnit);

                if (task != null) {
                    System.out.println("[Worker] " + thread.getName() + " executes " + task.toString());
                    try {
                        task.run();
                    } catch (RuntimeException e) {
                        System.out.println("[Worker] " + thread.getName() + " threw exception during execution: " + e.getMessage());
                    }
                } else {
                    if (pool.shouldTerminateWorker()) {
                        System.out.println("[Worker] " + thread.getName() + " idle timeout, stopping.");
                        break;
                    }
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            System.out.println("[Worker] " + thread.getName() + " terminated.");
            pool.removeWorker(this);
        }
    }
}
