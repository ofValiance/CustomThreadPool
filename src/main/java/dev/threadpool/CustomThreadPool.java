package dev.threadpool;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;


public class CustomThreadPool implements CustomExecutor {

    private final PoolConfig config;
    private final CustomThreadFactory threadFactory;
    private final CustomRejectedExecutionHandler rejectedHandler;
    private final List<BlockingQueue<Runnable>> queues;
    private final List<Worker> workers;
    private final AtomicInteger currentPoolSize = new AtomicInteger();
    private volatile boolean isShutdown = false;
    private volatile boolean isShutdownNow = false;
    private final AtomicInteger taskCounter = new AtomicInteger();

    private final Object lock = new Object();

    public CustomThreadPool(PoolConfig config, CustomThreadFactory threadFactory, CustomRejectedExecutionHandler rejectedHandler) {
        this.config = config;
        this.threadFactory = threadFactory;
        this.rejectedHandler = rejectedHandler;
        this.queues = new ArrayList<>();
        this.workers = new ArrayList<>();

        int initialThreads = Math.max(config.getCorePoolSize(), config.getMinSpareThreads());
        for (int i = 0; i < initialThreads; i++) {
            addWorker();
        }
    }

    void addWorker() {
        BlockingQueue<Runnable> queue = new LinkedBlockingQueue<>(config.getQueueSize());
        Worker worker = new Worker(this, queue, config.getKeepAliveTime(), config.getTimeUnit());
        Thread thread = threadFactory.newThread(worker);
        worker.setThread(thread);

        synchronized (lock) {
            queues.add(queue);
            workers.add(worker);
            currentPoolSize.incrementAndGet();
        }
        thread.start();
    }

    boolean isShutdown() {
        return isShutdown || isShutdownNow;
    }

    int getWorkerCount() {
        synchronized (lock) {
            return currentPoolSize.get();
        }
    }

    boolean shouldTerminateWorker() {
        synchronized (lock) {
            int count = currentPoolSize.get();
            return count > config.getCorePoolSize() && count > config.getMinSpareThreads();
        }
    }

    void removeWorker(Worker worker) {
        synchronized (lock) {
            workers.remove(worker);
            currentPoolSize.decrementAndGet();
        }
    }

    @Override
    public void execute(Runnable command) {
        if (command == null) throw new NullPointerException("Command cannot be null");

        if (isShutdown || isShutdownNow) {
            System.out.println("[Rejected] Task " + command.toString() + " was rejected due to shutdown!");
            rejectedHandler.rejectedExecution(command, this);
            return;
        }

        synchronized (lock) {
            if (queues.isEmpty()) {
                addWorker();
            }

            int index = Math.abs(taskCounter.getAndIncrement() % queues.size());
            BlockingQueue<Runnable> targetQueue = queues.get(index);

            if (targetQueue.offer(command)) {
                System.out.println("[Pool] Task accepted into queue #" + index + ": " + command.toString());
            } else {
                if (currentPoolSize.get() < config.getMaxPoolSize()) {
                    System.out.println("[Pool] Queue #" + index + " is full. Scaling up pool...");
                    addWorker();

                    BlockingQueue<Runnable> newQueue = queues.get(queues.size() - 1);
                    if (newQueue.offer(command)) {
                        System.out.println("[Pool] Task accepted into new queue #" + (queues.size() - 1) + ": " + command.toString());
                    } else {
                        System.out.println("[Rejected] Task " + command.toString() + " was rejected due to overload!");
                        rejectedHandler.rejectedExecution(command, this);
                    }
                } else {
                    System.out.println("[Rejected] Task " + command.toString() + " was rejected due to overload!");
                    rejectedHandler.rejectedExecution(command, this);
                }
            }
        }
    }

    @Override
    public <T> Future<T> submit(Callable<T> callable) {
        if (callable == null) throw new NullPointerException("Callable cannot be null");

        FutureTask<T> futureTask = new FutureTask<>(callable);
        execute(futureTask);

        return futureTask;
    }

    @Override
    public void shutdown() {
        synchronized (lock) {
            if (isShutdown || isShutdownNow) return;
            isShutdown = true;
            System.out.println("[Pool] Shutdown initiated. No new tasks will be accepted. Finishing existing tasks...");
        }
    }

    @Override
    public List<Runnable> shutdownNow() {
        List<Runnable> unexecutedTasks = new ArrayList<>();
        synchronized (lock) {
            if (isShutdownNow) return unexecutedTasks;

            isShutdown = true;
            isShutdownNow = true;
            System.out.println("[Pool] ShutdownNow initiated. Interrupting all workers and clearing queues...");

            for (Worker worker : workers) {
                worker.interrupt();
            }

            for (BlockingQueue<Runnable> queue : queues) {
                queue.drainTo(unexecutedTasks);
            }
        }
        System.out.println("[Pool] ShutdownNow complete. Returned " + unexecutedTasks.size() + " unexecuted tasks.");
        return unexecutedTasks;
    }
}
