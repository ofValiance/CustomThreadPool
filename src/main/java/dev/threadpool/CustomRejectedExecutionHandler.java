package dev.threadpool;

import java.util.concurrent.RejectedExecutionException;


@FunctionalInterface
public interface CustomRejectedExecutionHandler {

    void rejectedExecution(Runnable r, CustomExecutor executor);

    class AbortPolicy implements CustomRejectedExecutionHandler {
        @Override
        public void rejectedExecution(Runnable r, CustomExecutor executor) {
            throw new RejectedExecutionException("Task " + r.toString() + " rejected from " + executor.toString());
        }
    }

    class CallerRunsPolicy implements CustomRejectedExecutionHandler {
        @Override
        public void rejectedExecution(Runnable r, CustomExecutor executor) {
            r.run();
        }
    }
}
