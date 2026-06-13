package dev.threadpool;

import java.util.concurrent.TimeUnit;


public class Main {
    public static void main(String[] args) throws InterruptedException {

        // 1 Инициализация пула с параметрами из задания
        System.out.println("--- 1 Инициализация пула с параметрами из задания ---");

        int core = 2;
        int max = 4;
        long keepAlive = 5;
        int queueSize = 5;
        int minSpareThreads = 1;

        PoolConfig config = new PoolConfig(core, max, keepAlive, TimeUnit.SECONDS, queueSize, minSpareThreads);
        CustomThreadFactory factory = new CustomThreadFactory("DemoPool");
        CustomRejectedExecutionHandler handler = new CustomRejectedExecutionHandler.AbortPolicy();

        CustomThreadPool pool = new CustomThreadPool(config, factory, handler);

        // 2 Сценарий штатной работы
        System.out.println("\n--- 2 Сценарий штатной работы ---");

        pool.execute(createTask("Task-A", 500));
        pool.execute(createTask("Task-B", 500));

        Thread.sleep(1500);

        // 3 Сценарий с распределением задач
        System.out.println("\n--- 3 Сценарий с распределением задач ---");

        for (int i = 1; i <= 5; i++) {
            pool.execute(createTask("RoundRobin-Task-" + i, 300));
        }
        Thread.sleep(1000);

        // 4 Сценарий с перегрузкой пула
        System.out.println("\n--- 4 Сценарий с перегрузкой пула ---");

        for (int i = 1; i <= 20; i++) {
            try {
                pool.execute(createTask("Overload-Task-" + i, 2000));
            } catch (Exception e) {
                System.out.println("[Task" + i + "] Задача отклонена: " + e.getClass().getSimpleName());
            }
        }

        // 5 Сценарий корректного завершения (Shutdown)
        System.out.println("\n--- 5 Сценарий корректного завершения (Shutdown) ---");

        pool.shutdown();

        try {
            pool.execute(createTask("Shutdown-Task", 300));
        } catch (Exception e) {
            System.out.println("[Shutdown-Task] Задача отклонена: " + e.getClass().getSimpleName());
        }
    }

    private static Runnable createTask(String name, long sleepMs) {
        return () -> {
            System.out.println("  [" + Thread.currentThread().getName() + "] Начало выполнения: " + name);
            try {
                Thread.sleep(sleepMs);
            } catch (InterruptedException e) {
                System.out.println("  [" + Thread.currentThread().getName() + "] Задача " + name + " прервана!");
                Thread.currentThread().interrupt();
            }
            System.out.println("  [" + Thread.currentThread().getName() + "] Завершение: " + name);
        };
    }
}
