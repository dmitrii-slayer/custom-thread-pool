package ru.mephi.sf.core;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

public class CustomThreadPool implements CustomExecutor {

    private static final Logger logger = LoggerFactory.getLogger(CustomThreadPool.class);

    private final int corePoolSize;
    private final int maxPoolSize;
    private final long keepAliveTimeNanos;
    private final int queueSizePerQueue;
    private final int minSpareThreads;

    // каждый воркер имеет свою очередь
    private final Map<Worker, BlockingQueue<Runnable>> workerQueues;
    private final List<Worker> workers;
    private final ThreadFactory threadFactory;
    private final RejectedExecutionHandler rejectedHandler;

    private final AtomicInteger nextQueueIndex = new AtomicInteger(0);
    private final AtomicBoolean isShutdown = new AtomicBoolean(false);
    private final ReentrantLock workersLock = new ReentrantLock();
    private final AtomicInteger totalWorkers = new AtomicInteger(0);
    private final AtomicInteger workerIdGenerator = new AtomicInteger(0);

    // для предотвращения бесконечного создания потоков
    private final AtomicBoolean isCheckingSpareThreads = new AtomicBoolean(false);
    private long lastSpareThreadCheckTime = 0;
    private static final long SPARE_THREAD_CHECK_INTERVAL_MS = 1000; // проверка раз в секунду

    public CustomThreadPool(int corePoolSize, int maxPoolSize,
                            long keepAliveTime, TimeUnit timeUnit,
                            int queueSize, int minSpareThreads,
                            ThreadFactory threadFactory,
                            RejectedExecutionHandler rejectedHandler) {
        this.corePoolSize = corePoolSize;
        this.maxPoolSize = maxPoolSize;
        this.keepAliveTimeNanos = timeUnit.toNanos(keepAliveTime);
        this.queueSizePerQueue = queueSize;
        this.minSpareThreads = minSpareThreads;
        this.threadFactory = threadFactory;
        this.rejectedHandler = rejectedHandler;

        this.workerQueues = new ConcurrentHashMap<>();
        this.workers = new CopyOnWriteArrayList<>();

        // создаем core потоки с их очередями
        for (int i = 0; i < corePoolSize; i++) {
            addWorker(true);
        }

        // создаем дополнительные потоки для minSpareThreads (если нужно)
        int initialSpareCount = Math.max(0, minSpareThreads - corePoolSize);
        for (int i = 0; i < initialSpareCount && totalWorkers.get() < maxPoolSize; i++) {
            addWorker(false);
        }

        logger.info("[Pool] Initialized: core={}, max={}, queueSize={}, minSpare={}, initialWorkers={}",
                corePoolSize, maxPoolSize, queueSizePerQueue, minSpareThreads, totalWorkers.get());
    }

    private class Worker implements Runnable {
        private final int workerId;
        private final BlockingQueue<Runnable> queue;
        private final AtomicBoolean running = new AtomicBoolean(true);
        private Thread currentThread;
        private final boolean isCore;
        private volatile boolean isIdle = true;

        Worker(int workerId, BlockingQueue<Runnable> queue, boolean isCore) {
            this.workerId = workerId;
            this.queue = queue;
            this.isCore = isCore;
        }

        @Override
        public void run() {
            currentThread = Thread.currentThread();
            logger.info("[Worker] {} started (core={}, workerId={})", currentThread.getName(), isCore, workerId);

            while (running.get() && !isShutdown.get()) {
                try {
                    // пытаемся взять задачу из своей очереди
                    Runnable task = queue.poll(keepAliveTimeNanos, TimeUnit.NANOSECONDS);

                    if (task == null) {
                        isIdle = true;

                        // проверяем, нужно ли завершить поток
                        if (isShutdown.get() && queue.isEmpty()) {
                            break;
                        }

                        if (!isCore && totalWorkers.get() > corePoolSize &&
                                totalWorkers.get() > minSpareThreads) {
                            logger.info("[Worker] {} idle timeout, stopping (total={}, minSpare={})",
                                    currentThread.getName(), totalWorkers.get(), minSpareThreads);
                            break;
                        }
                        continue;
                    }

                    // выполняем задачу
                    isIdle = false;
                    logger.debug("[Worker] {} executes {} from its own queue", currentThread.getName(), task);
                    try {
                        task.run();
                    } catch (Exception e) {
                        logger.warn("[Worker] {} error: {}", currentThread.getName(), e.getMessage());
                    }
                    isIdle = true;
                } catch (InterruptedException e) {
                    if (!running.get() || isShutdown.get()) {
                        break;
                    }
                    Thread.currentThread().interrupt();
                }
            }

            // завершение - удаляем воркера и его очередь
            workerQueues.remove(this);
            workers.remove(this);
            totalWorkers.decrementAndGet();
            logger.info("[Worker] {} terminated. Total workers: {}", currentThread.getName(), totalWorkers.get());
        }
        void stop() {
            running.set(false);
            if (currentThread != null) {
                currentThread.interrupt();
            }
        }

        BlockingQueue<Runnable> getQueue() {
            return queue;
        }

        boolean isIdle() {
            return isIdle && (currentThread == null ||
                    currentThread.getState() == Thread.State.WAITING ||
                    currentThread.getState() == Thread.State.TIMED_WAITING);
        }
    }

    @Override
    public void execute(Runnable command) {
        if (isShutdown.get()) {
            logger.warn("[Pool] Cannot execute task, pool is shutting down");
            rejectedHandler.rejectedExecution(command, this);
            return;
        }

        if (command == null) {
            throw new NullPointerException("Command cannot be null");
        }

        // Round Robin: выбираем воркера по кругу
        List<Worker> currentWorkers = new ArrayList<>(workers);
        if (currentWorkers.isEmpty()) {
            rejectedHandler.rejectedExecution(command, this);
            return;
        }

        int index = Math.abs(nextQueueIndex.getAndIncrement() % currentWorkers.size());
        Worker selectedWorker = currentWorkers.get(index);
        BlockingQueue<Runnable> selectedQueue = selectedWorker.getQueue();

        logger.debug("[Pool] Task {} assigned to worker #{} via Round Robin", command, selectedWorker.workerId);

        boolean offered = selectedQueue.offer(command);
        if (offered) {
            logger.debug("[Pool] Task accepted into worker #{} queue (size={}/{})",
                    selectedWorker.workerId, selectedQueue.size(), queueSizePerQueue);
        } else {
            // очередь выбранного воркера переполнена
            handleQueueFull(command);
        }

        // проверяем необходимость поддержания minSpareThreads
        ensureMinSpareThreads();
    }

    private void handleQueueFull(Runnable command) {
        if (isShutdown.get()) {
            rejectedHandler.rejectedExecution(command, this);
            return;
        }

        workersLock.lock();
        try {
            if (totalWorkers.get() < maxPoolSize) {
                // создаем нового воркера с новой очередью
                addWorker(false);

                // добавляем задачу в очередь нового воркера
                Worker newWorker = workers.getLast();
                if (newWorker.getQueue().offer(command)) {
                    logger.info("[Pool] Created new worker #{} due to overload, task accepted", newWorker.workerId);
                    return;
                }
            }
        } finally {
            workersLock.unlock();
        }

        // если все еще не удалось - применяем политику отказа
        rejectedHandler.rejectedExecution(command, this);
    }

    private void addWorker(boolean isCore) {
        workersLock.lock();
        try {
            if (totalWorkers.get() >= maxPoolSize || isShutdown.get()) {
                return;
            }

            int workerId = workerIdGenerator.incrementAndGet();
            BlockingQueue<Runnable> queue = new LinkedBlockingQueue<>(queueSizePerQueue);
            Worker worker = new Worker(workerId, queue, isCore);

            Thread thread = threadFactory.newThread(worker);
            workers.add(worker);
            workerQueues.put(worker, queue);
            totalWorkers.incrementAndGet();
            thread.start();

            logger.info("[Pool] Added new worker #{} (core={}). Total workers: {}/{}, Spare: {}",
                    workerId, isCore, totalWorkers.get(), maxPoolSize, minSpareThreads);
        } finally {
            workersLock.unlock();
        }
    }

    /**
     * Поддержание минимального количества резервных потоков (minSpareThreads)
     * Проверяет, достаточно ли свободных потоков, и создает новые при необходимости
     */
    private void ensureMinSpareThreads() {
        // не создаем потоки после shutdown
        if (isShutdown.get()) {
            return;
        }

        // ограничиваем частоту проверок (раз в секунду)
        long now = System.currentTimeMillis();
        if (now - lastSpareThreadCheckTime < SPARE_THREAD_CHECK_INTERVAL_MS) {
            return;
        }

        // предотвращаем параллельные проверки
        if (!isCheckingSpareThreads.compareAndSet(false, true)) {
            return;
        }

        try {
            long idleCount = workers.stream()
                    .filter(Worker::isIdle)
                    .count();

            int currentSize = totalWorkers.get();

            if (idleCount < minSpareThreads && currentSize < maxPoolSize) {
                int needed = (int) (minSpareThreads - idleCount);
                int toCreate = Math.min(needed, maxPoolSize - currentSize);

                logger.info("[Pool] Maintaining minSpareThreads: idle={}, minSpare={}, creating {} new threads",
                        idleCount, minSpareThreads, toCreate);

                // добавляем резервные потоки
                for (int i = 0; i < toCreate; i++) {
                    addWorker(false);
                }

                lastSpareThreadCheckTime = now;
            }
        } finally {
            isCheckingSpareThreads.set(false);
        }
    }

    @Override
    public <T> Future<T> submit(Callable<T> callable) {
        FutureTask<T> futureTask = new FutureTask<>(callable);
        execute(futureTask);
        return futureTask;
    }

    @Override
    public void shutdown() {
        if (isShutdown.getAndSet(true)) {
            return;
        }

        logger.info("[Pool] Shutdown initiated - no new tasks will be accepted");

        workersLock.lock();
        try {
            for (Worker worker : workers) {
                worker.stop();
            }
        } finally {
            workersLock.unlock();
        }
    }

    @Override
    public void shutdownNow() {
        if (isShutdown.getAndSet(true)) {
            return;
        }

        logger.info("[Pool] Immediate shutdown - clearing all tasks");

        workersLock.lock();
        try {
            for (Worker worker : workers) {
                worker.stop();
            }
            for (BlockingQueue<Runnable> queue : workerQueues.values()) {
                queue.clear();
            }
        } finally {
            workersLock.unlock();
        }
    }

    public boolean isShutdown() {
        return isShutdown.get();
    }

    public int getTotalWorkers() {
        return totalWorkers.get();
    }

    public int getTotalQueueSize() {
        return workerQueues.values().stream().mapToInt(BlockingQueue::size).sum();
    }
}
