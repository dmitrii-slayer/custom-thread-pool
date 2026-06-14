package ru.mephi.sf.core;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

public class CustomThreadFactory implements ThreadFactory {

    private static final Logger LOG = LoggerFactory.getLogger(CustomThreadFactory.class);
    private static final String DEFAULT_THREAD_NAME_PREFIX = "my-thread-";

    private final String namePrefix;
    private final AtomicInteger threadNumber = new AtomicInteger(1);

    public CustomThreadFactory() {
        this.namePrefix = DEFAULT_THREAD_NAME_PREFIX;
    }

    public CustomThreadFactory(String namePrefix) {
        this.namePrefix = namePrefix;
    }

    @Override
    public Thread newThread(Runnable r) {
        Thread thread = new Thread(r, namePrefix + threadNumber.getAndIncrement());
        thread.setDaemon(false);
        LOG.info("[ThreadFactory] Creating new thread: {}", thread.getName());

        thread.setUncaughtExceptionHandler((t, throwable) ->
                LOG.error("[ThreadFactory] Thread died: {}", t.getName(), throwable));

        return thread;
    }
}
