package ru.mephi.sf.core.rejectionhandler;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.mephi.sf.core.CustomThreadPool;
import ru.mephi.sf.core.RejectedExecutionHandler;

public class CallerRunsRejectionHandler implements RejectedExecutionHandler {

    private static final Logger LOG = LoggerFactory.getLogger(CallerRunsRejectionHandler.class);

    @Override
    public void rejectedExecution(Runnable task, CustomThreadPool executor) {
        if (!executor.isShutdown()) {
            LOG.debug("[Rejected] Task {} was rejected due to overload. Executing in caller thread.", task);
            task.run();
        } else {
            LOG.warn("[Rejected] Task {} not executed - pool is shutdown", task);
        }
    }
}
