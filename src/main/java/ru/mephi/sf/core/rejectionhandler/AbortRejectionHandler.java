package ru.mephi.sf.core.rejectionhandler;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.mephi.sf.core.CustomRejectedExecutionException;
import ru.mephi.sf.core.CustomThreadPool;
import ru.mephi.sf.core.RejectedExecutionHandler;

public class AbortRejectionHandler implements RejectedExecutionHandler {

    private static final Logger LOG = LoggerFactory.getLogger(AbortRejectionHandler.class);

    @Override
    public void rejectedExecution(Runnable task, CustomThreadPool executor) {
        LOG.debug("[Rejected] Task {} was rejected due to overload!", task);
        throw new CustomRejectedExecutionException("Task rejected from " + executor);
    }
}
