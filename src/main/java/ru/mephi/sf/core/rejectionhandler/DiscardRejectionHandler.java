package ru.mephi.sf.core.rejectionhandler;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import ru.mephi.sf.core.CustomThreadPool;
import ru.mephi.sf.core.RejectedExecutionHandler;

public class DiscardRejectionHandler implements RejectedExecutionHandler {

    private static final Logger LOG = LoggerFactory.getLogger(DiscardRejectionHandler.class);

    @Override
    public void rejectedExecution(Runnable task, CustomThreadPool executor) {
        LOG.debug("Task {} was discarded", task);
    }
}
