package ru.mephi.sf.core;

public class CustomRejectedExecutionException extends RuntimeException {
    public CustomRejectedExecutionException(String message) {
        super(message);
    }
}
