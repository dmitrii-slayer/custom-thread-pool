package ru.mephi.sf.demo.util;

public final class DemoUtil {

    private DemoUtil() {
        throw new UnsupportedOperationException();
    }

    public static void printSeparatedBlock(String message) {
        printLineSeparator();
        System.out.println(message);
        printLineSeparator();
    }

    public static void printLineSeparator() {
        System.out.println("=".repeat(70));
    }
}
