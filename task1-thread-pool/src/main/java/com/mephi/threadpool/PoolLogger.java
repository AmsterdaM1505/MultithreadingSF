package com.mephi.threadpool;

import java.time.LocalTime;
import java.time.format.DateTimeFormatter;

/**
 * Простейший логгер с фиксированным форматом, чтобы вывод соответствовал
 * примерам из задания и не вводил внешних зависимостей.
 */
public final class PoolLogger {

    private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");

    private PoolLogger() {
    }

    public static void log(String message) {
        System.out.println("[" + LocalTime.now().format(TIME) + "] " + message);
    }
}
