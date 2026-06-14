# Курсовая работа: Многопоточное и асинхронное программирование на Java

Репозиторий содержит две независимые работы — они сдаются отдельными архивами,
но лежат рядом в одной директории для удобства.

```
.
├── task1-thread-pool/   ← Задание 1: собственный пул потоков
├── task2-rxjava/        ← Задание 2: своя реализация RxJava
└── task.md              ← исходный текст задания
```

Каждый подпроект — самостоятельный Maven-модуль с собственным `README.md`,
который содержит и описание архитектуры, и отчёт по требованиям задания.

## Задание 1 — Custom Thread Pool

`task1-thread-pool/` — кастомный пул потоков с настраиваемыми параметрами
(`corePoolSize`, `maxPoolSize`, `keepAliveTime`, `queueSize`, `minSpareThreads`),
индивидуальными очередями на каждый воркер, балансировкой Round Robin,
политикой отказа CallerRuns, подробным логированием и демонстрационной программой.

Запуск демо:

```bash
cd task1-thread-pool
mvn -q exec:java
```

Подробности — [task1-thread-pool/README.md](task1-thread-pool/README.md).

## Задание 2 — Custom RxJava

`task2-rxjava/` — собственная реактивная библиотека: `Observable`, `Observer`,
`Disposable`, операторы `map/filter/flatMap`, планировщики `io/computation/single`,
методы `subscribeOn/observeOn`, обработка ошибок, 16 JUnit-тестов.

Запуск тестов и демо:

```bash
cd task2-rxjava
mvn -q test
mvn -q exec:java
```

Подробности — [task2-rxjava/README.md](task2-rxjava/README.md).

## Требования к окружению

* JDK 17+
* Maven 3.6+

Внешних зависимостей кроме JUnit 5 (для тестов второго задания) нет.
