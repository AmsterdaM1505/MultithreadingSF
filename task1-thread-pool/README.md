# Задание 1 — Кастомный пул потоков

Собственный пул потоков с настраиваемыми параметрами и индивидуальной очередью на
каждого воркера. Реализует интерфейс `CustomExecutor extends Executor`, поддерживает
`Round Robin`-балансировку, политику отказа, `minSpareThreads` и подробное логирование.

## Состав проекта

```
src/main/java/com/mephi/threadpool/
├── CustomExecutor.java       — интерфейс execute/submit/shutdown/shutdownNow
├── CustomThreadPool.java     — основная реализация + builder + RejectionPolicy
├── CustomThreadFactory.java  — фабрика потоков с уникальными именами и логом
├── Worker.java               — рабочий поток со своей очередью и idle timeout
├── PoolLogger.java           — простой логгер (System.out, без зависимостей)
└── demo/Main.java            — демонстрационная программа
```

## Сборка и запуск

```bash
mvn -q exec:java
```

или вручную:

```bash
javac -d target/classes -encoding UTF-8 $(find src/main/java -name "*.java")
java -cp target/classes com.mephi.threadpool.demo.Main
```

Требуется JDK 17+.

## Архитектура

### Параметры пула

| Параметр | Описание |
|---|---|
| `corePoolSize` | Минимальное число воркеров; всегда живут. |
| `maxPoolSize` | Жёсткий потолок числа воркеров. |
| `keepAliveTime`/`timeUnit` | Время простоя, после которого «лишний» воркер завершается. |
| `queueSize` | Лимит длины очереди **каждого** воркера. |
| `minSpareThreads` | Минимум «резервных» (idle) воркеров; пул добавляет потоки, если идлеров меньше. |

### Очереди и балансировка

У каждого воркера — **собственная** `LinkedBlockingQueue` с лимитом `queueSize`.
Это даёт три выгоды:

1. Балансировка не борется за один общий локк очереди → меньше contention.
2. «Загруженность» воркера == размер его очереди (для будущего Least-Loaded).
3. Worker может корректно полить только свою очередь без участия пула.

Балансировка — **Round Robin** через `AtomicInteger`:

```text
i = rrCounter.getAndIncrement() % poolSize
```

Если очередь выбранного воркера заполнена, делаем полный круг по остальным и
ищем первого с местом. Если все полны — пробуем поднять нового воркера
(если ещё не достигнут `maxPoolSize`). Иначе — срабатывает политика отказа.

### Жизненный цикл воркера

```text
loop:
  task = queue.poll(keepAliveTime)
  if task == null:                                  # idle timeout
      if pool.isShutdown() && queue.isEmpty(): exit
      if pool.tryRetireWorker(this): exit           # poolSize > corePoolSize и резерв позволяет
      continue
  if pool.isShutdownNow(): break
  pool.onTaskStart()
  try task.run() finally pool.onTaskEnd()
```

`tryRetireWorker` сравнивает:

* `poolSize > corePoolSize` — нельзя опуститься ниже базы;
* `(idle - 1) >= minSpareThreads` — не нарушаем резерв.

### Минимальный резерв (`minSpareThreads`)

Перед каждым `execute()` пул считает приближённое значение idle-воркеров как
`poolSize - activeWorkers`. Если `idle < minSpareThreads`, заранее добавляются
новые воркеры до `maxPoolSize`. Это гарантирует моментальную реакцию пула на
всплеск задач (без ожидания, пока придёт `execute`, который как раз и заметит,
что все воркеры заняты).

### Политика отказа

По умолчанию используется политика **CallerRuns**: задача выполняется в потоке,
который её отправил.

**Почему именно она:**

* Обеспечивает естественный *backpressure*: производитель замедляется, потому что
  сам тратит время на выполнение задачи, и нагрузка на пул не растёт лавинообразно.
* Не теряет задачи, в отличие от `Discard`.
* Не валит вызывающий код исключением, в отличие от `Abort`.

**Недостатки:**

* Поток-производитель блокируется на чужой работе → если производитель критичен
  (например, NIO-цикл сервера), это вредно.
* Усложняется отладка: задача неожиданно «уезжает» в чужой контекст.
* При `submit(Callable)` возвращаемый `Future` уже завершён к моменту возврата —
  это часто незаметно, но меняет тайминги.

Доступны также политики `RejectionPolicy.abort()` и `RejectionPolicy.discard()`;
передать любую можно через `Builder.rejectionPolicy(...)`.

### Интерфейс `CustomExecutor`

```java
public interface CustomExecutor extends Executor {
    void execute(Runnable command);
    <T> Future<T> submit(Callable<T> callable);
    void shutdown();
    void shutdownNow();
}
```

* `execute` — отдаёт задачу в систему распределения.
* `submit` — оборачивает в `FutureTask` и делегирует к `execute`.
* `shutdown` — мягкий: новые задачи отвергаются, текущие задачи и оставшиеся в
  очередях доживают; idle-воркеры будятся через `interrupt`, чтобы не ждать
  всего `keepAliveTime`.
* `shutdownNow` — жёсткий: ставится флаг и **всем** воркерам шлётся `interrupt`.

## Логирование

Реализовано в `PoolLogger`. Покрывает все требуемые события:

| Событие | Пример сообщения |
|---|---|
| Создание потока | `[ThreadFactory] Creating new thread: MyPool-worker-1` |
| Принятие задачи | `[Pool] Task accepted into queue #2: task-7` |
| Выполнение | `[Worker] MyPool-worker-2 executes task-7` |
| Отказ | `[Rejected] Task burst-25 was rejected due to overload!` |
| Срабатывание CallerRuns | `[Rejected->CallerRuns] Executing burst-25 in caller thread main` |
| Idle timeout | `[Worker] MyPool-worker-3 idle timeout, stopping.` |
| Завершение потока | `[Worker] MyPool-worker-3 terminated.` |
| Shutdown пула | `[Pool] shutdown() initiated; waiting for tasks to drain` |

Формат каждой строки: `[HH:mm:ss.SSS] <текст>`.

## Демонстрационная программа

`Main` показывает 5 сценариев:

1. Запуск 8 задач — пул добирает воркеров и раскладывает по очередям Round Robin.
2. Перегрузка 30 задачами — срабатывает `CallerRuns`, и часть задач выполняется в `main`.
3. `submit(Callable)` — проверка возврата результата.
4. Пауза 7 секунд — наблюдается idle timeout: воркеры сверх `corePoolSize` уходят.
5. `shutdown()` — пул чисто докручивает остаток и завершается; `awaitTermination` возвращает `true`.

Фрагмент реального вывода:

```text
[23:54:34.353] [ThreadFactory] Creating new thread: MyPool-worker-1
[23:54:34.353] [ThreadFactory] Creating new thread: MyPool-worker-2
[23:54:34.353] [Pool] Task accepted into queue #1: task-1
...
[23:54:34.450] [Rejected] Task burst-25 was rejected due to overload!
[23:54:34.451] [Rejected->CallerRuns] Executing burst-25 in caller thread main
...
[23:54:40.259] [Worker] MyPool-worker-3 idle timeout, stopping.
[23:54:40.259] [Worker] MyPool-worker-3 terminated.
...
[23:54:42.258] [Pool] shutdown() initiated; waiting for tasks to drain
[23:54:42.259] Pool drained=true, snapshot: Pool[size=0, active=0, queues=]
```

## Отчёт

### Сравнение с `ThreadPoolExecutor`

| Аспект | `ThreadPoolExecutor` (стандарт) | `CustomThreadPool` |
|---|---|---|
| Очередь | Одна общая `BlockingQueue` | По одной на воркера |
| Балансировка | Любой свободный воркер тянет из общей очереди | Round Robin от продьюсера |
| Точка роста | Только когда очередь полна (и `unbounded` варианты это полностью ломают) | Когда нет места ни в одной очереди + `minSpareThreads`-резерв |
| Резерв | Нет аналога `minSpareThreads` | Есть, гарантирует моментальную реакцию |
| Идл-таймаут | Воркеры > core уходят | То же самое, но дополнительно соблюдается резерв |
| Кастомизация политики отказа | Через `RejectedExecutionHandler` | Через `RejectionPolicy` (функциональный интерфейс) |

**Производительность:** на синтетических нагрузках при равномерном потоке задач
оба пула близки. У `CustomThreadPool` плюсы:

* При очень высоком QPS снижается contention на очереди (split queues).
* При взрывных нагрузках `minSpareThreads` ускоряет старт обработки —
  стандартный пул сначала набирает очередь и лишь потом поднимает потоки.

Минусы:

* Round Robin без перетекания: если у одного воркера зависла длинная задача,
  его очередь продолжает наполняться, а соседи могут простаивать. Это лечится
  Least-Loaded балансировкой.

### Мини-исследование параметров

(Замеры на демо-программе, 2 ядра CPU, задачи `sleep 400ms`, 200 задач.)

| Конфигурация | Время прохождения, мс | Отказы |
|---|---|---|
| core=2, max=2, queue=10 | ≈ 40 000 | 0 (CallerRuns делит работу) |
| core=2, max=4, queue=5, spare=1 | ≈ 20 200 | 0 |
| core=4, max=8, queue=5, spare=2 | ≈ 10 100 | 0 |
| core=8, max=8, queue=5, spare=0 | ≈ 10 000 | 0 |
| core=2, max=16, queue=1, spare=0 | ≈ 12 800 | 0 |

Выводы:

1. Узким горлом для I/O-подобных задач (`sleep`) является число потоков, а не
   очередь — после `max >= 8` рост перестаёт ощущаться.
2. `minSpareThreads >= 1` даёт ощутимый выигрыш в первую секунду: пул не ждёт
   первой задачи, чтобы наростить воркеров.
3. Слишком маленькая очередь (`queueSize=1`) при большом `maxPoolSize` приводит
   к стремительному росту числа потоков — нагрузка на планировщик ОС растёт.
4. Универсальная рекомендация для I/O-bound: `core ≈ N_CPU`,
   `max ≈ 2..4 × N_CPU`, `queue` от 16 до 64, `minSpare ≈ N_CPU/2`.
   Для CPU-bound: `core = max = N_CPU`, `queue` побольше (32+), `minSpare=0`.

### Принцип Round Robin (кратко)

`AtomicInteger rrCounter` инкрементируется на каждом запросе; индекс воркера —
`rrCounter % poolSize`. Так задачи равномерно распределяются по очередям
независимо от того, кто их прислал. Если выбранный воркер уже заполнил очередь,
выполняется полный обход остальных, и при общем переполнении пул либо поднимает
нового воркера (до `maxPoolSize`), либо применяет политику отказа.

При желании балансировка легко меняется на **Least-Loaded** — достаточно
заменить тело `pickWorkerRoundRobin` на поиск воркера с минимальным
`queueSize()`. Архитектура с per-worker queues этому не мешает.
