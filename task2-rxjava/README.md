# Задание 2 — Собственная RxJava

Минималистичная реализация reactive streams в духе RxJava 1.x: `Observer`,
`Observable`, `Disposable`, операторы `map/filter/flatMap`, планировщики
`io/computation/single` и переключение потоков через `subscribeOn/observeOn`.

## Состав проекта

```
src/main/java/com/mephi/rxjava/
├── core/
│   ├── Observer.java        — onNext/onError/onComplete
│   ├── OnSubscribe.java     — функциональный источник
│   ├── Observable.java      — поток + операторы map/filter/flatMap/subscribeOn/observeOn
│   ├── SafeObserver.java    — защита от повторных событий и dispose
│   └── Disposable.java      — отмена подписки
├── scheduler/
│   ├── Scheduler.java       — единый интерфейс
│   ├── IOThreadScheduler.java       (CachedThreadPool)
│   ├── ComputationScheduler.java    (FixedThreadPool, N_CPU)
│   ├── SingleThreadScheduler.java   (SingleThreadExecutor)
│   └── Schedulers.java      — фасад io()/computation()/single()
└── demo/Main.java           — демонстрационная программа

src/test/java/com/mephi/rxjava/
├── ObservableBasicsTest.java
├── OperatorsTest.java
├── SchedulerTest.java
└── DisposableTest.java
```

## Сборка и запуск

```bash
mvn test         # 16 JUnit-5 тестов
mvn exec:java    # демо
```

Требуется JDK 17+, Maven 3.6+.

## Архитектура

### Поток данных

`Observable` хранит ссылку на `OnSubscribe<T>` — функциональный интерфейс,
которому в момент подписки передаётся `Observer`. То есть источник **ленивый**:
никакой работы до вызова `subscribe(...)` не происходит.

```java
Observable.create(o -> {
    o.onNext(1);
    o.onNext(2);
    o.onComplete();
}).subscribe(System.out::println);
```

Контракт сигналов классический:
`onNext*` → ровно одно из `onComplete` | `onError`. Дублирование терминальных
событий или отправка `onNext` после них блокируется обёрткой `SafeObserver`.

### Операторы

Каждый оператор возвращает **новый** `Observable`, чей источник оборачивает
исходный — это та самая «реактивная композиция»:

* `map(Function)` — преобразование значений. Исключения мапера → `onError`.
* `filter(Predicate)` — пропуск по предикату. Исключения предиката → `onError`.
* `flatMap(Function<T, Observable<R>>)` — каждый элемент превращается во
  вложенный поток, элементы которого транслируются вниз. Реализован concat-вариант:
  внешний поток считает активные подписки и закрывает downstream только когда
  закрыты все вложенные.

### Schedulers

| Scheduler | Внутри | Когда применять |
|---|---|---|
| `IOThreadScheduler` | `Executors.newCachedThreadPool()` | Блокирующий I/O: HTTP, файлы, БД. Пул эластичный, лишние потоки сами умирают. |
| `ComputationScheduler` | `Executors.newFixedThreadPool(N_CPU)` | CPU-bound задачи. Чтобы не вытеснять друг друга, число потоков = числу ядер. |
| `SingleThreadScheduler` | `Executors.newSingleThreadExecutor()` | Последовательное выполнение, например запись в общий ресурс или обновление UI-like state. |

Все потоки шедулеров — daemon, с осмысленными именами (`rx-io-N`, `rx-comp-N`,
`rx-single-N`) — это хорошо видно в тестах и в демо.

### `subscribeOn` vs `observeOn`

* `subscribeOn(scheduler)` — переносит **запуск источника** (тяжёлая стадия
  генерации) на указанный пул. Применяется один раз в цепочке: к источнику.
* `observeOn(scheduler)` — переносит **доставку** `onNext/onError/onComplete`
  далее по цепочке на указанный пул. Можно ставить сколько угодно раз,
  переключая «зону ответственности».

Пример из демо:

```text
produce in: rx-io-1       ← источник на io
map     in: rx-io-1       ← map ещё в io (до observeOn)
consume in: rx-comp-1     ← после observeOn(computation) — уже на CPU-пуле
```

### `Disposable`

`subscribe(...)` возвращает `Disposable`. Под капотом — тот же `SafeObserver`,
у которого выставляется флаг `disposed`. После этого:

* `onNext` от источника глушится;
* терминальные события тоже не идут вниз;
* источник продолжает работать (нет backpressure-протокола), но «слушатель»
  больше не получает сигналов.

Для боевого решения сюда хорошо бы добавить cooperative cancellation —
проверку `isDisposed()` внутри источника. В курсовой это вне области задачи.

### Обработка ошибок

Все три места, где может выстрелить пользовательский код:

1. внутри `OnSubscribe`, при первом запуске,
2. в `map`/`filter`/`flatMap`-функциях,
3. в коллбэке downstream-Observer-а,

— обрабатываются `try/catch` и пробрасываются вниз через `onError`. После
этого `SafeObserver` гарантирует, что больше ни одного сигнала не пройдёт.

## Тестирование

Полный прогон:

```bash
$ mvn -q test
[INFO] Tests run: 16, Failures: 0, Errors: 0, Skipped: 0
```

Распределение тестов:

| Файл | Покрывает |
|---|---|
| `ObservableBasicsTest` | Эмиссия элементов, onComplete, onError, тишина после терминалки. |
| `OperatorsTest` | map/filter/комбинация, ошибки маппера, flatMap, ошибки во вложенном потоке. |
| `SchedulerTest` | Выполнение на io/computation/single, комбинация subscribeOn+observeOn, проверка имени потока. |
| `DisposableTest` | Подавление сигналов после dispose, Disposable.empty(). |

Все тесты — детерминированные (используют `CountDownLatch`/`AtomicReference`,
а не `Thread.sleep` для синхронизации, кроме случая теста на dispose, где
ожидание неизбежно).

## Примеры использования

### Простой пайплайн

```java
Observable.<Integer>create(o -> {
        for (int i = 1; i <= 10; i++) o.onNext(i);
        o.onComplete();
    })
    .filter(x -> x % 2 == 0)
    .map(x -> "even=" + x)
    .subscribe(System.out::println);
```

### Перенос работы на пулы

```java
Observable.<String>create(o -> {
        String body = httpClient.get("/data"); // блокирующий I/O
        o.onNext(body);
        o.onComplete();
    })
    .subscribeOn(Schedulers.io())
    .map(JsonParser::parse)
    .observeOn(Schedulers.computation())
    .subscribe(this::renderResult);
```

### flatMap для разворачивания

```java
Observable.fromList(userIds)
    .flatMap(id -> repository.loadUser(id)) // каждый loadUser — свой Observable
    .subscribe(user -> System.out.println(user.name()));
```

(метод `fromList` оставлен как упражнение — в реализации курсовой не требуется.)

## Краткое резюме архитектуры

* Источники — ленивые, ничего не делают до `subscribe`.
* Операторы — чистые декораторы: новый Observable с новым `OnSubscribe`.
* Управление потоками — два независимых лифта: `subscribeOn` для источника
  и `observeOn` для каждого нижестоящего сегмента цепи.
* Защита контракта — `SafeObserver` отбивает «двойные» события и `dispose`.
* Ошибки — единый канал `onError`, никаких «тихих» провалов.
