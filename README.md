# Курсовая работа: собственная mini-RxJava

## Описание

В проекте реализована упрощенная версия библиотеки RxJava на Java.

Реализованы основные элементы реактивного программирования:

- `Observer<T>`;
- `Observable<T>`;
- `Observable.create(...)`;
- `Disposable`;
- операторы `map`, `filter`, `flatMap`;
- обработка ошибок через `onError`;
- завершение потока через `onComplete`;
- планировщики `Scheduler`;
- методы `subscribeOn` и `observeOn`;
- unit-тесты на JUnit 5;
- демонстрационная программа `Main`.

## Запуск

Для запуска демонстрации:

```bash
mvn clean compile exec:java
```

Для запуска тестов:

```bash
mvn test
```

## Архитектура

Основной класс системы — `Observable<T>`. Он хранит источник данных `OnSubscribe<T>` и позволяет подписывать наблюдателя через метод `subscribe`.

`Observer<T>` получает события потока:

- `onNext(T item)` — получение нового элемента;
- `onError(Throwable t)` — получение ошибки;
- `onComplete()` — успешное завершение потока.

`Emitter<T>` используется внутри `Observable.create(...)` и позволяет источнику отправлять элементы, ошибки и сигнал завершения.

`Disposable` нужен для отмены подписки. Если подписка отменена, новые элементы больше не передаются наблюдателю.

## Операторы

### map

Оператор `map` преобразует каждый элемент потока.

Пример:

```java
Observable.just(1, 2, 3)
        .map(number -> number * 10);
```

### filter

Оператор `filter` пропускает только элементы, которые соответствуют условию.

Пример:

```java
Observable.just(1, 2, 3, 4)
        .filter(number -> number % 2 == 0);
```

### flatMap

Оператор `flatMap` преобразует каждый элемент в новый `Observable`, после чего передает элементы из внутренних потоков дальше.

Пример:

```java
Observable.just("A", "B")
        .flatMap(letter -> Observable.just(letter + "1", letter + "2"));
```

## Schedulers

В проекте реализован интерфейс:

```java
public interface Scheduler {
    void execute(Runnable task);
    void shutdown();
}
```

Реализованы три планировщика.

### IOThreadScheduler

Использует `CachedThreadPool`.

Подходит для задач ввода-вывода: работа с файлами, сетью, HTTP-запросами, базой данных. Такие задачи часто ждут ответ внешней системы, поэтому потоков может быть больше.

### ComputationScheduler

Использует `FixedThreadPool`.

Подходит для вычислительных задач, которые нагружают CPU. Обычно количество потоков для таких задач близко к количеству ядер процессора.

### SingleThreadScheduler

Использует один поток.

Подходит для последовательной обработки событий, когда важен порядок выполнения.

## subscribeOn и observeOn

`subscribeOn(scheduler)` задает поток, в котором выполняется источник данных, то есть сама подписка и генерация элементов.

`observeOn(scheduler)` задает поток, в котором наблюдатель получает события `onNext`, `onError` и `onComplete`.

Пример:

```java
Observable.<String>create(emitter -> {
            emitter.onNext("hello");
            emitter.onComplete();
        })
        .subscribeOn(new IOThreadScheduler())
        .observeOn(new SingleThreadScheduler());
```

## Обработка ошибок

Если ошибка возникает в источнике или операторе, она передается в метод `onError`.

Например, при ошибке деления на ноль:

```java
Observable.just(1, 0)
        .map(number -> 10 / number)
        .subscribe(observer);
```

Ошибка будет передана в `observer.onError(...)`.

## Тестирование

Unit-тесты находятся в файле:

```text
src/test/java/ru/coursework/minirx/ObservableTest.java
```

Проверяются основные сценарии:

- создание `Observable`;
- получение элементов через `Observer`;
- работа `map`;
- работа `filter`;
- работа `flatMap`;
- обработка ошибок;
- работа `subscribeOn`;
- работа `observeOn`;
- отмена подписки через `Disposable`.

## Пример использования

```java
Observable.just(1, 2, 3, 4, 5)
        .map(number -> number * 10)
        .filter(number -> number >= 30)
        .subscribe(new Observer<>() {
            @Override
            public void onNext(Integer item) {
                System.out.println("value = " + item);
            }

            @Override
            public void onError(Throwable t) {
                System.out.println("error = " + t.getMessage());
            }

            @Override
            public void onComplete() {
                System.out.println("complete");
            }
        });
```

## Вывод

В работе реализована учебная реактивная библиотека, которая демонстрирует основные идеи RxJava: поток данных, подписку наблюдателя, операторы преобразования, обработку ошибок, отмену подписки и управление потоками выполнения через Schedulers.
