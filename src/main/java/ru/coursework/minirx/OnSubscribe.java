package ru.coursework.minirx;

@FunctionalInterface
public interface OnSubscribe<T> {
    void subscribe(Emitter<T> emitter);
}
