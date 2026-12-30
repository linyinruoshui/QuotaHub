package io.simcompare.pool;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;

@FunctionalInterface
public interface QueueFactory {
    QueueFactory ARRAY = ArrayBlockingQueue::new;

    BlockingQueue<Runnable> create(int capacity);
}
