package org.dips.datastructure.queue;

public sealed interface ConcurrentQueue<T> permits BasketsQueue, BasketsQueueLinkState, BasketsQueueSlackTail, LockFreeQueue, LockedQueue {

  void enqueue(T elem);

  T dequeue();
}
