package org.dips.datastructure.queue;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.concurrent.atomic.AtomicReference;

public final class BasketsQueueLinkState<T> implements ConcurrentQueue<T> {

  private static final VarHandle LINK;

  static {
    try {
      LINK = MethodHandles.lookup()
          .findVarHandle(Node.class, "link", Link.class);
    } catch (ReflectiveOperationException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  private final int MAX_RETRY_ATTEMPTS;
  private final int MAX_JUMPS;

  private final AtomicReference<Node<T>> head;
  private final AtomicReference<Node<T>> tail;

  public BasketsQueueLinkState(int maxRetryAttempts, int maxJumps) {
    Node<T> node = new Node<>();
    head = new AtomicReference<>(node);
    tail = new AtomicReference<>(node);
    MAX_RETRY_ATTEMPTS = maxRetryAttempts;
    MAX_JUMPS = maxJumps;
  }

  @Override
  public void enqueue(T elem) {
    Node<T> node = new Node<>(elem);

    while (true) {
      Node<T> obsrvdTail = tail.get();

      Link<T> observed = linkOf(obsrvdTail);
      Node<T> next = observed.next();
      boolean deleted = observed.deleted();

      if (obsrvdTail != tail.get()) {
        continue;
      }

      if (next == null && !deleted) {

        // Ordinary append.
        if (casLink(
            obsrvdTail,
            observed,
            new Link<>(node, false))) {

          tail.compareAndSet(obsrvdTail, node);
          return;
        }

        // Ordinary append failed.
        // Try inserting into the basket at this position.
        Link<T> currentLink = linkOf(obsrvdTail);
        deleted = currentLink.deleted();
        int attempts = 0;

        while (!deleted && attempts < MAX_RETRY_ATTEMPTS) {

          Node<T> current = currentLink.next();

          // Prepare the unpublished node to point to the
          // current basket top.
          setLink(node, new Link<>(current, false));

          if (casLink(
              obsrvdTail,
              currentLink,
              new Link<>(node, false))) {
            return;
          }

          currentLink = linkOf(obsrvdTail);
          deleted = currentLink.deleted();
          attempts++;
        }

        // This node was never published.
        // Reset it before attempting a fresh append.
        setLink(node, new Link<>(null, false));
        continue;
      }

      if (next != null) {
        var candidate = next;

        // Walk to the physical end of the basket chain
        // before helping advance tail.
        while (linkOf(candidate).next() != null
            && tail.get() == obsrvdTail) {

          candidate = linkOf(candidate).next();
        }

        tail.compareAndSet(obsrvdTail, candidate);
      }
    }
  }

  @Override
  public T dequeue() {
    dequeue:
    while (true) {
      var obsrvdHead = head.get();
      var obsrvdTail = tail.get();

      if (obsrvdHead != head.get()) {
        continue;
      }

      var next = linkOf(obsrvdHead).next();

      if (obsrvdHead == obsrvdTail) {
        if (next == null) {
          return null;
        }

        // Head and tail are the same, but there is
        // a successor. Help the lagging tail.
        var candidate = next;

        while (linkOf(candidate).next() != null
            && tail.get() == obsrvdTail) {

          candidate = linkOf(candidate).next();
        }

        tail.compareAndSet(obsrvdTail, candidate);
      }

      int jumps = 0;
      var current = obsrvdHead;

      while (true) {
        Link<T> observed = linkOf(current);

        var candidate = observed.next();
        var deleted = observed.deleted();

        if (candidate == null) {

          // Reached the physical end.
          if (current != obsrvdHead) {
            head.compareAndSet(obsrvdHead, current);
          }

          return null;
        }

        if (!deleted) {

          // Logical deletion is a CAS on the entire
          // immutable Link state.
          if (casLink(
              current,
              observed,
              new Link<>(candidate, true))) {

            if (jumps >= MAX_JUMPS) {
              head.compareAndSet(obsrvdHead, candidate);
            }

            return candidate.value;
          }

          continue dequeue;
        }

        jumps++;
        current = candidate;
      }
    }
  }

  @SuppressWarnings("unchecked")
  private static <T> Link<T> linkOf(Node<T> node) {
    return (Link<T>) LINK.getVolatile(node);
  }

  private static <T> boolean casLink(
      Node<T> node,
      Link<T> expected,
      Link<T> update) {

    return LINK.compareAndSet(node, expected, update);
  }

  private static <T> void setLink(
      Node<T> node,
      Link<T> update) {

    LINK.setVolatile(node, update);
  }

  private record Link<T>(Node<T> next, boolean deleted) {}

  private static final class Node<T> {

    final T value;
    volatile Link<T> link;

    Node() {
      this(null);
    }

    Node(T value) {
      this.value = value;
      this.link = new Link<>(null, false);
    }
  }
}
