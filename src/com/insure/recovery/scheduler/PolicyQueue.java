package com.insure.recovery.scheduler;

import com.insure.recovery.models.Claim;
import com.insure.recovery.models.PriorityFlag;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.atomic.AtomicBoolean;

public class PolicyQueue {
    public final String policyNumber;
    private final Deque<Claim> fifo = new ArrayDeque<>();
    // only one worker may hold this policy at a time
    final AtomicBoolean inFlight = new AtomicBoolean(false);

    public PolicyQueue(String policyNumber) {
        this.policyNumber = policyNumber;
    }

    public synchronized void enqueueTail(Claim c) { fifo.addLast(c); }
    public synchronized void enqueueHead(Claim c) { fifo.addFirst(c); }
    public synchronized Claim peek() { return fifo.peekFirst(); }
    public synchronized Claim poll() { return fifo.pollFirst(); }
    public synchronized boolean isEmpty() { return fifo.isEmpty(); }
    public synchronized PriorityFlag headPriorityOrNormal() {
        Claim c = fifo.peekFirst();
        return (c == null) ? PriorityFlag.NORMAL : c.priority;
    }
}
