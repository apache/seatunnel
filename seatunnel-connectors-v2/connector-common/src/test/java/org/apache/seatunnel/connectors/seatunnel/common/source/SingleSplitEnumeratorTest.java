/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.common.source;

import org.apache.seatunnel.api.source.SourceSplitEnumerator;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;

/**
 * Drives the enumerator through its context in the orders the engines use: on Flink, a failed
 * reader is removed, the splits assigned since the last completed checkpoint are handed back
 * (possibly none), and a new reader registers; on Zeta, a restored reader hands its split back to a
 * new enumerator before it registers, and {@code run()} follows once every reader has registered.
 */
public class SingleSplitEnumeratorTest {

    private static final int READER = 0;
    private static final int OTHER_READER = 1;
    private static final int LATE_READER = 2;

    private final Set<Integer> readers = new ConcurrentSkipListSet<>();
    private final List<Integer> assignedReaders = new CopyOnWriteArrayList<>();
    private final List<SingleSplit> assignedSplits = new CopyOnWriteArrayList<>();
    private final List<Integer> noMoreSplitsReaders = new CopyOnWriteArrayList<>();
    private volatile Runnable duringFirstAssignment = () -> {};
    private SingleSplitEnumerator enumerator;

    @BeforeEach
    @SuppressWarnings("unchecked")
    public void setUp() {
        SourceSplitEnumerator.Context<SingleSplit> context =
                Mockito.mock(SourceSplitEnumerator.Context.class);
        Mockito.when(context.registeredReaders()).thenAnswer(invocation -> new TreeSet<>(readers));
        Mockito.doAnswer(
                        invocation -> {
                            if (assignedSplits.isEmpty()) {
                                duringFirstAssignment.run();
                            }
                            assignedReaders.add(invocation.getArgument(0));
                            assignedSplits.add(invocation.getArgument(1));
                            return null;
                        })
                .when(context)
                .assignSplit(Mockito.anyInt(), Mockito.any(SingleSplit.class));
        Mockito.doAnswer(
                        invocation -> {
                            noMoreSplitsReaders.add(invocation.getArgument(0));
                            return null;
                        })
                .when(context)
                .signalNoMoreSplits(Mockito.anyInt());
        enumerator = new SingleSplitEnumerator(context);
    }

    @Test
    public void testFirstAssignmentWhenTheReaderRegistersBeforeRun() throws Exception {
        registerReader(READER);
        Assertions.assertEquals(Collections.emptyList(), noMoreSplitsReaders);
        enumerator.run();
        assertAssignments(READER);
        Assertions.assertEquals(Collections.singletonList(READER), noMoreSplitsReaders);

        enumerator.run();
        registerReader(READER);
        assertAssignments(READER);
        Assertions.assertEquals(Collections.singletonList(READER), noMoreSplitsReaders);
    }

    @Test
    public void testFirstAssignmentWhenRunBeforeTheReaderRegisters() throws Exception {
        enumerator.run();
        assertAssignments();
        Assertions.assertEquals(Collections.emptyList(), noMoreSplitsReaders);

        registerReader(READER);
        assertAssignments(READER);
        Assertions.assertEquals(Collections.singletonList(READER), noMoreSplitsReaders);

        enumerator.run();
        registerReader(READER);
        assertAssignments(READER);
        Assertions.assertEquals(Collections.singletonList(READER), noMoreSplitsReaders);
    }

    @Test
    public void testSignalNoMoreSplitsForMultipleLateAndRestartedReaders() throws Exception {
        registerReader(READER);
        registerReader(OTHER_READER);
        Assertions.assertEquals(Collections.emptyList(), noMoreSplitsReaders);

        enumerator.run();
        assertAssignments(READER);
        Assertions.assertEquals(Arrays.asList(READER, OTHER_READER), noMoreSplitsReaders);

        registerReader(LATE_READER);
        Assertions.assertEquals(
                Arrays.asList(READER, OTHER_READER, LATE_READER), noMoreSplitsReaders);

        // Post-checkpoint failover where reader restores its split from reader state (empty list).
        restartReader(Collections.emptyList());
        Assertions.assertEquals(
                Arrays.asList(READER, OTHER_READER, LATE_READER, READER), noMoreSplitsReaders);

        // Pre-checkpoint failover where the split is handed back and reassigned to OTHER_READER.
        SingleSplit split = assignedSplits.get(0);
        readers.remove(READER);
        enumerator.addSplitsBack(Collections.singletonList(split), READER);
        assertAssignments(READER, OTHER_READER);
        Assertions.assertEquals(
                Arrays.asList(READER, OTHER_READER, LATE_READER, READER, OTHER_READER, LATE_READER),
                noMoreSplitsReaders);
    }

    @Test
    public void testSplitGivenBackIsAssignedAgainWhenTheReaderRegisters() throws Exception {
        start();
        SingleSplit split = assignedSplits.get(0);

        readers.remove(READER);
        enumerator.addSplitsBack(Collections.singletonList(split), READER);
        assertAssignments(READER);

        registerReader(READER);
        enumerator.run();
        assertAssignments(READER, READER);
        Assertions.assertSame(split, assignedSplits.get(1));
    }

    @Test
    public void testSplitGivenBackWhileTheReaderIsRegisteredIsAssignedAtOnce() throws Exception {
        start();
        SingleSplit split = assignedSplits.get(0);

        enumerator.addSplitsBack(Collections.singletonList(split), READER);
        assertAssignments(READER, READER);
        Assertions.assertSame(split, assignedSplits.get(1));

        enumerator.run();
        registerReader(READER);
        assertAssignments(READER, READER);
    }

    @Test
    public void testSplitGivenBackGoesToARegisteredReader() throws Exception {
        registerReader(READER);
        registerReader(OTHER_READER);
        enumerator.run();
        assertAssignments(READER);
        SingleSplit split = assignedSplits.get(0);

        readers.remove(READER);
        enumerator.addSplitsBack(Collections.singletonList(split), READER);
        assertAssignments(READER, OTHER_READER);
        Assertions.assertSame(split, assignedSplits.get(1));
    }

    @Test
    public void testRestoredSplitIsAssignedOnceWhenTheReaderRegistersAndRunFollows()
            throws Exception {
        SingleSplit restored = new SingleSplit(new byte[] {1});

        enumerator.addSplitsBack(Collections.singletonList(restored), READER);
        assertAssignments();

        registerReader(READER);
        enumerator.run();
        assertAssignments(READER);
        Assertions.assertSame(restored, assignedSplits.get(0));
    }

    @Test
    public void testEmptyListGivenBackIsHarmless() throws Exception {
        start();

        // The reader fails before a checkpoint completes: it gets the split back.
        restartReader(Collections.singletonList(assignedSplits.get(0)));
        assertAssignments(READER, READER);

        // It fails again: nothing was assigned since the last checkpoint, so the list is empty.
        Assertions.assertDoesNotThrow(() -> restartReader(Collections.emptyList()));
        Assertions.assertDoesNotThrow(
                () -> enumerator.addSplitsBack(Collections.emptyList(), READER));
        assertAssignments(READER, READER);
    }

    @Test
    public void testEmptyListGivenBackKeepsAPendingSplit() throws Exception {
        start();
        SingleSplit split = assignedSplits.get(0);

        // The split comes back while no reader is registered, then an empty list follows.
        readers.remove(READER);
        enumerator.addSplitsBack(Collections.singletonList(split), READER);
        enumerator.addSplitsBack(Collections.emptyList(), READER);
        assertAssignments(READER);

        registerReader(READER);
        enumerator.run();
        assertAssignments(READER, READER);
        Assertions.assertSame(split, assignedSplits.get(1));
    }

    /**
     * On Zeta, a split given back and a reader registration reach the enumerator under different
     * engine locks. While the split is being assigned, another reader registers from a second
     * thread. The assignment goes on only once that thread is blocked on the enumerator, held by
     * the assigning thread, or has finished its registration, so the test does not depend on
     * timing: with the lock, the registration waits and then finds the split assigned; without it,
     * the registration assigns the split a second time and the test fails.
     */
    @Test
    public void testReaderRegisteringDuringAnAssignmentDoesNotAssignTheSplitAgain()
            throws Exception {
        readers.add(READER);
        readers.add(OTHER_READER);
        List<Throwable> failures = new CopyOnWriteArrayList<>();
        Thread otherReader =
                new Thread(
                        () -> {
                            try {
                                enumerator.registerReader(OTHER_READER);
                            } catch (Throwable t) {
                                failures.add(t);
                            }
                        },
                        "other-reader");
        otherReader.setDaemon(true);
        Thread assigningThread = Thread.currentThread();
        AtomicBoolean otherReaderStarted = new AtomicBoolean();
        duringFirstAssignment =
                () -> {
                    if (otherReaderStarted.compareAndSet(false, true)) {
                        otherReader.start();
                        awaitRegistrationAttempt(otherReader, assigningThread);
                    }
                };

        try {
            enumerator.addSplitsBack(Collections.singletonList(new SingleSplit(null)), READER);
        } finally {
            otherReader.join(TimeUnit.SECONDS.toMillis(10));
        }

        Assertions.assertTrue(otherReaderStarted.get());
        Assertions.assertFalse(otherReader.isAlive(), "the other reader did not finish");
        Assertions.assertEquals(Collections.emptyList(), failures);
        assertAssignments(READER);
    }

    /**
     * Waits until the other reader is blocked on the monitor of the enumerator while the assigning
     * thread holds it, or has finished its registration. Fails after 10 seconds otherwise.
     */
    private static void awaitRegistrationAttempt(Thread otherReader, Thread assigningThread) {
        ThreadMXBean threads = ManagementFactory.getThreadMXBean();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadline) {
            Thread.State state = otherReader.getState();
            if (state == Thread.State.TERMINATED) {
                return;
            }
            if (state == Thread.State.BLOCKED) {
                ThreadInfo info = threads.getThreadInfo(otherReader.getId());
                if (info != null
                        && info.getLockOwnerId() == assigningThread.getId()
                        && info.getLockInfo() != null
                        && SingleSplitEnumerator.class
                                .getName()
                                .equals(info.getLockInfo().getClassName())) {
                    return;
                }
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
        }
        throw new AssertionError(
                "the other reader neither blocked on the enumerator nor finished its registration");
    }

    private void start() throws Exception {
        registerReader(READER);
        enumerator.run();
        assertAssignments(READER);
    }

    private void registerReader(int reader) {
        readers.add(reader);
        enumerator.registerReader(reader);
    }

    private void restartReader(List<SingleSplit> splitsGivenBack) {
        readers.remove(READER);
        enumerator.addSplitsBack(splitsGivenBack, READER);
        registerReader(READER);
    }

    private void assertAssignments(Integer... expectedReaders) {
        Assertions.assertEquals(expectedReaders.length, assignedSplits.size(), "assignments");
        Assertions.assertEquals(Arrays.asList(expectedReaders), assignedReaders, "readers");
    }
}
