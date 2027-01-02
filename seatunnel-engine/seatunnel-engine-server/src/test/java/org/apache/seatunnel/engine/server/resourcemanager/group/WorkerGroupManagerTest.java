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

package org.apache.seatunnel.engine.server.resourcemanager.group;

import org.apache.seatunnel.api.options.EnvCommonOptions;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.exception.JobException;
import org.apache.seatunnel.engine.server.common.statestore.workergroup.WorkerGroupStateStore;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.cluster.Address;

import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

public class WorkerGroupManagerTest {

    /** The node that is asked to change the groups is the active master and stays it. */
    private static final BooleanSupplier ACTIVE_MASTER = () -> true;

    private static final Supplier<Map<String, ? extends Collection<Long>>> NO_JOBS =
            Collections::emptyMap;

    /**
     * Version of the scenario definition: one version stored by the master that took the definition
     * over, two groups created and one worker removed.
     */
    private static final long SCENARIO_VERSION = 4;

    /** The version after the scenario, under which the tests put a document that cannot be read. */
    private static final long UNREADABLE_VERSION = SCENARIO_VERSION + 1;

    /** A stored document with a group name that is not allowed, so that it cannot be read. */
    private static final String UNREADABLE_DOCUMENT =
            "{\"version\":"
                    + UNREADABLE_VERSION
                    + ",\"groups\":{\"bad name\":[\"worker-a\"]},\"excludedFromDefault\":[]}";

    /** Keeps the versions in memory, like the cluster state does for the masters. */
    private static class InMemoryStore implements WorkerGroupStateStore {
        private final NavigableMap<Long, String> versions = new ConcurrentSkipListMap<>();
        private final AtomicInteger writes = new AtomicInteger();
        private volatile boolean failWrites;

        @Override
        public NavigableMap<Long, String> readAll() {
            return new TreeMap<>(versions);
        }

        @Override
        public boolean writeIfAbsent(long version, String newDefinition) {
            if (failWrites) {
                throw new IllegalStateException("store is not reachable");
            }
            // The store picks the latest document by this version, so it must be the document's.
            Assertions.assertEquals(
                    WorkerGroupDefinition.fromJson(newDefinition).getVersion(), version);
            // A stored document is never replaced: the writer that comes second is told so.
            String stored = versions.putIfAbsent(version, newDefinition);
            if (stored != null) {
                return stored.equals(newDefinition);
            }
            writes.incrementAndGet();
            return true;
        }

        @Override
        public void removeVersionsBelow(long version) {
            versions.headMap(version, false).clear();
        }
    }

    /** The documents of the cluster as one master reaches them, with a step before each write. */
    private static class MasterStore implements WorkerGroupStateStore {
        private final InMemoryStore shared;
        private volatile Runnable beforeWrite = () -> {};

        private MasterStore(InMemoryStore shared) {
            this.shared = shared;
        }

        @Override
        public NavigableMap<Long, String> readAll() {
            return shared.readAll();
        }

        @Override
        public boolean writeIfAbsent(long version, String newDefinition) {
            beforeWrite.run();
            return shared.writeIfAbsent(version, newDefinition);
        }

        @Override
        public void removeVersionsBelow(long version) {
            shared.removeVersionsBelow(version);
        }
    }

    /**
     * A change that a master accepted and that is held up right before it reaches the store, as the
     * change of a master is while another node takes over.
     */
    private static class LateChange {
        private final CountDownLatch reachedStore = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);
        private final FutureTask<WorkerGroupDefinition> result;
        private final Thread thread;

        private LateChange(
                WorkerGroupManager master, MasterStore masterStore, WorkerGroupChange change)
                throws InterruptedException {
            masterStore.beforeWrite =
                    () -> {
                        reachedStore.countDown();
                        try {
                            // Bounded, so that a test that fails early does not leave it parked.
                            released.await(1, TimeUnit.MINUTES);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    };
            result = new FutureTask<>(() -> master.update(change, NO_JOBS, ACTIVE_MASTER));
            thread = new Thread(result, "late-worker-group-change");
            thread.setDaemon(true);
            thread.start();
            Assertions.assertTrue(
                    reachedStore.await(10, TimeUnit.SECONDS),
                    "The change did not get as far as the store.");
        }

        /** Lets the write reach the store and returns what the caller of the change is told. */
        private WorkerGroupConflictException arriveAndExpectConflict() throws Exception {
            released.countDown();
            ExecutionException failed =
                    Assertions.assertThrows(
                            ExecutionException.class, () -> result.get(10, TimeUnit.SECONDS));
            thread.join(TimeUnit.SECONDS.toMillis(10));
            Assertions.assertTrue(
                    failed.getCause() instanceof WorkerGroupConflictException,
                    String.valueOf(failed.getCause()));
            return (WorkerGroupConflictException) failed.getCause();
        }
    }

    private static WorkerGroupManager enabledManager(WorkerGroupStateStore store) {
        WorkerGroupManager manager = new WorkerGroupManager(true, () -> store);
        manager.load();
        return manager;
    }

    private static Map<String, List<String>> scenarioGroups() {
        Map<String, List<String>> groups = new LinkedHashMap<>();
        groups.put("A", Arrays.asList("worker-a", "worker-b"));
        groups.put("B", Arrays.asList("worker-b", "worker-c"));
        return groups;
    }

    /** Groups from the STIP-47 scenario: a and c are dedicated, b is shared, c leaves default. */
    private static WorkerGroupManager scenarioManager() {
        return scenarioManager(new InMemoryStore());
    }

    /**
     * Builds the scenario on a master that takes over a cluster without groups, with one change per
     * group and worker.
     */
    private static WorkerGroupManager scenarioManager(WorkerGroupStateStore store) {
        WorkerGroupManager manager = enabledManager(store);
        scenarioGroups()
                .forEach(
                        (group, workers) ->
                                manager.update(
                                        WorkerGroupChange.setGroup(group, workers),
                                        NO_JOBS,
                                        ACTIVE_MASTER));
        manager.update(
                WorkerGroupChange.removeWorker("default", "worker-c"), NO_JOBS, ACTIVE_MASTER);
        Assertions.assertEquals(SCENARIO_VERSION, manager.getDefinition().getVersion());
        return manager;
    }

    private static WorkerProfile worker(int port, String workerName) throws UnknownHostException {
        WorkerProfile workerProfile = new WorkerProfile(new Address("127.0.0.1", port));
        Map<String, String> attributes = new HashMap<>();
        attributes.put("team", "team1");
        if (workerName != null) {
            attributes.put(Constant.WORKER_NAME_ATTRIBUTE, workerName);
        }
        workerProfile.setAttributes(attributes);
        return workerProfile;
    }

    private static List<Address> joinOrder(WorkerProfile... workers) {
        return Arrays.stream(workers).map(WorkerProfile::getAddress).collect(Collectors.toList());
    }

    private static List<String> names(List<WorkerProfile> workers) {
        return workers.stream().map(WorkerGroupManager::workerName).collect(Collectors.toList());
    }

    @Test
    public void testGroupContainsOnlyItsListedWorkers() throws Exception {
        WorkerGroupManager manager = scenarioManager();
        WorkerProfile a = worker(5801, "worker-a");
        WorkerProfile b = worker(5802, "worker-b");
        WorkerProfile c = worker(5803, "worker-c");
        List<WorkerProfile> workers = Arrays.asList(a, b, c);

        Assertions.assertEquals(
                Arrays.asList("worker-a", "worker-b"),
                names(manager.filterMembers("A", workers, () -> joinOrder(a, b, c))));
        // worker-b is shared: it is a candidate for both groups.
        Assertions.assertEquals(
                Arrays.asList("worker-b", "worker-c"),
                names(manager.filterMembers("B", workers, () -> joinOrder(a, b, c))));
        Assertions.assertTrue(
                manager.filterMembers("undefined", workers, () -> joinOrder(a, b, c)).isEmpty());
    }

    @Test
    public void testDefaultGroupKeepsGroupedWorkersUnlessExcluded() throws Exception {
        WorkerGroupManager manager = scenarioManager();
        WorkerProfile a = worker(5801, "worker-a");
        WorkerProfile b = worker(5802, "worker-b");
        WorkerProfile c = worker(5803, "worker-c");
        WorkerProfile ungrouped = worker(5804, "worker-d");
        List<WorkerProfile> workers = Arrays.asList(a, b, c, ungrouped);

        // Joining a group does not remove a worker from default; only the exclude list does.
        List<String> expected = Arrays.asList("worker-a", "worker-b", "worker-d");
        Assertions.assertEquals(
                expected,
                names(
                        manager.filterMembers(
                                WorkerGroupManager.DEFAULT_GROUP,
                                workers,
                                () -> joinOrder(a, b, c, ungrouped))));
        // A request without a group uses the default group.
        Assertions.assertEquals(
                expected,
                names(manager.filterMembers(null, workers, () -> joinOrder(a, b, c, ungrouped))));

        Assertions.assertEquals(Arrays.asList("default", "A"), manager.groupsOf("worker-a"));
        Assertions.assertEquals(Arrays.asList("default", "A", "B"), manager.groupsOf("worker-b"));
        Assertions.assertEquals(Collections.singletonList("B"), manager.groupsOf("worker-c"));
    }

    @Test
    public void testWorkerWithoutNameIsIdentifiedByAddress() throws Exception {
        WorkerGroupManager manager = enabledManager(new InMemoryStore());
        manager.update(
                WorkerGroupChange.setGroup("A", Collections.singletonList("127.0.0.1:5801")),
                NO_JOBS,
                ACTIVE_MASTER);
        WorkerProfile unnamed = worker(5801, null);
        WorkerProfile other = worker(5802, null);

        Assertions.assertEquals("127.0.0.1:5801", WorkerGroupManager.workerName(unnamed));
        Assertions.assertEquals(
                Collections.singletonList("127.0.0.1:5801"),
                names(
                        manager.filterMembers(
                                "A",
                                Arrays.asList(unnamed, other),
                                () -> joinOrder(unnamed, other))));
    }

    @Test
    public void testDuplicateNameIsOwnedByTheWorkerThatJoinedFirst() throws Exception {
        WorkerGroupManager manager = scenarioManager();
        WorkerProfile first = worker(5801, "worker-a");
        WorkerProfile second = worker(5802, "worker-a");

        // The registry order must not matter, only the cluster join order does.
        List<WorkerProfile> members =
                manager.filterMembers(
                        "A", Arrays.asList(second, first), () -> joinOrder(first, second));
        Assertions.assertEquals(1, members.size());
        Assertions.assertEquals(first.getAddress(), members.get(0).getAddress());

        // The later worker is not scheduled at all, not even through the default group.
        List<WorkerProfile> defaultMembers =
                manager.filterMembers(
                        null, Arrays.asList(second, first), () -> joinOrder(first, second));
        Assertions.assertEquals(1, defaultMembers.size());
        Assertions.assertEquals(first.getAddress(), defaultMembers.get(0).getAddress());

        // Once the first worker leaves, the remaining one owns the name.
        List<WorkerProfile> afterLeave =
                manager.filterMembers(
                        "A", Collections.singletonList(second), () -> joinOrder(second));
        Assertions.assertEquals(second.getAddress(), afterLeave.get(0).getAddress());
    }

    @Test
    public void testJoinOrderIsOnlyReadWhenANameIsDuplicated() throws Exception {
        WorkerGroupManager manager = scenarioManager();
        List<WorkerProfile> workers = new ArrayList<>();
        workers.add(worker(5801, "worker-a"));
        workers.add(worker(5802, "worker-b"));

        Assertions.assertEquals(
                2,
                manager.filterMembers(
                                "A",
                                workers,
                                () -> {
                                    throw new AssertionError("join order must not be read");
                                })
                        .size());
    }

    @Test
    public void testResolveJobWorkerGroup() {
        Assertions.assertEquals("default", WorkerGroupManager.resolveJobWorkerGroup(null));
        Assertions.assertEquals(
                "default", WorkerGroupManager.resolveJobWorkerGroup(new HashMap<>()));
        Map<String, Object> envOptions = new HashMap<>();
        envOptions.put(EnvCommonOptions.WORKER_GROUP.key(), "  ");
        Assertions.assertEquals("default", WorkerGroupManager.resolveJobWorkerGroup(envOptions));
        envOptions.put(EnvCommonOptions.WORKER_GROUP.key(), " A ");
        Assertions.assertEquals("A", WorkerGroupManager.resolveJobWorkerGroup(envOptions));
    }

    @Test
    public void testCheckJobWorkerGroup() {
        WorkerGroupManager manager = scenarioManager();
        Map<String, Object> envOptions = new HashMap<>();

        Assertions.assertDoesNotThrow(() -> manager.checkJobWorkerGroup(envOptions, false));
        envOptions.put(EnvCommonOptions.WORKER_GROUP.key(), "default");
        Assertions.assertDoesNotThrow(() -> manager.checkJobWorkerGroup(envOptions, false));
        envOptions.put(EnvCommonOptions.WORKER_GROUP.key(), "A");
        Assertions.assertDoesNotThrow(() -> manager.checkJobWorkerGroup(envOptions, false));

        envOptions.put(EnvCommonOptions.WORKER_GROUP.key(), "C");
        JobException unknownGroup =
                Assertions.assertThrows(
                        JobException.class, () -> manager.checkJobWorkerGroup(envOptions, false));
        Assertions.assertTrue(
                unknownGroup
                        .getMessage()
                        .contains("`worker_group = \"C\"`, but this worker group is not defined"),
                unknownGroup.getMessage());
        Assertions.assertTrue(
                unknownGroup.getMessage().contains("[A, B]"), unknownGroup.getMessage());
    }

    @Test
    public void testDisabledManagerOnlyAcceptsTheDefaultGroup() {
        WorkerGroupManager manager = WorkerGroupManager.DISABLED;
        Map<String, Object> envOptions = new HashMap<>();

        Assertions.assertFalse(manager.isEnabled());
        Assertions.assertDoesNotThrow(() -> manager.checkJobWorkerGroup(envOptions, false));
        envOptions.put(EnvCommonOptions.WORKER_GROUP.key(), "default");
        Assertions.assertDoesNotThrow(() -> manager.checkJobWorkerGroup(envOptions, false));

        envOptions.put(EnvCommonOptions.WORKER_GROUP.key(), "A");
        JobException disabled =
                Assertions.assertThrows(
                        JobException.class, () -> manager.checkJobWorkerGroup(envOptions, false));
        Assertions.assertTrue(
                disabled.getMessage().contains("worker groups are not enabled on this cluster"),
                disabled.getMessage());
        Assertions.assertTrue(
                disabled.getMessage().contains("worker-group.enabled: true"),
                disabled.getMessage());
    }

    @Test
    public void testNothingIsDefinedBeforeTheFirstChange() throws Exception {
        InMemoryStore store = new InMemoryStore();
        WorkerGroupManager manager = enabledManager(store);
        WorkerProfile a = worker(5801, "worker-a");
        WorkerProfile b = worker(5802, "worker-b");

        // The master stored the definition when it took it over, as every master does.
        Assertions.assertEquals(1, manager.getDefinition().getVersion());
        Assertions.assertTrue(manager.getGroups().isEmpty());
        Assertions.assertTrue(manager.getExcludedFromDefault().isEmpty());
        // Without a definition every registered worker is in the default group, as before.
        Assertions.assertEquals(
                Arrays.asList("worker-a", "worker-b"),
                names(manager.filterMembers(null, Arrays.asList(a, b), () -> joinOrder(a, b))));
        // What it stored defines nothing either.
        Assertions.assertEquals(
                Collections.singletonMap(
                        1L, "{\"version\":1,\"groups\":{},\"excludedFromDefault\":[]}"),
                store.readAll());
    }

    @Test
    public void testChangeIsStoredAndLoadedByAMasterThatTakesOver() {
        InMemoryStore store = new InMemoryStore();
        WorkerGroupManager firstMaster = scenarioManager(store);

        Assertions.assertEquals(SCENARIO_VERSION, firstMaster.getDefinition().getVersion());
        Assertions.assertEquals(SCENARIO_VERSION, store.writes.get());
        // Only the latest version and the one before it are kept.
        Assertions.assertEquals(
                new HashSet<>(Arrays.asList(SCENARIO_VERSION - 1, SCENARIO_VERSION)),
                store.readAll().keySet());

        // A new active master creates a new manager and reads what the previous one stored. It
        // stores the same groups as the next version, so that a change the previous master may
        // still be storing finds that number taken.
        WorkerGroupManager nextMaster = enabledManager(store);
        Assertions.assertEquals(SCENARIO_VERSION + 1, nextMaster.getDefinition().getVersion());
        Assertions.assertTrue(
                nextMaster.getDefinition().hasSameMembership(firstMaster.getDefinition()));
        Assertions.assertEquals(
                new HashSet<>(Arrays.asList(SCENARIO_VERSION, SCENARIO_VERSION + 1)),
                store.readAll().keySet());
        Assertions.assertEquals(
                Arrays.asList("A", "B"), new ArrayList<>(nextMaster.getGroups().keySet()));
        Assertions.assertEquals(
                new LinkedHashSet<>(Arrays.asList("worker-b", "worker-c")),
                nextMaster.getGroups().get("B"));
        Assertions.assertEquals(
                Collections.singleton("worker-c"), nextMaster.getExcludedFromDefault());
        Assertions.assertTrue(nextMaster.isMember("A", "worker-b"));
        Assertions.assertFalse(nextMaster.isMember("default", "worker-c"));
    }

    @Test
    public void testOneWorkerIsAddedAndRemovedWithoutNamingTheOtherMembers() {
        InMemoryStore store = new InMemoryStore();
        WorkerGroupManager manager = scenarioManager(store);

        WorkerGroupDefinition added =
                manager.update(
                        WorkerGroupChange.addWorker("A", " worker-d "), NO_JOBS, ACTIVE_MASTER);
        Assertions.assertEquals(SCENARIO_VERSION + 1, added.getVersion());
        Assertions.assertEquals(
                new LinkedHashSet<>(Arrays.asList("worker-a", "worker-b", "worker-d")),
                manager.getGroups().get("A"));

        WorkerGroupDefinition removed =
                manager.update(
                        WorkerGroupChange.removeWorker("A", "worker-a"), NO_JOBS, ACTIVE_MASTER);
        Assertions.assertEquals(SCENARIO_VERSION + 2, removed.getVersion());
        Assertions.assertEquals(
                new LinkedHashSet<>(Arrays.asList("worker-b", "worker-d")),
                manager.getGroups().get("A"));

        // The group that was not named, and the workers removed from default, stay as they were.
        Assertions.assertEquals(
                new LinkedHashSet<>(Arrays.asList("worker-b", "worker-c")),
                manager.getGroups().get("B"));
        Assertions.assertEquals(
                Collections.singleton("worker-c"), manager.getExcludedFromDefault());
        Assertions.assertTrue(
                enabledManager(store).getDefinition().hasSameMembership(manager.getDefinition()));
    }

    @Test
    public void testSetGroupCreatesAGroupOrReplacesAllItsMembers() {
        WorkerGroupManager manager = scenarioManager();

        manager.update(
                WorkerGroupChange.setGroup("C", Collections.emptyList()), NO_JOBS, ACTIVE_MASTER);
        Assertions.assertEquals(
                Arrays.asList("A", "B", "C"), new ArrayList<>(manager.getGroups().keySet()));
        Assertions.assertTrue(manager.getGroups().get("C").isEmpty());

        manager.update(
                WorkerGroupChange.setGroup("A", Arrays.asList("worker-x", "worker-y")),
                NO_JOBS,
                ACTIVE_MASTER);
        // A replaced group keeps its place, and only its own members change.
        Assertions.assertEquals(
                Arrays.asList("A", "B", "C"), new ArrayList<>(manager.getGroups().keySet()));
        Assertions.assertEquals(
                new LinkedHashSet<>(Arrays.asList("worker-x", "worker-y")),
                manager.getGroups().get("A"));
        Assertions.assertEquals(
                new LinkedHashSet<>(Arrays.asList("worker-b", "worker-c")),
                manager.getGroups().get("B"));
    }

    @Test
    public void testWorkerIsRemovedFromTheDefaultGroupAndPutBack() throws Exception {
        WorkerGroupManager manager = scenarioManager();
        WorkerProfile a = worker(5801, "worker-a");
        WorkerProfile c = worker(5803, "worker-c");
        List<WorkerProfile> workers = Arrays.asList(a, c);

        manager.update(
                WorkerGroupChange.removeWorker("default", "worker-a"), NO_JOBS, ACTIVE_MASTER);
        Assertions.assertEquals(
                new LinkedHashSet<>(Arrays.asList("worker-c", "worker-a")),
                manager.getExcludedFromDefault());
        Assertions.assertTrue(
                manager.filterMembers(null, workers, () -> joinOrder(a, c)).isEmpty());
        // Leaving the default group does not touch the other groups of the worker.
        Assertions.assertEquals(Collections.singletonList("A"), manager.groupsOf("worker-a"));

        manager.update(WorkerGroupChange.addWorker("default", "worker-c"), NO_JOBS, ACTIVE_MASTER);
        Assertions.assertEquals(
                Collections.singleton("worker-a"), manager.getExcludedFromDefault());
        Assertions.assertEquals(
                Collections.singletonList("worker-c"),
                names(manager.filterMembers(null, workers, () -> joinOrder(a, c))));
    }

    @Test
    public void testBuiltInDefaultGroupCannotBeCreatedReplacedOrDeleted() {
        WorkerGroupManager manager = scenarioManager();

        assertRejected(
                IllegalArgumentException.class,
                manager,
                WorkerGroupChange.setGroup("default", Collections.singletonList("worker-a")),
                "'default' is the built-in worker group and cannot be created, replaced or deleted");
        assertRejected(
                IllegalArgumentException.class,
                manager,
                WorkerGroupChange.deleteGroup("default"),
                "'default' is the built-in worker group and cannot be created, replaced or deleted");
    }

    @Test
    public void testChangeToSomethingThatDoesNotExistIsRejected() {
        WorkerGroupManager manager = scenarioManager();

        // A misspelled group must not be created on the side by adding a worker to it.
        assertRejected(
                WorkerGroupNotFoundException.class,
                manager,
                WorkerGroupChange.addWorker("AA", "worker-d"),
                "Worker group 'AA' is not defined. Defined worker groups: [A, B]");
        assertRejected(
                WorkerGroupNotFoundException.class,
                manager,
                WorkerGroupChange.removeWorker("AA", "worker-a"),
                "Worker group 'AA' is not defined");
        assertRejected(
                WorkerGroupNotFoundException.class,
                manager,
                WorkerGroupChange.deleteGroup("AA"),
                "Worker group 'AA' is not defined");
        // A misspelled worker must be reported instead of looking like a successful removal.
        assertRejected(
                WorkerGroupNotFoundException.class,
                manager,
                WorkerGroupChange.removeWorker("A", "worker-c"),
                "Worker 'worker-c' is not a member of worker group 'A'");
        assertRejected(
                WorkerGroupNotFoundException.class,
                manager,
                WorkerGroupChange.removeWorker("default", "worker-c"),
                "Worker 'worker-c' has already been removed from the built-in worker group");
    }

    @Test
    public void testChangeBasedOnAnOutdatedVersionIsRejected() {
        InMemoryStore store = new InMemoryStore();
        WorkerGroupManager manager = scenarioManager(store);

        // Two administrators read the same version of group A. The first change is applied.
        Assertions.assertEquals(
                SCENARIO_VERSION + 1,
                manager.update(
                                WorkerGroupChange.setGroup(
                                                "A", Collections.singletonList("worker-a"))
                                        .basedOn(SCENARIO_VERSION),
                                NO_JOBS,
                                ACTIVE_MASTER)
                        .getVersion());

        // The second one is still based on that version and must not overwrite the first.
        WorkerGroupConflictException conflict =
                Assertions.assertThrows(
                        WorkerGroupConflictException.class,
                        () ->
                                manager.update(
                                        WorkerGroupChange.setGroup(
                                                        "A", Arrays.asList("worker-a", "worker-d"))
                                                .basedOn(SCENARIO_VERSION),
                                        NO_JOBS,
                                        ACTIVE_MASTER));
        Assertions.assertTrue(
                conflict.getMessage()
                        .contains(
                                "is at version "
                                        + (SCENARIO_VERSION + 1)
                                        + ", but the request is based on version "
                                        + SCENARIO_VERSION),
                conflict.getMessage());
        Assertions.assertEquals(SCENARIO_VERSION + 1, manager.getDefinition().getVersion());
        Assertions.assertEquals(Collections.singleton("worker-a"), manager.getGroups().get("A"));
        Assertions.assertEquals(SCENARIO_VERSION + 1, store.writes.get());

        // Without a version the same change is applied to the definition as it is now.
        Assertions.assertEquals(
                SCENARIO_VERSION + 2,
                manager.update(WorkerGroupChange.addWorker("A", "worker-d"), NO_JOBS, ACTIVE_MASTER)
                        .getVersion());
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> WorkerGroupChange.addWorker("A", "worker-e").basedOn(-1L));
    }

    @Test
    public void testChangeToWhatIsAlreadyThereKeepsTheVersion() {
        InMemoryStore store = new InMemoryStore();
        WorkerGroupManager manager = scenarioManager(store);

        // A caller that applies the same desired state again must not grow the stored history.
        List<WorkerGroupChange> repeated =
                Arrays.asList(
                        WorkerGroupChange.setGroup(
                                "A", Arrays.asList("worker-b", "worker-a", " worker-b ")),
                        WorkerGroupChange.addWorker("A", "worker-a"),
                        WorkerGroupChange.addWorker("default", "worker-a"));
        for (WorkerGroupChange change : repeated) {
            Assertions.assertEquals(
                    SCENARIO_VERSION,
                    manager.update(change, NO_JOBS, ACTIVE_MASTER).getVersion(),
                    change::toString);
        }
        Assertions.assertEquals(SCENARIO_VERSION, store.writes.get());
    }

    @Test
    public void testGroupUsedByJobsCannotBeDeleted() {
        WorkerGroupManager manager = scenarioManager();
        Supplier<Map<String, ? extends Collection<Long>>> jobsOfGroupA =
                () -> Collections.singletonMap("A", Arrays.asList(11L, 12L));

        WorkerGroupConflictException inUse =
                Assertions.assertThrows(
                        WorkerGroupConflictException.class,
                        () ->
                                manager.update(
                                        WorkerGroupChange.deleteGroup("A"),
                                        jobsOfGroupA,
                                        ACTIVE_MASTER));
        Assertions.assertTrue(
                inUse.getMessage()
                        .contains("Worker group 'A' is used by running or pending jobs [11, 12]"),
                inUse.getMessage());
        Assertions.assertEquals(SCENARIO_VERSION, manager.getDefinition().getVersion());
        Assertions.assertTrue(manager.getGroups().containsKey("A"));

        // Removing members of a group in use is allowed: running jobs are not touched.
        Assertions.assertEquals(
                SCENARIO_VERSION + 1,
                manager.update(
                                WorkerGroupChange.setGroup("A", Collections.emptyList()),
                                jobsOfGroupA,
                                ACTIVE_MASTER)
                        .getVersion());

        // A group that no job uses can be deleted.
        Assertions.assertEquals(
                SCENARIO_VERSION + 2,
                manager.update(WorkerGroupChange.deleteGroup("B"), jobsOfGroupA, ACTIVE_MASTER)
                        .getVersion());
        Assertions.assertFalse(manager.getGroups().containsKey("B"));
    }

    @Test
    public void testDeletionIsRefusedWhileTheJobsInUseAreNotKnown() {
        WorkerGroupManager manager = scenarioManager();

        // A master that is still restoring jobs cannot say which groups are in use.
        Assertions.assertThrows(
                WorkerGroupConflictException.class,
                () ->
                        manager.update(
                                WorkerGroupChange.deleteGroup("B"),
                                () -> {
                                    throw new WorkerGroupConflictException("still restoring");
                                },
                                ACTIVE_MASTER));
        Assertions.assertEquals(SCENARIO_VERSION, manager.getDefinition().getVersion());
        Assertions.assertTrue(manager.getGroups().containsKey("B"));
        // The lock must be free again, or every later change and submission would hang.
        Assertions.assertEquals(
                SCENARIO_VERSION + 1,
                manager.update(WorkerGroupChange.deleteGroup("B"), NO_JOBS, ACTIVE_MASTER)
                        .getVersion());
    }

    @Test
    public void testJobsAreOnlyLookedUpWhenAGroupIsDeleted() {
        WorkerGroupManager manager = scenarioManager();
        Supplier<Map<String, ? extends Collection<Long>>> mustNotBeAsked =
                () -> {
                    throw new AssertionError("jobs must not be looked up");
                };

        manager.update(
                WorkerGroupChange.setGroup("C", Collections.singletonList("worker-d")),
                mustNotBeAsked,
                ACTIVE_MASTER);
        manager.update(WorkerGroupChange.addWorker("C", "worker-e"), mustNotBeAsked, ACTIVE_MASTER);
        manager.update(
                WorkerGroupChange.removeWorker("C", "worker-d"), mustNotBeAsked, ACTIVE_MASTER);
        manager.update(
                WorkerGroupChange.removeWorker("default", "worker-d"),
                mustNotBeAsked,
                ACTIVE_MASTER);
        Assertions.assertEquals(SCENARIO_VERSION + 4, manager.getDefinition().getVersion());
    }

    @Test
    public void testInvalidNamesAreRejected() {
        WorkerGroupManager manager = scenarioManager();

        assertRejected(
                IllegalArgumentException.class,
                manager,
                WorkerGroupChange.setGroup("bad name", Collections.singletonList("worker-a")),
                "Invalid worker group name 'bad name'");
        assertRejected(
                IllegalArgumentException.class,
                manager,
                WorkerGroupChange.setGroup(
                        String.join("", Collections.nCopies(64, "g")),
                        Collections.singletonList("worker-a")),
                "must be 1 to 63 characters long");
        assertRejected(
                IllegalArgumentException.class,
                manager,
                WorkerGroupChange.setGroup("A", Arrays.asList("worker-a", " ")),
                "The member list of worker group 'A' contains an empty worker name");
        // Two names sent as one string could never match a worker.
        assertRejected(
                IllegalArgumentException.class,
                manager,
                WorkerGroupChange.setGroup("A", Collections.singletonList("worker-a, worker-b")),
                "Invalid worker name 'worker-a, worker-b' in worker group 'A'");
        // A name with a slash could not be addressed in a request path.
        assertRejected(
                IllegalArgumentException.class,
                manager,
                WorkerGroupChange.addWorker("A", "rack/worker-d"),
                "a worker name must not contain whitespace or '/'");
        assertRejected(
                IllegalArgumentException.class,
                manager,
                WorkerGroupChange.removeWorker("default", ""),
                "The member list of worker group 'default' contains an empty worker name");
        Assertions.assertThrows(
                IllegalArgumentException.class, () -> WorkerGroupChange.deleteGroup(""));

        // Nothing of a rejected change is applied.
        Assertions.assertEquals(SCENARIO_VERSION, manager.getDefinition().getVersion());
        Assertions.assertEquals(
                Arrays.asList("A", "B"), new ArrayList<>(manager.getGroups().keySet()));
    }

    private static void assertRejected(
            Class<? extends RuntimeException> expectedType,
            WorkerGroupManager manager,
            WorkerGroupChange change,
            String expectedMessage) {
        long versionBefore = manager.getDefinition().getVersion();
        RuntimeException error =
                Assertions.assertThrows(
                        expectedType, () -> manager.update(change, NO_JOBS, ACTIVE_MASTER));
        Assertions.assertTrue(error.getMessage().contains(expectedMessage), error.getMessage());
        Assertions.assertEquals(versionBefore, manager.getDefinition().getVersion());
    }

    @Test
    public void testChangeIsRejectedWhileDisabled() {
        InMemoryStore store = new InMemoryStore();
        WorkerGroupManager manager = new WorkerGroupManager(false, () -> store);
        manager.load();

        IllegalArgumentException disabled =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                manager.update(
                                        WorkerGroupChange.setGroup(
                                                "A", Collections.singletonList("worker-a")),
                                        NO_JOBS,
                                        ACTIVE_MASTER));
        Assertions.assertTrue(
                disabled.getMessage().contains("Worker groups are not enabled on this cluster"),
                disabled.getMessage());
        Assertions.assertEquals(0, store.writes.get());
    }

    @Test
    public void testFailedWriteKeepsTheCurrentDefinition() {
        InMemoryStore store = new InMemoryStore();
        WorkerGroupManager manager = scenarioManager(store);
        store.failWrites = true;

        Assertions.assertThrows(
                IllegalStateException.class,
                () ->
                        manager.update(
                                WorkerGroupChange.setGroup(
                                        "C", Collections.singletonList("worker-d")),
                                NO_JOBS,
                                ACTIVE_MASTER));

        // The master must keep scheduling with what a master taking over would read.
        Assertions.assertEquals(SCENARIO_VERSION, manager.getDefinition().getVersion());
        Assertions.assertFalse(manager.getGroups().containsKey("C"));
        Assertions.assertEquals(
                Collections.singleton("worker-c"), manager.getExcludedFromDefault());
    }

    /**
     * While a master takes over, the previous master can still be storing a change. If that write
     * reaches the store after the new master took the definition over, it must not replace what the
     * new master works with, and the caller of the previous master must be told.
     */
    @Test
    public void testChangeOfThePreviousMasterThatArrivesAfterTheTakeoverIsRefused()
            throws Exception {
        InMemoryStore shared = new InMemoryStore();
        MasterStore previousStore = new MasterStore(shared);
        WorkerGroupManager previousMaster = scenarioManager(previousStore);
        // The previous master accepted a change and is held up right before it stores it.
        LateChange late =
                new LateChange(
                        previousMaster,
                        previousStore,
                        WorkerGroupChange.setGroup("C", Collections.singletonList("worker-d")));

        // Another node becomes the active master in the meantime. It stores the definition as
        // the next version, which is the one the late change was made for, and changes a group.
        WorkerGroupManager newMaster = enabledManager(shared);
        long takenOverVersion = SCENARIO_VERSION + 1;
        Assertions.assertEquals(takenOverVersion, newMaster.getDefinition().getVersion());
        WorkerGroupDefinition ofNewMaster =
                newMaster.update(
                        WorkerGroupChange.addWorker("A", "worker-d"), NO_JOBS, ACTIVE_MASTER);
        Assertions.assertEquals(takenOverVersion + 1, ofNewMaster.getVersion());
        NavigableMap<Long, String> storedByNewMaster = shared.readAll();

        // Now the write of the previous master arrives.
        WorkerGroupConflictException conflict = late.arriveAndExpectConflict();
        Assertions.assertTrue(
                conflict.getMessage()
                        .contains(
                                "another version of the worker group definition was stored in "
                                        + "the meantime, as happens when another master takes "
                                        + "over. The definition is at version "
                                        + (takenOverVersion + 1)
                                        + " now."),
                conflict.getMessage());

        // Nothing that the new master stored was replaced, and the new master goes on with it.
        Assertions.assertEquals(storedByNewMaster, shared.readAll());
        Assertions.assertEquals(ofNewMaster.toJson(), shared.readAll().lastEntry().getValue());
        Assertions.assertSame(ofNewMaster, newMaster.getDefinition());
        // The previous master does not go on with a change that is not stored either.
        Assertions.assertEquals(takenOverVersion + 1, previousMaster.getDefinition().getVersion());
        Assertions.assertFalse(previousMaster.getGroups().containsKey("C"));

        // The master after them reads the groups of the new master.
        WorkerGroupManager nextMaster = enabledManager(shared);
        Assertions.assertEquals(takenOverVersion + 2, nextMaster.getDefinition().getVersion());
        Assertions.assertTrue(nextMaster.getDefinition().hasSameMembership(ofNewMaster));
        Assertions.assertFalse(nextMaster.getGroups().containsKey("C"));
    }

    /**
     * The change of the previous master can also reach the store while the new master takes the
     * definition over: after the new master read it, and before it stored its own version. The
     * change is stored then, so the new master must not go on with what it read before.
     */
    @Test
    public void testChangeStoredWhileANewMasterTakesOverStaysInEffect() {
        InMemoryStore shared = new InMemoryStore();
        WorkerGroupManager previousMaster = scenarioManager(shared);
        MasterStore newStore = new MasterStore(shared);
        AtomicReference<WorkerGroupDefinition> storedInBetween = new AtomicReference<>();
        // Runs when the new master is about to store its first version: it has read the
        // definition by then.
        newStore.beforeWrite =
                () -> {
                    if (storedInBetween.get() == null) {
                        storedInBetween.set(
                                previousMaster.update(
                                        WorkerGroupChange.setGroup(
                                                "C", Collections.singletonList("worker-d")),
                                        NO_JOBS,
                                        ACTIVE_MASTER));
                    }
                };

        WorkerGroupManager newMaster = enabledManager(newStore);

        // The previous master stored the change and told its caller so.
        Assertions.assertEquals(SCENARIO_VERSION + 1, storedInBetween.get().getVersion());
        // The new master found that version number taken, read the definition again and took
        // over the changed one.
        Assertions.assertEquals(SCENARIO_VERSION + 2, newMaster.getDefinition().getVersion());
        Assertions.assertEquals(Collections.singleton("worker-d"), newMaster.getGroups().get("C"));
        Assertions.assertEquals(SCENARIO_VERSION + 2, shared.readAll().lastKey());
        Assertions.assertEquals(
                newMaster.getDefinition().toJson(), shared.readAll().lastEntry().getValue());
    }

    /**
     * Only the newest two versions are kept, so a write of the previous master can arrive so late
     * that the version number it was made for is free again. It must not count as stored then.
     */
    @Test
    public void testChangeThatArrivesAfterItsVersionWasRemovedIsRefused() throws Exception {
        InMemoryStore shared = new InMemoryStore();
        MasterStore previousStore = new MasterStore(shared);
        WorkerGroupManager previousMaster = scenarioManager(previousStore);
        LateChange late =
                new LateChange(
                        previousMaster,
                        previousStore,
                        WorkerGroupChange.setGroup("C", Collections.singletonList("worker-d")));

        // The new master takes over and changes the groups twice. The second change removes the
        // version that the late change was made for.
        WorkerGroupManager newMaster = enabledManager(shared);
        long lateVersion = SCENARIO_VERSION + 1;
        newMaster.update(WorkerGroupChange.addWorker("A", "worker-d"), NO_JOBS, ACTIVE_MASTER);
        WorkerGroupDefinition current =
                newMaster.update(
                        WorkerGroupChange.addWorker("B", "worker-d"), NO_JOBS, ACTIVE_MASTER);
        Assertions.assertEquals(lateVersion + 2, current.getVersion());
        Assertions.assertFalse(shared.readAll().containsKey(lateVersion));

        WorkerGroupConflictException conflict = late.arriveAndExpectConflict();
        Assertions.assertTrue(
                conflict.getMessage()
                        .contains("The definition is at version " + (lateVersion + 2) + " now."),
                conflict.getMessage());
        // The late document is in the store, but below the newest one, which is the only one
        // that is used.
        Assertions.assertTrue(shared.readAll().containsKey(lateVersion));
        Assertions.assertEquals(current.toJson(), shared.readAll().lastEntry().getValue());
        Assertions.assertFalse(newMaster.getGroups().containsKey("C"));
        Assertions.assertEquals(lateVersion + 2, previousMaster.getDefinition().getVersion());
        Assertions.assertFalse(previousMaster.getGroups().containsKey("C"));

        // The next master reads the groups of the new master, and the late document goes with
        // the versions that are replaced.
        WorkerGroupManager nextMaster = enabledManager(shared);
        Assertions.assertEquals(lateVersion + 3, nextMaster.getDefinition().getVersion());
        Assertions.assertTrue(nextMaster.getDefinition().hasSameMembership(current));
        Assertions.assertEquals(
                new HashSet<>(Arrays.asList(lateVersion + 2, lateVersion + 3)),
                shared.readAll().keySet());
    }

    /**
     * Placement that is on hold must not be resumed by a master that was replaced in the meantime:
     * the stored definition would say that jobs are placed again while the new master, and the
     * administrator who looks at it, still see the groups as being recovered.
     */
    @Test
    public void testResumeOfThePreviousMasterThatArrivesAfterTheTakeoverIsRefused()
            throws Exception {
        InMemoryStore shared = new InMemoryStore();
        scenarioManager(shared);
        shared.versions.put(UNREADABLE_VERSION, UNREADABLE_DOCUMENT);
        MasterStore previousStore = new MasterStore(shared);
        WorkerGroupManager previousMaster = enabledManager(previousStore);
        previousMaster.update(WorkerGroupChange.recover(), NO_JOBS, ACTIVE_MASTER);
        LateChange lateResume =
                new LateChange(previousMaster, previousStore, WorkerGroupChange.resume());

        WorkerGroupManager newMaster = enabledManager(shared);
        Assertions.assertEquals(WorkerGroupManager.State.RECOVERING, newMaster.getState());

        WorkerGroupConflictException conflict = lateResume.arriveAndExpectConflict();
        Assertions.assertTrue(
                conflict.getMessage().contains("as happens when another master takes over"),
                conflict.getMessage());
        // Placement stays on hold, for both masters and for the one after them.
        Assertions.assertEquals(WorkerGroupManager.State.RECOVERING, newMaster.getState());
        Assertions.assertEquals(WorkerGroupManager.State.RECOVERING, previousMaster.getState());
        Assertions.assertTrue(
                shared.readAll().lastEntry().getValue().endsWith(",\"recovering\":true}"),
                shared.readAll().lastEntry().getValue());
        Assertions.assertEquals(
                WorkerGroupManager.State.RECOVERING, enabledManager(shared).getState());
    }

    /**
     * A node that knows it stopped being the active master stores nothing, whatever the change is.
     */
    @Test
    public void testNodeThatIsNotTheActiveMasterAnyMoreStoresNothing() {
        InMemoryStore store = new InMemoryStore();
        WorkerGroupManager manager = scenarioManager(store);
        BooleanSupplier notActiveAnyMore = () -> false;

        WorkerGroupConflictException refused =
                Assertions.assertThrows(
                        WorkerGroupConflictException.class,
                        () ->
                                manager.update(
                                        WorkerGroupChange.setGroup(
                                                "C", Collections.singletonList("worker-d")),
                                        NO_JOBS,
                                        notActiveAnyMore));
        Assertions.assertTrue(
                refused.getMessage().contains("This node is not the active master any more"),
                refused.getMessage());
        Assertions.assertEquals(SCENARIO_VERSION, manager.getDefinition().getVersion());
        Assertions.assertFalse(manager.getGroups().containsKey("C"));
        Assertions.assertEquals(SCENARIO_VERSION, store.readAll().lastKey());
        // The node can also be replaced while it works on the change, which can wait for job
        // submissions. So it is asked again right before the change is stored.
        AtomicInteger asked = new AtomicInteger();
        BooleanSupplier replacedMeanwhile = () -> asked.incrementAndGet() == 1;
        Assertions.assertThrows(
                WorkerGroupConflictException.class,
                () ->
                        manager.update(
                                WorkerGroupChange.setGroup(
                                        "C", Collections.singletonList("worker-d")),
                                NO_JOBS,
                                replacedMeanwhile));
        Assertions.assertEquals(2, asked.get());
        Assertions.assertFalse(manager.getGroups().containsKey("C"));
        Assertions.assertEquals(SCENARIO_VERSION, store.readAll().lastKey());
        // A change that asks for what is already there is not answered either: the groups of
        // this node are not the ones to answer with any more.
        scenarioGroups()
                .forEach(
                        (group, workers) ->
                                Assertions.assertThrows(
                                        WorkerGroupConflictException.class,
                                        () ->
                                                manager.update(
                                                        WorkerGroupChange.setGroup(group, workers),
                                                        NO_JOBS,
                                                        notActiveAnyMore)));
        // The active master answers it with the groups as they are.
        Assertions.assertSame(
                manager.getDefinition(),
                manager.update(
                        WorkerGroupChange.setGroup("A", scenarioGroups().get("A")),
                        NO_JOBS,
                        ACTIVE_MASTER));

        // The recovery and the resumption are stored the same way, so they are refused as well.
        store.versions.put(UNREADABLE_VERSION, UNREADABLE_DOCUMENT);
        WorkerGroupManager nextMaster = enabledManager(store);
        Assertions.assertThrows(
                WorkerGroupConflictException.class,
                () -> nextMaster.update(WorkerGroupChange.recover(), NO_JOBS, notActiveAnyMore));
        Assertions.assertEquals(WorkerGroupManager.State.UNREADABLE, nextMaster.getState());
        Assertions.assertEquals(UNREADABLE_VERSION, store.readAll().lastKey());

        nextMaster.update(WorkerGroupChange.recover(), NO_JOBS, ACTIVE_MASTER);
        Assertions.assertThrows(
                WorkerGroupConflictException.class,
                () -> nextMaster.update(WorkerGroupChange.resume(), NO_JOBS, notActiveAnyMore));
        Assertions.assertEquals(WorkerGroupManager.State.RECOVERING, nextMaster.getState());
        Assertions.assertEquals(UNREADABLE_VERSION + 1, store.readAll().lastKey());
    }

    /**
     * A node gives up taking the definition over if other nodes store a version each time it tries,
     * and takes it over when it is asked again.
     */
    @Test
    public void testTakeoverFailsWhileOtherNodesKeepStoringVersions() {
        InMemoryStore shared = new InMemoryStore();
        WorkerGroupManager otherMaster = scenarioManager(shared);
        MasterStore store = new MasterStore(shared);
        AtomicInteger changes = new AtomicInteger();
        store.beforeWrite =
                () ->
                        otherMaster.update(
                                WorkerGroupChange.setGroup(
                                        "C",
                                        Collections.singletonList(
                                                "worker-" + changes.incrementAndGet())),
                                NO_JOBS,
                                ACTIVE_MASTER);
        WorkerGroupManager manager = new WorkerGroupManager(true, () -> store);

        IllegalStateException failed =
                Assertions.assertThrows(IllegalStateException.class, manager::load);
        Assertions.assertTrue(
                failed.getMessage().contains("could not be taken over"), failed.getMessage());
        // Every version in the store is one of the other node.
        Assertions.assertEquals(
                otherMaster.getDefinition().toJson(), shared.readAll().lastEntry().getValue());

        store.beforeWrite = () -> {};
        manager.load();
        Assertions.assertEquals(
                otherMaster.getDefinition().getVersion() + 1, manager.getDefinition().getVersion());
        Assertions.assertTrue(
                manager.getDefinition().hasSameMembership(otherMaster.getDefinition()));
    }

    /**
     * A node that has not noticed yet that another master took over learns it from its first
     * change, which is refused. It reads the stored definition then, so the same change sent to it
     * once more is stored. The active master did not store that version. It finds it when it
     * compares the stored definition with its own, and goes on with it, like the master after it.
     */
    @Test
    public void testActiveMasterFollowsAChangeThatThePreviousMasterStoredAfterTheTakeover() {
        InMemoryStore shared = new InMemoryStore();
        WorkerGroupManager previousMaster = scenarioManager(shared);
        WorkerGroupManager newMaster = enabledManager(shared);
        long takenOverVersion = SCENARIO_VERSION + 1;
        Supplier<WorkerGroupChange> change =
                () -> WorkerGroupChange.setGroup("C", Collections.singletonList("worker-d"));

        Assertions.assertThrows(
                WorkerGroupConflictException.class,
                () -> previousMaster.update(change.get(), NO_JOBS, ACTIVE_MASTER));
        // Nothing newer is stored yet, so there is nothing to follow.
        Assertions.assertFalse(newMaster.refresh());
        WorkerGroupDefinition ofPreviousMaster =
                previousMaster.update(change.get(), NO_JOBS, ACTIVE_MASTER);
        Assertions.assertEquals(takenOverVersion + 1, ofPreviousMaster.getVersion());
        Assertions.assertEquals(takenOverVersion, newMaster.getDefinition().getVersion());
        Assertions.assertFalse(newMaster.getGroups().containsKey("C"));

        int writes = shared.writes.get();
        Assertions.assertTrue(newMaster.refresh());
        Assertions.assertEquals(takenOverVersion + 1, newMaster.getDefinition().getVersion());
        Assertions.assertTrue(newMaster.getDefinition().hasSameMembership(ofPreviousMaster));
        Assertions.assertEquals(WorkerGroupManager.State.READY, newMaster.getState());
        // Following a version stores nothing, and it is done once.
        Assertions.assertEquals(writes, shared.writes.get());
        WorkerGroupDefinition followed = newMaster.getDefinition();
        Assertions.assertFalse(newMaster.refresh());
        Assertions.assertSame(followed, newMaster.getDefinition());

        // The next change of the active master is made for the definition it follows now, and
        // the master after them reads the same groups.
        WorkerGroupDefinition next =
                newMaster.update(
                        WorkerGroupChange.addWorker("C", "worker-e"), NO_JOBS, ACTIVE_MASTER);
        Assertions.assertEquals(takenOverVersion + 2, next.getVersion());
        Assertions.assertTrue(enabledManager(shared).getDefinition().hasSameMembership(next));
    }

    /**
     * Two nodes can take the same version over at the same time, when the node that was the master
     * builds its resource manager while it is being replaced. Both store the same document under
     * the same version, so neither is told that it came second. A change that one of them stores
     * after that reaches the other one when it compares the stored definition with its own.
     */
    @Test
    public void testMastersThatTookTheSameVersionOverFollowEachOther() {
        InMemoryStore shared = new InMemoryStore();
        scenarioManager(shared);
        MasterStore storeOfFirst = new MasterStore(shared);
        AtomicReference<WorkerGroupManager> second = new AtomicReference<>();
        // Runs when the first node has read the definition and is about to store its version.
        storeOfFirst.beforeWrite =
                () -> {
                    if (second.get() == null) {
                        second.set(enabledManager(shared));
                    }
                };
        WorkerGroupManager first = enabledManager(storeOfFirst);
        long takenOverVersion = SCENARIO_VERSION + 1;
        Assertions.assertEquals(takenOverVersion, first.getDefinition().getVersion());
        Assertions.assertEquals(takenOverVersion, second.get().getDefinition().getVersion());
        Assertions.assertEquals(takenOverVersion, shared.readAll().lastKey());

        WorkerGroupDefinition changed =
                first.update(
                        WorkerGroupChange.setGroup("C", Collections.singletonList("worker-d")),
                        NO_JOBS,
                        ACTIVE_MASTER);
        Assertions.assertEquals(takenOverVersion + 1, changed.getVersion());
        Assertions.assertFalse(second.get().getGroups().containsKey("C"));

        Assertions.assertTrue(second.get().refresh());
        Assertions.assertEquals(takenOverVersion + 1, second.get().getDefinition().getVersion());
        Assertions.assertTrue(second.get().getDefinition().hasSameMembership(changed));
        // The node whose version it is has nothing to follow.
        Assertions.assertFalse(first.refresh());
        Assertions.assertSame(changed, first.getDefinition());
    }

    /**
     * A call to the cluster state can fail although it took effect. Here the version is stored and
     * reading it back fails, so the change is answered with an error and the manager keeps the
     * definition it had. The stored version is what the next master reads, so the manager goes on
     * with it once it has compared the two.
     */
    @Test
    public void testManagerCatchesUpWithAVersionStoredByACallThatFailed() {
        InMemoryStore shared = new InMemoryStore();
        AtomicBoolean failReadAfterWrite = new AtomicBoolean();
        AtomicBoolean failNextRead = new AtomicBoolean();
        WorkerGroupStateStore store =
                new WorkerGroupStateStore() {
                    @Override
                    public NavigableMap<Long, String> readAll() {
                        if (failNextRead.compareAndSet(true, false)) {
                            throw new IllegalStateException("store is not reachable");
                        }
                        return shared.readAll();
                    }

                    @Override
                    public boolean writeIfAbsent(long version, String newDefinition) {
                        boolean stored = shared.writeIfAbsent(version, newDefinition);
                        failNextRead.set(failReadAfterWrite.get());
                        return stored;
                    }

                    @Override
                    public void removeVersionsBelow(long version) {
                        shared.removeVersionsBelow(version);
                    }
                };
        WorkerGroupManager manager = scenarioManager(store);
        Supplier<WorkerGroupChange> change =
                () -> WorkerGroupChange.setGroup("C", Collections.singletonList("worker-d"));

        failReadAfterWrite.set(true);
        IllegalStateException failed =
                Assertions.assertThrows(
                        IllegalStateException.class,
                        () -> manager.update(change.get(), NO_JOBS, ACTIVE_MASTER));
        failReadAfterWrite.set(false);
        Assertions.assertEquals("store is not reachable", failed.getMessage());
        Assertions.assertEquals(SCENARIO_VERSION + 1, shared.readAll().lastKey());
        Assertions.assertEquals(SCENARIO_VERSION, manager.getDefinition().getVersion());
        Assertions.assertFalse(manager.getGroups().containsKey("C"));

        Assertions.assertTrue(manager.refresh());
        Assertions.assertEquals(SCENARIO_VERSION + 1, manager.getDefinition().getVersion());
        Assertions.assertEquals(Collections.singleton("worker-d"), manager.getGroups().get("C"));
        // The administrator who got the error sends the change again: it is there already.
        int writes = shared.writes.get();
        Assertions.assertEquals(
                SCENARIO_VERSION + 1,
                manager.update(change.get(), NO_JOBS, ACTIVE_MASTER).getVersion());
        Assertions.assertEquals(writes, shared.writes.get());
    }

    /**
     * There is nothing to follow while this master holds the newest version, which is nearly
     * always. A cluster state that holds less than the master, or nothing, is not a newer decision
     * of another node either: the master keeps its definition.
     */
    @Test
    public void testRefreshKeepsTheDefinitionUnlessANewerVersionIsStored() {
        InMemoryStore store = new InMemoryStore();
        WorkerGroupManager manager = scenarioManager(store);
        WorkerGroupDefinition inUse = manager.getDefinition();
        int writes = store.writes.get();

        Assertions.assertFalse(manager.refresh());
        store.versions.remove(SCENARIO_VERSION);
        Assertions.assertFalse(manager.refresh());
        store.versions.clear();
        Assertions.assertFalse(manager.refresh());

        Assertions.assertSame(inUse, manager.getDefinition());
        Assertions.assertEquals(WorkerGroupManager.State.READY, manager.getState());
        Assertions.assertEquals(writes, store.writes.get());
        Assertions.assertTrue(store.versions.isEmpty());
        // Disabled worker groups have no stored definition to look at.
        Assertions.assertFalse(WorkerGroupManager.DISABLED.refresh());
    }

    /**
     * The state follows the stored definition as well. A master that could not read the newest
     * document stored nothing when it took over, so a node that has not noticed yet that it was
     * replaced can still recover the groups and resume placement. The active master goes through
     * the same states when it compares the stored definition with its own, and it stops placing
     * jobs when a newer document that cannot be read shows up.
     */
    @Test
    public void testRefreshFollowsTheStateOfTheStoredDefinition() {
        InMemoryStore shared = new InMemoryStore();
        scenarioManager(shared);
        shared.versions.put(UNREADABLE_VERSION, UNREADABLE_DOCUMENT);
        WorkerGroupManager previousMaster = enabledManager(shared);
        WorkerGroupManager activeMaster = enabledManager(shared);
        Assertions.assertEquals(WorkerGroupManager.State.UNREADABLE, activeMaster.getState());
        Assertions.assertFalse(activeMaster.refresh());

        WorkerGroupDefinition recovered =
                previousMaster.update(WorkerGroupChange.recover(), NO_JOBS, ACTIVE_MASTER);
        Assertions.assertTrue(activeMaster.refresh());
        Assertions.assertEquals(WorkerGroupManager.State.RECOVERING, activeMaster.getState());
        Assertions.assertEquals(UNREADABLE_VERSION + 1, activeMaster.getDefinition().getVersion());
        Assertions.assertTrue(activeMaster.getDefinition().hasSameMembership(recovered));
        Assertions.assertEquals(
                UNREADABLE_DOCUMENT, activeMaster.getStatus().getUnreadableDocument());
        Assertions.assertNotNull(activeMaster.getStatus().getPlacementHoldReason());

        previousMaster.update(WorkerGroupChange.resume(), NO_JOBS, ACTIVE_MASTER);
        Assertions.assertTrue(activeMaster.refresh());
        Assertions.assertEquals(WorkerGroupManager.State.READY, activeMaster.getState());
        Assertions.assertEquals(UNREADABLE_VERSION + 2, activeMaster.getDefinition().getVersion());
        Assertions.assertNull(activeMaster.getStatus().getUnreadableDocument());
        Assertions.assertNull(activeMaster.getStatus().getPlacementHoldReason());

        // A newer document that cannot be read puts placement on hold again.
        long newerVersion = UNREADABLE_VERSION + 3;
        shared.versions.put(
                newerVersion,
                "{\"version\":"
                        + newerVersion
                        + ",\"groups\":{\"bad name\":[\"worker-a\"]},\"excludedFromDefault\":[]}");
        Assertions.assertTrue(activeMaster.refresh());
        Assertions.assertEquals(WorkerGroupManager.State.UNREADABLE, activeMaster.getState());
        Assertions.assertEquals(
                Long.valueOf(newerVersion), activeMaster.getStatus().getUnreadableVersion());
        Assertions.assertNotNull(activeMaster.getStatus().getPlacementHoldReason());
        Assertions.assertFalse(activeMaster.refresh());
    }

    /**
     * A master that cannot read the newest stored definition must not fall back to an older one or
     * to none: both would let jobs use workers that the lost definition keeps for other jobs.
     */
    @Test
    public void testUnreadableStoredDefinitionStopsPlacementAndChanges() throws Exception {
        InMemoryStore store = new InMemoryStore();
        scenarioManager(store);
        store.versions.put(UNREADABLE_VERSION, UNREADABLE_DOCUMENT);
        Set<Long> storedVersions = store.readAll().keySet();
        int writes = store.writes.get();
        WorkerProfile a = worker(5801, "worker-a");
        WorkerProfile b = worker(5802, "worker-b");
        WorkerProfile c = worker(5803, "worker-c");
        List<WorkerProfile> workers = Arrays.asList(a, b, c);

        WorkerGroupManager nextMaster = enabledManager(store);
        WorkerGroupManager.Status status = nextMaster.getStatus();
        Assertions.assertEquals(WorkerGroupManager.State.UNREADABLE, status.getState());
        Assertions.assertEquals(UNREADABLE_VERSION, status.getDefinition().getVersion());
        Assertions.assertEquals(Long.valueOf(UNREADABLE_VERSION), status.getUnreadableVersion());
        Assertions.assertEquals(UNREADABLE_DOCUMENT, status.getUnreadableDocument());
        Assertions.assertTrue(nextMaster.getGroups().isEmpty());

        // No worker is a candidate, not for the built-in group either: worker c must not be opened
        // to jobs that name no group only because its exclusion cannot be read.
        for (String group : Arrays.asList(null, "default", "A", "B")) {
            Assertions.assertTrue(
                    nextMaster.filterMembers(group, workers, () -> joinOrder(a, b, c)).isEmpty(),
                    "group " + group);
            Assertions.assertFalse(nextMaster.isMember(group, "worker-a"), "group " + group);
        }
        Assertions.assertTrue(nextMaster.groupsOf("worker-a").isEmpty());

        // A new job is rejected with what has to be done, whatever group it names. It is not
        // left waiting on a cluster where jobs wait for slots either: its group cannot be checked.
        for (Map<String, Object> envOptions :
                Arrays.<Map<String, Object>>asList(
                        Collections.emptyMap(),
                        Collections.singletonMap(EnvCommonOptions.WORKER_GROUP.key(), "A"))) {
            for (boolean jobsWaitForSlots : new boolean[] {false, true}) {
                JobException rejected =
                        Assertions.assertThrows(
                                JobException.class,
                                () -> nextMaster.checkJobWorkerGroup(envOptions, jobsWaitForSlots));
                Assertions.assertTrue(
                        rejected.getMessage()
                                .contains(
                                        "The stored worker group definition, version "
                                                + UNREADABLE_VERSION
                                                + ", cannot be read, so no job is placed until an "
                                                + "administrator recovers the worker groups with "
                                                + "POST /recover-worker-groups and resumes "
                                                + "placement with POST /resume-worker-groups."),
                        rejected.getMessage());
            }
        }

        // The groups cannot be changed, and placement cannot be resumed before a recovery.
        for (WorkerGroupChange change :
                Arrays.asList(
                        WorkerGroupChange.setGroup("C", Collections.singletonList("worker-d")),
                        WorkerGroupChange.deleteGroup("A"),
                        WorkerGroupChange.addWorker("A", "worker-d"),
                        WorkerGroupChange.addWorker("default", "worker-c"),
                        WorkerGroupChange.removeWorker("A", "worker-a"),
                        WorkerGroupChange.resume())) {
            WorkerGroupConflictException refused =
                    Assertions.assertThrows(
                            WorkerGroupConflictException.class,
                            () -> nextMaster.update(change, NO_JOBS, ACTIVE_MASTER),
                            String.valueOf(change));
            Assertions.assertTrue(
                    refused.getMessage()
                            .contains("version " + UNREADABLE_VERSION + ", cannot be read"),
                    refused.getMessage());
            Assertions.assertTrue(
                    refused.getMessage().contains("POST /recover-worker-groups"),
                    refused.getMessage());
        }

        // A recovery that cannot be stored changes nothing either.
        store.failWrites = true;
        Assertions.assertThrows(
                IllegalStateException.class,
                () -> nextMaster.update(WorkerGroupChange.recover(), NO_JOBS, ACTIVE_MASTER));
        store.failWrites = false;

        // Nothing was written, removed or lowered: the predecessor is still there. The master
        // did not store a version when it took over either, on top of a document nobody can read.
        Assertions.assertEquals(WorkerGroupManager.State.UNREADABLE, nextMaster.getState());
        Assertions.assertEquals(storedVersions, store.readAll().keySet());
        Assertions.assertEquals(UNREADABLE_DOCUMENT, store.readAll().get(UNREADABLE_VERSION));
        Assertions.assertEquals(writes, store.writes.get());
    }

    @Test
    public void testDocumentThatDoesNotDescribeAValidDefinitionIsUnreadable() {
        String version = "{\"version\":" + UNREADABLE_VERSION;
        String groupA = ",\"groups\":{\"A\":[\"worker-a\"]}";
        String noGroup = ",\"groups\":{}";
        String nobodyExcluded = ",\"excludedFromDefault\":[]";
        for (String document :
                Arrays.asList(
                        version + ",\"groups\":{\"A\":[\"worker-a\"]",
                        "[]",
                        version + ",\"groups\":{\"default\":[\"worker-a\"]}" + nobodyExcluded + "}",
                        version + ",\"groups\":{\"A\":[\"worker a\"]}" + nobodyExcluded + "}",
                        version + noGroup + ",\"excludedFromDefault\":[\"\"]}",
                        // Readable, but it is not the version it is stored under.
                        "{\"version\":" + SCENARIO_VERSION + groupA + nobodyExcluded + "}",
                        "{}",
                        // A field is missing or holds something else than a definition stores
                        // there. Read as "none", each of these documents would be a definition
                        // with fewer groups, members or excluded workers than the stored one, or
                        // one that is not being recovered.
                        version + groupA + "}",
                        version + groupA + ",\"excludedFromDefault\":{\"worker-c\":true}}",
                        version + groupA + ",\"excludedFromDefault\":\"worker-c\"}",
                        version + groupA + ",\"excludedFromDefault\":null}",
                        version + ",\"excludedFromDefault\":[\"worker-c\"]}",
                        version + ",\"groups\":[\"A\"]" + nobodyExcluded + "}",
                        version + ",\"groups\":{\"A\":\"worker-a\"}" + nobodyExcluded + "}",
                        version + ",\"groups\":{\"A\":{\"worker-a\":true}}" + nobodyExcluded + "}",
                        version + ",\"groups\":{\"A\":[7]}" + nobodyExcluded + "}",
                        version + ",\"groups\":{\"A\":[null]}" + nobodyExcluded + "}",
                        "{\"version\":\""
                                + UNREADABLE_VERSION
                                + "\""
                                + groupA
                                + nobodyExcluded
                                + "}",
                        version + ".5" + groupA + nobodyExcluded + "}",
                        version + groupA + nobodyExcluded + ",\"recovering\":\"true\"}",
                        version + groupA + nobodyExcluded + ",\"recovering\":1}")) {
            InMemoryStore store = new InMemoryStore();
            scenarioManager(store);
            store.versions.put(UNREADABLE_VERSION, document);
            NavigableMap<Long, String> storedBefore = store.readAll();

            WorkerGroupManager.Status status = enabledManager(store).getStatus();
            Assertions.assertEquals(
                    WorkerGroupManager.State.UNREADABLE, status.getState(), document);
            Assertions.assertEquals(document, status.getUnreadableDocument());
            // The master that took over stored no version on top of it and removed none.
            Assertions.assertEquals(storedBefore, store.readAll(), document);
        }

        // The reason names the field and what is stored there.
        IllegalArgumentException wrongType =
                Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                WorkerGroupDefinition.fromJson(
                                        version
                                                + groupA
                                                + ",\"excludedFromDefault\":{\"worker-c\":true}}"));
        Assertions.assertEquals(
                "The member list of 'excludedFromDefault' must be an array of worker names, but "
                        + "it is an object.",
                wrongType.getMessage());
    }

    /**
     * A recovery puts the newest definition that can be read back in place, but that definition is
     * older than the one that was lost. It may still list a worker that the lost change removed, so
     * jobs are only placed with it after an administrator has looked at it and resumed placement.
     */
    @Test
    public void testRecoveredDefinitionIsOnlyUsedAfterPlacementIsResumed() throws Exception {
        InMemoryStore store = new InMemoryStore();
        scenarioManager(store);
        store.versions.put(UNREADABLE_VERSION, UNREADABLE_DOCUMENT);
        WorkerProfile a = worker(5801, "worker-a");
        WorkerProfile b = worker(5802, "worker-b");
        WorkerProfile c = worker(5803, "worker-c");
        List<WorkerProfile> workers = Arrays.asList(a, b, c);
        WorkerGroupManager manager = enabledManager(store);

        WorkerGroupDefinition recovered =
                manager.update(WorkerGroupChange.recover(), NO_JOBS, ACTIVE_MASTER);

        // The groups of the scenario are back under the version after the one that cannot be
        // read: the version did not go down and nothing was removed.
        long recoveredVersion = UNREADABLE_VERSION + 1;
        Assertions.assertEquals(recoveredVersion, recovered.getVersion());
        Assertions.assertTrue(recovered.isRecovering());
        Assertions.assertEquals(
                new LinkedHashSet<>(Arrays.asList("worker-a", "worker-b")),
                recovered.getGroups().get("A"));
        Assertions.assertEquals(
                Collections.singleton("worker-c"), recovered.getExcludedFromDefault());
        Assertions.assertEquals(
                LongStream.rangeClosed(SCENARIO_VERSION - 1, recoveredVersion)
                        .boxed()
                        .collect(Collectors.toSet()),
                store.readAll().keySet());
        Assertions.assertTrue(
                store.readAll().get(recoveredVersion).endsWith(",\"recovering\":true}"),
                store.readAll().get(recoveredVersion));
        WorkerGroupManager.Status recovering = manager.getStatus();
        Assertions.assertEquals(WorkerGroupManager.State.RECOVERING, recovering.getState());
        Assertions.assertEquals(
                Long.valueOf(UNREADABLE_VERSION), recovering.getUnreadableVersion());
        Assertions.assertEquals(UNREADABLE_DOCUMENT, recovering.getUnreadableDocument());

        // Still no worker is a candidate.
        Assertions.assertTrue(
                manager.filterMembers("A", workers, () -> joinOrder(a, b, c)).isEmpty());
        Assertions.assertTrue(
                manager.filterMembers(null, workers, () -> joinOrder(a, b, c)).isEmpty());
        Assertions.assertTrue(manager.groupsOf("worker-a").isEmpty());
        // A job that would fail without a slot is rejected with what has to be done.
        JobException rejected =
                Assertions.assertThrows(
                        JobException.class,
                        () -> manager.checkJobWorkerGroup(Collections.emptyMap(), false));
        Assertions.assertTrue(
                rejected.getMessage()
                        .contains(
                                "The worker groups are being recovered at version "
                                        + recoveredVersion
                                        + ", so no job is placed until an administrator resumes "
                                        + "placement with "
                                        + "POST /resume-worker-groups."),
                rejected.getMessage());
        // Where jobs wait for slots, the job is accepted and waits until placement is resumed.
        // Its group is checked against the groups that were recovered.
        manager.checkJobWorkerGroup(Collections.emptyMap(), true);
        manager.checkJobWorkerGroup(
                Collections.singletonMap(EnvCommonOptions.WORKER_GROUP.key(), "A"), true);
        JobException unknownGroup =
                Assertions.assertThrows(
                        JobException.class,
                        () ->
                                manager.checkJobWorkerGroup(
                                        Collections.singletonMap(
                                                EnvCommonOptions.WORKER_GROUP.key(), "C"),
                                        true));
        Assertions.assertTrue(
                unknownGroup.getMessage().contains("but this worker group is not defined"),
                unknownGroup.getMessage());
        WorkerGroupConflictException again =
                Assertions.assertThrows(
                        WorkerGroupConflictException.class,
                        () -> manager.update(WorkerGroupChange.recover(), NO_JOBS, ACTIVE_MASTER));
        Assertions.assertTrue(
                again.getMessage()
                        .contains("already being recovered at version " + recoveredVersion),
                again.getMessage());

        // A master that takes over in the middle of the recovery keeps placement on hold: the
        // version it stores when it takes the definition over is still marked as recovering.
        WorkerGroupManager nextMaster = enabledManager(store);
        long takenOverVersion = recoveredVersion + 1;
        Assertions.assertEquals(WorkerGroupManager.State.RECOVERING, nextMaster.getState());
        Assertions.assertEquals(takenOverVersion, nextMaster.getDefinition().getVersion());
        Assertions.assertTrue(
                store.readAll().get(takenOverVersion).endsWith(",\"recovering\":true}"),
                store.readAll().get(takenOverVersion));
        Assertions.assertEquals(
                UNREADABLE_DOCUMENT, nextMaster.getStatus().getUnreadableDocument());
        Assertions.assertTrue(
                nextMaster.filterMembers("A", workers, () -> joinOrder(a, b, c)).isEmpty());

        // The administrator repeats the change that was lost. The groups can be changed as usual,
        // and every stored version stays until placement is resumed.
        WorkerGroupDefinition repeated =
                nextMaster.update(
                        WorkerGroupChange.removeWorker("A", "worker-b"), NO_JOBS, ACTIVE_MASTER);
        Assertions.assertEquals(takenOverVersion + 1, repeated.getVersion());
        Assertions.assertTrue(repeated.isRecovering());
        Assertions.assertEquals(WorkerGroupManager.State.RECOVERING, nextMaster.getState());
        Assertions.assertEquals(
                LongStream.rangeClosed(SCENARIO_VERSION - 1, takenOverVersion + 1)
                        .boxed()
                        .collect(Collectors.toSet()),
                store.readAll().keySet());
        Assertions.assertTrue(
                nextMaster.filterMembers("A", workers, () -> joinOrder(a, b, c)).isEmpty());

        // Placement is resumed for the version the administrator looked at.
        WorkerGroupConflictException outdated =
                Assertions.assertThrows(
                        WorkerGroupConflictException.class,
                        () ->
                                nextMaster.update(
                                        WorkerGroupChange.resume().basedOn(takenOverVersion),
                                        NO_JOBS,
                                        ACTIVE_MASTER));
        Assertions.assertTrue(
                outdated.getMessage()
                        .contains(
                                "is at version "
                                        + (takenOverVersion + 1)
                                        + ", but the request is based on version "
                                        + takenOverVersion),
                outdated.getMessage());
        WorkerGroupDefinition resumed =
                nextMaster.update(
                        WorkerGroupChange.resume().basedOn(takenOverVersion + 1),
                        NO_JOBS,
                        ACTIVE_MASTER);
        long resumedVersion = takenOverVersion + 2;
        Assertions.assertEquals(resumedVersion, resumed.getVersion());
        Assertions.assertFalse(resumed.isRecovering());
        Assertions.assertEquals(WorkerGroupManager.State.READY, nextMaster.getState());
        Assertions.assertNull(nextMaster.getStatus().getUnreadableDocument());
        Assertions.assertFalse(
                store.readAll().get(resumedVersion).contains("recovering"),
                store.readAll().get(resumedVersion));
        // The document that could not be read is removed with the other versions that are replaced.
        Assertions.assertEquals(
                new HashSet<>(Arrays.asList(resumedVersion - 1, resumedVersion)),
                store.readAll().keySet());

        // Jobs are placed with the groups as they were checked: worker b left group A, and worker
        // c is still kept out of the built-in group.
        Assertions.assertEquals(
                Collections.singletonList("worker-a"),
                names(nextMaster.filterMembers("A", workers, () -> joinOrder(a, b, c))));
        Assertions.assertEquals(
                Arrays.asList("worker-a", "worker-b"),
                names(nextMaster.filterMembers(null, workers, () -> joinOrder(a, b, c))));
        nextMaster.checkJobWorkerGroup(
                Collections.singletonMap(EnvCommonOptions.WORKER_GROUP.key(), "A"), false);

        // There is nothing left to recover or to resume, here and on a master that takes over.
        WorkerGroupManager lastMaster = enabledManager(store);
        Assertions.assertEquals(WorkerGroupManager.State.READY, lastMaster.getState());
        Assertions.assertEquals(resumedVersion + 1, lastMaster.getDefinition().getVersion());
        for (WorkerGroupChange change :
                Arrays.asList(WorkerGroupChange.recover(), WorkerGroupChange.resume())) {
            WorkerGroupConflictException nothingToDo =
                    Assertions.assertThrows(
                            WorkerGroupConflictException.class,
                            () -> lastMaster.update(change, NO_JOBS, ACTIVE_MASTER));
            Assertions.assertTrue(
                    nothingToDo.getMessage().contains("so there is nothing to"),
                    nothingToDo.getMessage());
        }
        Assertions.assertEquals(resumedVersion + 1, lastMaster.getDefinition().getVersion());
    }

    @Test
    public void testRecoveryUsesTheNewestVersionThatCanBeReadOrStartsWithNoGroup()
            throws Exception {
        WorkerProfile a = worker(5801, "worker-a");

        // Versions 2 and 3 cannot be read, so the recovery goes back to version 1.
        InMemoryStore store = new InMemoryStore();
        store.versions.put(
                1L, "{\"version\":1,\"groups\":{\"A\":[\"worker-a\"]},\"excludedFromDefault\":[]}");
        store.versions.put(
                2L, "{\"version\":2,\"groups\":{\"A\":[\"worker a\"]},\"excludedFromDefault\":[]}");
        store.versions.put(3L, "not a document");
        WorkerGroupManager manager = enabledManager(store);
        Assertions.assertEquals(WorkerGroupManager.State.UNREADABLE, manager.getState());

        WorkerGroupDefinition recovered =
                manager.update(WorkerGroupChange.recover(), NO_JOBS, ACTIVE_MASTER);
        Assertions.assertEquals(4, recovered.getVersion());
        Assertions.assertEquals(Collections.singleton("worker-a"), recovered.getGroups().get("A"));
        Assertions.assertEquals(Long.valueOf(3), manager.getStatus().getUnreadableVersion());

        // No stored version can be read: the recovery starts without a group. That is not used
        // either, or every worker would be open to every job, until placement is resumed.
        InMemoryStore unreadableOnly = new InMemoryStore();
        unreadableOnly.versions.put(8L, "not a document");
        WorkerGroupManager emptyManager = enabledManager(unreadableOnly);

        WorkerGroupDefinition empty =
                emptyManager.update(WorkerGroupChange.recover(), NO_JOBS, ACTIVE_MASTER);
        Assertions.assertEquals(9, empty.getVersion());
        Assertions.assertTrue(empty.getGroups().isEmpty());
        Assertions.assertTrue(
                emptyManager
                        .filterMembers(null, Collections.singletonList(a), () -> joinOrder(a))
                        .isEmpty());
        emptyManager.update(
                WorkerGroupChange.setGroup("A", Collections.singletonList("worker-a")),
                NO_JOBS,
                ACTIVE_MASTER);
        emptyManager.update(
                WorkerGroupChange.removeWorker("default", "worker-a"), NO_JOBS, ACTIVE_MASTER);
        Assertions.assertEquals(
                12,
                emptyManager
                        .update(WorkerGroupChange.resume(), NO_JOBS, ACTIVE_MASTER)
                        .getVersion());
        Assertions.assertTrue(
                emptyManager
                        .filterMembers(null, Collections.singletonList(a), () -> joinOrder(a))
                        .isEmpty());
        Assertions.assertEquals(
                Collections.singletonList("worker-a"),
                names(
                        emptyManager.filterMembers(
                                "A", Collections.singletonList(a), () -> joinOrder(a))));
    }

    @Test
    public void testStoredDefinitionSurvivesUnknownFields() {
        WorkerGroupDefinition definition =
                WorkerGroupDefinition.of(
                        7, scenarioGroups(), Collections.singletonList("worker-c"));
        Assertions.assertEquals(
                "{\"version\":7,\"groups\":{\"A\":[\"worker-a\",\"worker-b\"],"
                        + "\"B\":[\"worker-b\",\"worker-c\"]},"
                        + "\"excludedFromDefault\":[\"worker-c\"]}",
                definition.toJson());

        // A node of an older version must be able to read a document written by a newer one.
        WorkerGroupDefinition read =
                WorkerGroupDefinition.fromJson(
                        "{\"version\":7,\"addedLater\":{\"x\":1},"
                                + "\"groups\":{\"A\":[\"worker-a\",\"worker-b\"],"
                                + "\"B\":[\"worker-b\",\"worker-c\"]},"
                                + "\"excludedFromDefault\":[\"worker-c\"]}");
        Assertions.assertEquals(7, read.getVersion());
        Assertions.assertTrue(read.hasSameMembership(definition));
        Assertions.assertEquals(
                Arrays.asList("A", "B"), new ArrayList<>(read.getGroups().keySet()));

        // When such a node takes the definition over, it stores the document again with only
        // the version number changed, so what the newer node wrote is still there.
        InMemoryStore store = new InMemoryStore();
        store.versions.put(
                7L,
                "{\"version\":7,\"addedLater\":{\"x\":1},"
                        + "\"groups\":{\"A\":[\"worker-a\",\"worker-b\"]},"
                        + "\"excludedFromDefault\":[\"worker-c\"]}");
        WorkerGroupManager olderNode = enabledManager(store);
        Assertions.assertEquals(8, olderNode.getDefinition().getVersion());
        Assertions.assertEquals(
                "{\"version\":8,\"addedLater\":{\"x\":1},"
                        + "\"groups\":{\"A\":[\"worker-a\",\"worker-b\"]},"
                        + "\"excludedFromDefault\":[\"worker-c\"]}",
                store.readAll().get(8L));
    }

    /**
     * A submission checks its group long before it registers its job: in between it prepares the
     * job. The group must not be deleted in that time, and nothing may wait for the preparation.
     */
    @Test
    public void testGroupOfAJobThatIsBeingSubmittedCannotBeDeleted() throws Exception {
        WorkerGroupManager manager = scenarioManager();
        Map<String, Object> jobOfGroupA =
                Collections.singletonMap(EnvCommonOptions.WORKER_GROUP.key(), "A");

        // The submission of job 42 checked that group A exists and has not registered the job.
        try (WorkerGroupManager.JobAdmission ignored = manager.admitJob(42L, jobOfGroupA, false)) {
            // The calls are made on another thread: this one is the thread that submits, and a
            // call that waited for the submission would never come back to it.
            WorkerGroupConflictException inUse =
                    Assertions.assertThrows(
                            WorkerGroupConflictException.class,
                            () ->
                                    onAnotherThread(
                                            () ->
                                                    manager.update(
                                                            WorkerGroupChange.deleteGroup("A"),
                                                            NO_JOBS,
                                                            ACTIVE_MASTER)));
            Assertions.assertTrue(
                    inUse.getMessage()
                            .contains(
                                    "Worker group 'A' is used by jobs [42] that are being "
                                            + "submitted and cannot be deleted"),
                    inUse.getMessage());
            Assertions.assertEquals(SCENARIO_VERSION, manager.getDefinition().getVersion());
            Assertions.assertTrue(manager.getGroups().containsKey("A"));

            // Everything else goes on while the job is prepared: a change of the members of its
            // group, the deletion of another group and another submission.
            Assertions.assertEquals(
                    SCENARIO_VERSION + 1,
                    onAnotherThread(
                                    () ->
                                            manager.update(
                                                    WorkerGroupChange.addWorker("A", "worker-d"),
                                                    NO_JOBS,
                                                    ACTIVE_MASTER))
                            .getVersion());
            Assertions.assertEquals(
                    SCENARIO_VERSION + 2,
                    onAnotherThread(
                                    () ->
                                            manager.update(
                                                    WorkerGroupChange.deleteGroup("B"),
                                                    NO_JOBS,
                                                    ACTIVE_MASTER))
                            .getVersion());
            onAnotherThread(() -> manager.admitJob(43L, jobOfGroupA, false)).close();
            // A job of the group that was deleted meanwhile is rejected when it is submitted.
            JobException deleted =
                    Assertions.assertThrows(
                            JobException.class,
                            () ->
                                    onAnotherThread(
                                            () ->
                                                    manager.admitJob(
                                                            44L,
                                                            Collections.singletonMap(
                                                                    EnvCommonOptions.WORKER_GROUP
                                                                            .key(),
                                                                    "B"),
                                                            false)));
            Assertions.assertTrue(
                    deleted.getMessage().contains("this worker group is not defined"),
                    deleted.getMessage());
        }

        // The submission ended without a registered job, so nothing uses the group any more.
        Assertions.assertEquals(
                SCENARIO_VERSION + 3,
                manager.update(WorkerGroupChange.deleteGroup("A"), NO_JOBS, ACTIVE_MASTER)
                        .getVersion());
        Assertions.assertFalse(manager.getGroups().containsKey("A"));
    }

    /**
     * A submission registers its job first and drops its note after that, and it shares no lock
     * with a deletion for this. A deletion that looks at the registered jobs right before the job
     * is registered must still have seen the note. The deletion is called on another thread, so
     * that it fails this test instead of blocking it if it ever waits for the submission.
     */
    @Test
    public void testGroupCannotBeDeletedWhileItsJobIsBeingRegistered() {
        WorkerGroupManager manager = scenarioManager();
        WorkerGroupManager.JobAdmission admission =
                manager.admitJob(
                        42L,
                        Collections.singletonMap(EnvCommonOptions.WORKER_GROUP.key(), "A"),
                        false);
        // The job is registered and its note is dropped right after the deletion read the
        // registered jobs, which did not contain the job yet.
        Supplier<Map<String, ? extends Collection<Long>>> registeredRightAfterTheRead =
                () -> {
                    admission.close();
                    return Collections.emptyMap();
                };

        WorkerGroupConflictException inUse =
                Assertions.assertThrows(
                        WorkerGroupConflictException.class,
                        () ->
                                onAnotherThread(
                                        () ->
                                                manager.update(
                                                        WorkerGroupChange.deleteGroup("A"),
                                                        registeredRightAfterTheRead,
                                                        ACTIVE_MASTER)));
        Assertions.assertTrue(
                inUse.getMessage()
                        .contains("Worker group 'A' is used by jobs [42] that are being submitted"),
                inUse.getMessage());
        Assertions.assertEquals(SCENARIO_VERSION, manager.getDefinition().getVersion());
        Assertions.assertTrue(manager.getGroups().containsKey("A"));

        // From then on the deletion finds the job among the registered ones.
        WorkerGroupConflictException registered =
                Assertions.assertThrows(
                        WorkerGroupConflictException.class,
                        () ->
                                onAnotherThread(
                                        () ->
                                                manager.update(
                                                        WorkerGroupChange.deleteGroup("A"),
                                                        () ->
                                                                Collections.singletonMap(
                                                                        "A",
                                                                        Collections.singletonList(
                                                                                42L)),
                                                        ACTIVE_MASTER)));
        Assertions.assertTrue(
                registered
                        .getMessage()
                        .contains("Worker group 'A' is used by running or pending jobs [42]"),
                registered.getMessage());
    }

    @Test
    public void testDisabledManagerNotesNoJob() {
        // The shared disabled manager must not make submissions of different clusters contend,
        // so it notes nothing and hands out one admission that does nothing.
        try (WorkerGroupManager.JobAdmission first =
                        WorkerGroupManager.DISABLED.admitJob(1L, Collections.emptyMap(), false);
                WorkerGroupManager.JobAdmission second =
                        WorkerGroupManager.DISABLED.admitJob(2L, Collections.emptyMap(), false)) {
            Assertions.assertSame(first, second);
        }
        // It still rejects a job that names a group.
        JobException disabled =
                Assertions.assertThrows(
                        JobException.class,
                        () ->
                                WorkerGroupManager.DISABLED.admitJob(
                                        3L,
                                        Collections.singletonMap(
                                                EnvCommonOptions.WORKER_GROUP.key(), "A"),
                                        false));
        Assertions.assertTrue(
                disabled.getMessage().contains("worker groups are not enabled on this cluster"),
                disabled.getMessage());
    }

    /**
     * Runs a call on another thread and returns what it returned, or throws what it threw. A call
     * that does not come back fails the test instead of blocking it.
     */
    private static <T> T onAnotherThread(Callable<T> call) throws Exception {
        FutureTask<T> result = new FutureTask<>(call);
        Thread thread = new Thread(result, "worker-group-test-call");
        thread.setDaemon(true);
        thread.start();
        try {
            return result.get(10, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof Exception) {
                throw (Exception) e.getCause();
            }
            throw e;
        } catch (TimeoutException e) {
            throw new AssertionError(
                    "The call did not come back within 10 seconds, so it waited for something.", e);
        }
    }
}
