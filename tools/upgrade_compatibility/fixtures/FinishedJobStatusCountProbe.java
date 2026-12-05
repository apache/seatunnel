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

import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.server.master.JobHistoryService.JobState;
import org.apache.seatunnel.engine.store.hazelcast.HazelcastFinishedJobStateStore;

import com.hazelcast.client.HazelcastClient;
import com.hazelcast.client.config.YamlClientConfigBuilder;
import com.hazelcast.cluster.Member;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;

import java.util.Map;
import java.util.Set;
import java.util.UUID;

/** Runs the current history query against partitions owned by the released master. */
public final class FinishedJobStatusCountProbe {
    public static void main(String[] args) throws Exception {
        HazelcastInstance client =
                HazelcastClient.newHazelcastClient(new YamlClientConfigBuilder(args[0]).build());
        try {
            int port = Integer.parseInt(args[1]);
            Member release = client.getCluster().getMembers().stream()
                    .filter(member -> member.getAddress().getPort() == port && !member.isLiteMember())
                    .findFirst()
                    .orElseThrow(() -> new AssertionError("Missing released data member on " + port));
            IMap<Long, JobState> records = client.getMap("status-count-probe-" + UUID.randomUUID());
            try {
                verify(client, release, records);
            } finally {
                records.destroy();
            }
        } finally {
            client.shutdown();
        }
    }

    private static void verify(HazelcastInstance client, Member release, IMap<Long, JobState> records) {
        HazelcastFinishedJobStateStore<JobState> store = new HazelcastFinishedJobStateStore<>(records);
        if (!store.countByStatus(Set.of()).isEmpty()) {
            throw new AssertionError("Expected an empty job history");
        }
        JobStatus[] statuses = {JobStatus.FINISHED, JobStatus.FINISHED, JobStatus.FAILED, JobStatus.CANCELED};
        int inserted = 0;
        long active = -31L;
        for (long key = 0; inserted < statuses.length && key < 10000; key++) {
            if (release.equals(client.getPartitionService().getPartition(key).getOwner())) {
                JobStatus status = statuses[inserted++];
                // History can contain a retained attempt whose job ID differs from its map key.
                long job = status == JobStatus.CANCELED ? active : key;
                records.put(key, new JobState(job, "job", status, 1L, 2L, 3L, Map.of(), null));
            }
        }
        if (inserted != statuses.length) {
            throw new AssertionError("Could not find enough partitions owned by " + release);
        }
        Map<JobStatus, Long> counts = store.countByStatus(Set.of(active));
        if (!Map.of(JobStatus.FINISHED, 2L, JobStatus.FAILED, 1L).equals(counts)) {
            throw new AssertionError("Unexpected job counts from released partitions: " + counts);
        }
    }
}
