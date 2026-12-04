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

package org.apache.seatunnel.engine.common.config.cluster;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/** Configuration of the voting controllers of the quorum control plane. */
public class ControllerConfig {

    private List<ControllerVoter> voters = new ArrayList<>();
    private String metadataDirectory;
    private boolean coordinatorEligible = true;
    private long electionTimeoutMillis = 5_000L;

    /** @return configured voting controllers */
    public List<ControllerVoter> getVoters() {
        return Collections.unmodifiableList(voters);
    }

    /**
     * Replaces the voter list.
     *
     * @param voters voting controllers
     */
    public void setVoters(List<ControllerVoter> voters) {
        this.voters = voters == null ? new ArrayList<>() : new ArrayList<>(voters);
    }

    /** @return directory that holds the metadata log, snapshots and blobs */
    public String getMetadataDirectory() {
        return metadataDirectory;
    }

    public void setMetadataDirectory(String metadataDirectory) {
        this.metadataDirectory = metadataDirectory;
    }

    /** @return whether this controller may be elected leader */
    public boolean isCoordinatorEligible() {
        return coordinatorEligible;
    }

    public void setCoordinatorEligible(boolean coordinatorEligible) {
        this.coordinatorEligible = coordinatorEligible;
    }

    /** @return election timeout, longer values tolerate slower disks */
    public long getElectionTimeoutMillis() {
        return electionTimeoutMillis;
    }

    public void setElectionTimeoutMillis(long electionTimeoutMillis) {
        if (electionTimeoutMillis <= 0) {
            throw new IllegalArgumentException(
                    "Election timeout must be positive, got " + electionTimeoutMillis);
        }
        this.electionTimeoutMillis = electionTimeoutMillis;
    }

    /**
     * Finds a voter by id.
     *
     * @param id Raft server id
     * @return the voter, or null when this node is not a voter
     */
    public ControllerVoter voter(String id) {
        if (id == null) {
            return null;
        }
        for (ControllerVoter voter : voters) {
            if (voter.getId().equals(id)) {
                return voter;
            }
        }
        return null;
    }
}
