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

package org.apache.seatunnel.engine.server.resourcemanager.worker;

import org.apache.seatunnel.engine.server.serializable.ResourceDataSerializerHook;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.io.IOException;

/**
 * A {@link WorkerProfile} together with the ordering metadata for the snapshot.
 *
 * <p>This envelope is used only by operations whose peer explicitly supports the versioned
 * protocol. Legacy operations continue to serialize the unchanged {@link WorkerProfile} payload.
 */
public class VersionedWorkerProfile implements IdentifiedDataSerializable {

    private WorkerProfile workerProfile;

    private long profileVersion;

    private String profileIncarnation;

    private String profileMemberUuid;

    public VersionedWorkerProfile() {}

    public VersionedWorkerProfile(
            WorkerProfile workerProfile, long profileVersion, String profileIncarnation) {
        this(workerProfile, profileVersion, profileIncarnation, null);
    }

    public VersionedWorkerProfile(
            WorkerProfile workerProfile,
            long profileVersion,
            String profileIncarnation,
            String profileMemberUuid) {
        this.workerProfile = workerProfile;
        this.profileVersion = profileVersion;
        this.profileIncarnation = profileIncarnation;
        this.profileMemberUuid = profileMemberUuid;
    }

    public static VersionedWorkerProfile from(WorkerProfile workerProfile) {
        return new VersionedWorkerProfile(
                workerProfile,
                workerProfile.getProfileVersion(),
                workerProfile.getProfileIncarnation(),
                workerProfile.getProfileMemberUuid());
    }

    public WorkerProfile getWorkerProfile() {
        return workerProfile;
    }

    public long getProfileVersion() {
        return profileVersion;
    }

    public String getProfileIncarnation() {
        return profileIncarnation;
    }

    public String getProfileMemberUuid() {
        return profileMemberUuid;
    }

    /**
     * Binds a response that carries no member identity to the member observed when its request was
     * sent, so the admission check can still reject a reply from a retired member.
     */
    public void bindMemberUuidIfAbsent(String memberUuid) {
        if (profileMemberUuid == null) {
            profileMemberUuid = memberUuid;
        }
    }

    /** Copies the ordering metadata onto the decoded profile for the master-side comparator. */
    public WorkerProfile asWorkerProfile() {
        if (workerProfile != null) {
            workerProfile.setProfileVersion(profileVersion);
            workerProfile.setProfileIncarnation(profileIncarnation);
            workerProfile.setProfileMemberUuid(profileMemberUuid);
        }
        return workerProfile;
    }

    @Override
    public int getFactoryId() {
        return ResourceDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return ResourceDataSerializerHook.VERSIONED_WORKER_PROFILE_TYPE;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeObject(workerProfile);
        out.writeLong(profileVersion);
        out.writeString(profileIncarnation);
        out.writeString(profileMemberUuid);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        workerProfile = in.readObject();
        profileVersion = in.readLong();
        profileIncarnation = in.readString();
        profileMemberUuid = in.readString();
    }
}
