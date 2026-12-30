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

package org.apache.seatunnel.engine.server.resourcemanager.resource;

import org.apache.seatunnel.engine.server.serializable.ResourceDataSerializerHook;

import com.hazelcast.map.EntryProcessor;
import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Atomically adds or acknowledges one allocation in a Worker's replicated release record. */
public final class SlotReleaseUpdate
        implements EntryProcessor<UUID, List<SlotProfile>, Void>, IdentifiedDataSerializable {

    private SlotProfile slot;
    private boolean add;

    public SlotReleaseUpdate() {}

    public SlotReleaseUpdate(SlotProfile slot, boolean add) {
        this.slot = slot;
        this.add = add;
    }

    @Override
    public Void process(Map.Entry<UUID, List<SlotProfile>> entry) {
        List<SlotProfile> current = entry.getValue();
        List<SlotProfile> updated = current == null ? new ArrayList<>() : new ArrayList<>(current);
        if (add) {
            if (!updated.contains(slot)) {
                updated.add(slot);
                entry.setValue(updated);
            }
        } else if (updated.remove(slot)) {
            entry.setValue(updated.isEmpty() ? null : updated);
        }
        return null;
    }

    @Override
    public int getFactoryId() {
        return ResourceDataSerializerHook.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return ResourceDataSerializerHook.SLOT_RELEASE_UPDATE_TYPE;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeObject(slot);
        out.writeBoolean(add);
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        slot = in.readObject();
        add = in.readBoolean();
    }
}
