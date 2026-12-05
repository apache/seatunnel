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

package org.apache.seatunnel.engine.compat.hazelcast;

import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.persistence.TaskLocationMapFormat;
import org.apache.seatunnel.engine.server.serializable.LegacyTaskTypeIds;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.io.IOException;

/** The 3.1 identified-data representation used for task IDs in member messages and maps. */
public final class WireTaskLocation extends TaskLocation implements IdentifiedDataSerializable {
    private static final long serialVersionUID = 1L;

    public static WireTaskLocation of(TaskLocation location) {
        if (location == null || location instanceof WireTaskLocation) {
            return (WireTaskLocation) location;
        }
        WireTaskLocation result = new WireTaskLocation();
        result.restore(
                location.getTaskGroupLocation(), location.getTaskID(), location.getTaskIndex());
        return result;
    }

    @Override
    public int getFactoryId() {
        return LegacyTaskTypeIds.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return LegacyTaskTypeIds.TASK_LOCATION_TYPE;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        out.writeObject(getTaskGroupLocation());
        out.writeLong(getTaskID());
        out.writeInt(getTaskIndex());
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        TaskGroupLocation group = in.readObject();
        restore(group, in.readLong(), in.readInt());
    }

    /** Embedded Java-serialized tasks must retain their released class descriptor. */
    private Object writeReplace() {
        return toTaskLocation();
    }

    /** Returns the released Java and persistent-store class for this wire value. */
    public static TaskLocation persisted(TaskLocation task) {
        return task instanceof WireTaskLocation ? ((WireTaskLocation) task).toTaskLocation() : task;
    }

    /** Supplies the two released representations to Hazelcast FileMapStore. */
    public static final class MapFormat implements TaskLocationMapFormat {
        @Override
        public TaskLocation persisted(TaskLocation task) {
            return WireTaskLocation.persisted(task);
        }

        @Override
        public TaskLocation memberKey(TaskLocation task) {
            return WireTaskLocation.of(task);
        }
    }

    private TaskLocation toTaskLocation() {
        return copy();
    }
}
