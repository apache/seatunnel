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

import org.apache.seatunnel.engine.server.execution.ProgressState;
import org.apache.seatunnel.engine.server.serializable.LegacyTaskTypeIds;
import org.apache.seatunnel.engine.server.task.Progress;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;
import com.hazelcast.nio.serialization.IdentifiedDataSerializable;

import java.io.IOException;

/** Reads the two progress flags in the order written by 3.1 members. */
public final class WireTaskProgress extends Progress implements IdentifiedDataSerializable {
    public static WireTaskProgress of(Progress progress) {
        if (progress instanceof WireTaskProgress) {
            return (WireTaskProgress) progress;
        }
        WireTaskProgress wire = new WireTaskProgress();
        ProgressState state = progress.toState();
        wire.restore(state.isDone(), state.isMadeProgress());
        return wire;
    }

    private Object writeReplace() {
        Progress value = new Progress();
        ProgressState state = toState();
        if (state.isMadeProgress()) {
            value.makeProgress();
        } else {
            value.start();
        }
        if (state.isDone()) {
            value.done();
        }
        return value;
    }

    @Override
    public int getFactoryId() {
        return LegacyTaskTypeIds.FACTORY_ID;
    }

    @Override
    public int getClassId() {
        return LegacyTaskTypeIds.PROGRESS_TYPE;
    }

    @Override
    public void writeData(ObjectDataOutput out) throws IOException {
        ProgressState state = toState();
        out.writeBoolean(state.isDone());
        out.writeBoolean(state.isMadeProgress());
    }

    @Override
    public void readData(ObjectDataInput in) throws IOException {
        restore(in.readBoolean(), in.readBoolean());
    }
}
