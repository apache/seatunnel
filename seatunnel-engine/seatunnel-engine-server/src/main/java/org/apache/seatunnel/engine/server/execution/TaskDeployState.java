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

package org.apache.seatunnel.engine.server.execution;

import org.apache.seatunnel.common.utils.ExceptionUtils;

import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.ToString;

import java.io.IOException;
import java.io.InvalidObjectException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamField;
import java.io.Serializable;

/**
 * The worker's response to one deployment request. Task completion is reported separately.
 *
 * <p>DeployTaskOperation returns this object to the master through Hazelcast's Java serialization
 * fallback. The thread backend must keep returning success or failure until PhysicalVertex can
 * handle a pending response.
 */
@Getter
@EqualsAndHashCode
@ToString
public class TaskDeployState implements Serializable {
    // Matches the UID computed for the original two-field class, including pre-UID workers.
    private static final long serialVersionUID = 2646079648150626562L;

    // Preserve the names and types read by older masters. Serializing only the enum would make
    // their missing "success" flag default to false, turning every deployment into a failure.
    // Keep the flags confined to the wire format. TaskStateSerializationTest uses archived replies.
    private static final ObjectStreamField[] serialPersistentFields = {
        new ObjectStreamField("success", boolean.class),
        new ObjectStreamField("pending", boolean.class),
        new ObjectStreamField("throwableMsg", String.class)
    };

    /** Each new outcome needs an explicit wire mapping and a reader that understands it. */
    public enum Status {
        SUCCESS,
        FAILED,
        PENDING
    }

    private Status status;
    private String throwableMsg;

    /**
     * Retained for callers compiled against the original boolean constructor.
     *
     * @deprecated Use {@link #success()}, {@link #failed(Throwable)} or {@link #pending()} to
     *     express the deployment outcome explicitly.
     */
    @Deprecated
    public TaskDeployState(boolean success, String throwableMsg) {
        this(success ? Status.SUCCESS : Status.FAILED, throwableMsg);
    }

    private TaskDeployState(Status status, String throwableMsg) {
        this.status = status;
        this.throwableMsg = throwableMsg;
    }

    public static TaskDeployState success() {
        return new TaskDeployState(Status.SUCCESS, null);
    }

    public static TaskDeployState failed(Throwable e) {
        return new TaskDeployState(Status.FAILED, ExceptionUtils.getMessage(e));
    }

    /**
     * The worker still owns this request. Query the same attempt without resubmitting it. A caller
     * timeout alone leaves the outcome unknown. Only send this result to a caller that understands
     * pending deployments, since older callers treat every unsuccessful response as a failure.
     */
    public static TaskDeployState pending() {
        return new TaskDeployState(Status.PENDING, null);
    }

    /** A false result also covers pending requests. Check {@code getStatus()} for all outcomes. */
    public boolean isSuccess() {
        return status == Status.SUCCESS;
    }

    public boolean isPending() {
        return status == Status.PENDING;
    }

    private void writeObject(ObjectOutputStream out) throws IOException {
        ObjectOutputStream.PutField fields = out.putFields();
        fields.put("success", isSuccess());
        fields.put("pending", isPending());
        fields.put("throwableMsg", throwableMsg);
        out.writeFields();
    }

    private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
        ObjectInputStream.GetField fields = in.readFields();
        boolean success = fields.get("success", false);
        // Older workers omit "pending". Java deserialization bypasses the constructors, so map
        // both historical outcomes here, including failures that carry no error message.
        boolean pending = fields.get("pending", false);
        if (success && pending) {
            throw new InvalidObjectException("A deployment cannot be both successful and pending");
        }
        status = pending ? Status.PENDING : (success ? Status.SUCCESS : Status.FAILED);
        throwableMsg = (String) fields.get("throwableMsg", null);
    }
}
