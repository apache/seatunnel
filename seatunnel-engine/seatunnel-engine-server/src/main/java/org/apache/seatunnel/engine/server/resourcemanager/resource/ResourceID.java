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

import org.apache.seatunnel.engine.common.utils.UUIDUtil;

import java.util.Objects;

public class ResourceID implements ResourceIDRetrievable, Resource {

    private static final long serialVersionUID = 1L;

    private final String resourceId;

    public ResourceID(String resourceId) {
        this.resourceId = resourceId;
    }

    /**
     * Gets the Resource Id as string.
     *
     * @return Stringified version of the ResourceID
     */
    public final String getResourceIdString() {
        return resourceId;
    }

    @Override
    public ResourceID getResourceID() {
        return this;
    }

    public static ResourceID generate() {
        return new ResourceID(UUIDUtil.generate());
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof ResourceID)) {
            return false;
        }
        return Objects.equals(resourceId, ((ResourceID) other).resourceId);
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(resourceId);
    }

    @Override
    public String toString() {
        return resourceId;
    }
}
