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
package org.apache.seatunnel.connectors.seatunnel.customerly;

/**
 * Maps each supported resource to one native Customerly contact role.
 *
 * <p>Each role is traversed separately even though both share one provider path.
 */
enum CustomerlyResource {
    LEADS("leads", "lead"),
    USERS("users", "user");

    final String resource;
    final String role;

    CustomerlyResource(String resource, String role) {
        this.resource = resource;
        this.role = role;
    }

    static CustomerlyResource of(String name) {
        for (CustomerlyResource value : values()) {
            if (value.resource.equals(name)) {
                return value;
            }
        }
        throw CustomerlySourceOptions.invalid("resources", "expected leads or users");
    }

    CustomerlyReadException failure(String reason) {
        return new CustomerlyReadException(resource, reason);
    }
}
