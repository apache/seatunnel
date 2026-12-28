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

package org.apache.seatunnel.engine.cluster.identity;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InMemoryCoordinatorIdentityTest {

    @Test
    void startsAsANonCoordinatorWithoutGeneration() {
        InMemoryCoordinatorIdentity identity = new InMemoryCoordinatorIdentity(true);

        assertFalse(identity.isCoordinator());
        assertEquals(CoordinatorIdentity.NO_EPOCH, identity.epoch());
        assertTrue(identity.supportsFencing());
    }

    @Test
    void localCoordinatorIsReadyAndHasNoFencing() {
        CoordinatorIdentity identity = InMemoryCoordinatorIdentity.localCoordinator();

        assertTrue(identity.isCoordinator());
        assertEquals(1L, identity.epoch());
        assertFalse(identity.supportsFencing());
    }

    @Test
    void generationOnlyMovesForward() {
        InMemoryCoordinatorIdentity identity = new InMemoryCoordinatorIdentity(true);

        identity.becomeCoordinator(3L);
        identity.stepDown();
        identity.becomeCoordinator(4L);

        assertTrue(identity.isCoordinator());
        assertEquals(4L, identity.epoch());
        assertThrows(IllegalArgumentException.class, () -> identity.becomeCoordinator(4L));
        assertThrows(IllegalArgumentException.class, () -> identity.becomeCoordinator(0L));
    }

    @Test
    void observingANewerCoordinatorStepsDown() {
        InMemoryCoordinatorIdentity identity = new InMemoryCoordinatorIdentity(true);
        identity.becomeCoordinator(7L);

        identity.observeEpoch(8L);

        assertFalse(identity.isCoordinator());
        assertEquals(8L, identity.epoch());
        assertThrows(IllegalArgumentException.class, () -> identity.observeEpoch(8L));
    }
}
