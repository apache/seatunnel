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
package org.apache.seatunnel.api.cdc;

import org.apache.seatunnel.api.annotation.Experimental;

/**
 * Implemented by a CDC source split enumerator that can report its own snapshot assignment
 * progress.
 *
 * <p>The engine checks this interface on the enumerator instance at runtime; no other registration
 * is needed. Implementations must return a snapshot the enumerator already maintains. Collection
 * can run concurrently with enumerator callbacks, so this method must be thread-safe and must not
 * take the locks that split assignment holds or perform blocking I/O.
 */
@Experimental
public interface CdcEnumeratorProgressProvider {

    /**
     * Returns the latest enumerator-owned report, or {@code null} when none is available yet.
     *
     * @return an immutable report, or {@code null}
     */
    CdcEnumeratorProgressReport getCdcEnumeratorProgress();
}
