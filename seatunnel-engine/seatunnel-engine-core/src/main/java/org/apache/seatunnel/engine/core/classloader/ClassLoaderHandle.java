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

package org.apache.seatunnel.engine.core.classloader;

import java.net.URL;
import java.util.Collection;

/**
 * Resolves task classpaths for one deployment. Code that deserializes tasks only needs this handle.
 * The deployment owner retains responsibility for returning the acquired references.
 */
@FunctionalInterface
public interface ClassLoaderHandle {

    /**
     * Acquire a loader for one task. Repeated requests for the same jars may share a loader but
     * each successful request holds its own reference.
     *
     * @param jars task classpath in lookup order
     * @return the loader selected by the service
     * @throws IllegalStateException if the deployment has released its references
     */
    ClassLoader getOrResolveClassLoader(Collection<URL> jars);
}
