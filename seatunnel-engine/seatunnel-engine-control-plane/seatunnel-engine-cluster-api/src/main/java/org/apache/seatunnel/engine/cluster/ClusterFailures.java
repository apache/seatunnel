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

package org.apache.seatunnel.engine.cluster;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.ServiceLoader;

/** Retry classification shared by clients, checkpointing and the scheduler. */
public final class ClusterFailures {
    private static final List<ClusterFailureClassifier> CLASSIFIERS = loadClassifiers();

    private ClusterFailures() {}

    /**
     * Tests the innermost cause, including causes wrapped by asynchronous cluster operations. An
     * interrupted operation or a transient failure recognized by an installed cluster backend is
     * retryable. The operation's caller controls its retry budget.
     *
     * @param failure exception from the operation
     * @return whether another attempt may succeed
     */
    public static boolean isOperationRetryable(Throwable failure) {
        Throwable root = Objects.requireNonNull(failure, "failure");
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        if (root instanceof InterruptedException) {
            return true;
        }
        for (ClusterFailureClassifier classifier : CLASSIFIERS) {
            if (classifier.isRetryable(root)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Tests the reported failure itself for member shutdown. Callers retain their original handling
     * of execution wrappers and other failures.
     *
     * @param failure failure as reported by the member
     * @return whether it reports that the local member is inactive
     */
    public static boolean isMemberInactive(Throwable failure) {
        for (ClusterFailureClassifier classifier : CLASSIFIERS) {
            if (classifier.isMemberInactive(failure)) {
                return true;
            }
        }
        return false;
    }

    private static List<ClusterFailureClassifier> loadClassifiers() {
        List<ClusterFailureClassifier> result = new ArrayList<>();
        ServiceLoader.load(ClusterFailureClassifier.class, ClusterFailures.class.getClassLoader())
                .forEach(result::add);
        return result;
    }
}
