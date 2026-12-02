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

package org.apache.seatunnel.connectors.seatunnel.adjust;

import org.apache.seatunnel.api.source.SourceSplit;

import java.time.LocalDate;
import java.util.Arrays;

/**
 * Immutable daily scan and accepted-prefix checkpoint, retaining the original window on restore.
 * Digest bytes belong to this value and are copied at every constructor and snapshot boundary.
 */
final class AdjustScan implements SourceSplit {
    private static final long serialVersionUID = 1L;
    final String signature;
    final LocalDate next;
    final LocalDate end;
    final int acceptedRows;
    private final byte[] responseDigest;

    AdjustScan(String signature, LocalDate next, LocalDate end) {
        this(signature, next, end, 0, null);
    }

    private AdjustScan(
            String signature, LocalDate next, LocalDate end, int acceptedRows, byte[] digest) {
        this.signature = signature;
        this.next = next;
        this.end = end;
        this.acceptedRows = acceptedRows;
        responseDigest = digest == null ? null : digest.clone();
    }

    @Override
    public String splitId() {
        return "adjust-daily-report";
    }

    boolean finished() {
        return next.isAfter(end);
    }

    AdjustScan copy() {
        return new AdjustScan(signature, next, end, acceptedRows, responseDigest);
    }

    /**
     * Verifies the complete refetched day before any suffix or empty-day transition is allowed.
     * Zero accepted rows also represents an older serialized query-boundary checkpoint.
     */
    boolean matches(int rows, byte[] digest) {
        return acceptedRows >= 0
                && acceptedRows <= rows
                && (acceptedRows == 0
                        || (responseDigest != null && Arrays.equals(responseDigest, digest)));
    }

    AdjustScan accept(byte[] digest) {
        return new AdjustScan(signature, next, end, acceptedRows + 1, digest);
    }

    AdjustScan advance() {
        return new AdjustScan(signature, next.plusDays(1), end);
    }
}
