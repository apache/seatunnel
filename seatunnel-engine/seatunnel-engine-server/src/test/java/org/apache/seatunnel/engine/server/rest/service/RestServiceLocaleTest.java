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

package org.apache.seatunnel.engine.server.rest.service;

import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.job.RestoreMode;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.util.Locale;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests that the REST request parameters of the job services are parsed independently of the
 * default locale.
 *
 * <p>The requested value is upper-cased before it is matched against the enum constants. A locale
 * dependent conversion maps "i" to a dotted capital "I" in a Turkish or Azerbaijani locale, so the
 * converted value no longer matches the enum constant.
 */
@ResourceLock("java.util.Locale")
public class RestServiceLocaleTest {

    @Test
    public void testParseRestoreModeIsIndependentOfDefaultLocale() {
        Locale base = Locale.getDefault();
        Locale display = Locale.getDefault(Locale.Category.DISPLAY);
        Locale format = Locale.getDefault(Locale.Category.FORMAT);
        try {
            // "checkpoint" upper-cases to "CHECKPOİNT" in a Turkish locale, which is
            // not a RestoreMode constant.
            Locale.setDefault(Locale.forLanguageTag("tr-TR"));
            assertEquals(RestoreMode.CHECKPOINT, BaseService.parseRestoreMode("checkpoint"));
            assertEquals(RestoreMode.SAVEPOINT, BaseService.parseRestoreMode("savepoint"));
            assertEquals(RestoreMode.NONE, BaseService.parseRestoreMode("none"));
        } finally {
            Locale.setDefault(base);
            Locale.setDefault(Locale.Category.DISPLAY, display);
            Locale.setDefault(Locale.Category.FORMAT, format);
        }
    }

    @Test
    public void testMatchesJobStatusIsIndependentOfDefaultLocale() {
        Locale base = Locale.getDefault();
        Locale display = Locale.getDefault(Locale.Category.DISPLAY);
        Locale format = Locale.getDefault(Locale.Category.FORMAT);
        try {
            // "running" upper-cases to "RUNNİNG" in a Turkish locale, which is not a
            // JobStatus constant, so the finished job would not be listed.
            Locale.setDefault(Locale.forLanguageTag("tr-TR"));
            assertTrue(JobInfoService.matchesJobStatus(JobStatus.RUNNING, "running"));
            assertTrue(JobInfoService.matchesJobStatus(JobStatus.FINISHED, "finished"));
            assertFalse(JobInfoService.matchesJobStatus(JobStatus.RUNNING, "finished"));
        } finally {
            Locale.setDefault(base);
            Locale.setDefault(Locale.Category.DISPLAY, display);
            Locale.setDefault(Locale.Category.FORMAT, format);
        }
    }
}
