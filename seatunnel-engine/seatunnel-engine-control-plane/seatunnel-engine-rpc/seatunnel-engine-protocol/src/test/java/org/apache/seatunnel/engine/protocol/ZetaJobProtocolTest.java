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

package org.apache.seatunnel.engine.protocol;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ZetaJobProtocolTest {

    private static final long JOB_ID = 0x0102030405060708L;
    private static final byte[] REQUEST = {'Z', 'E', 'T', 'A', 0, 1, 0, 1, 1, 2, 3, 4, 5, 6, 7, 8};
    private static final byte[] RESPONSE = {
        'Z', 'E', 'T', 'A', 0, 1, 0, 2, 1, 2, 3, 4, 5, 6, 7, 8, 7, 'R', 'U', 'N', 'N', 'I', 'N', 'G'
    };

    @Test
    void keepsPublishedBytesStable() throws IOException {
        ByteArrayOutputStream encoded = new ByteArrayOutputStream();
        ZetaJobProtocol.writeStatusRequest(encoded, JOB_ID);
        assertArrayEquals(REQUEST, encoded.toByteArray());
        assertEquals(
                JOB_ID, ZetaJobProtocol.readRequest(new ByteArrayInputStream(REQUEST)).getJobId());

        encoded.reset();
        ZetaJobProtocol.writeStatusResponse(encoded, JOB_ID, "RUNNING");
        assertArrayEquals(RESPONSE, encoded.toByteArray());
        assertEquals(
                "RUNNING",
                ZetaJobProtocol.readStatusResponse(new ByteArrayInputStream(RESPONSE), JOB_ID));
    }

    @Test
    void rejectsUnknownVersionsTypesAndMalformedBodies() {
        byte[] version = REQUEST.clone();
        version[5] = 2;
        assertInvalidRequest(version);
        byte[] type = REQUEST.clone();
        type[7] = 9;
        assertInvalidRequest(type);
        assertInvalidRequest(Arrays.copyOf(REQUEST, REQUEST.length - 1));
        assertInvalidRequest(Arrays.copyOf(REQUEST, REQUEST.length + 1));

        byte[] oversized = RESPONSE.clone();
        oversized[16] = (byte) 255;
        assertInvalidResponse(oversized);
        byte[] malformedName = RESPONSE.clone();
        malformedName[17] = -1;
        assertInvalidResponse(malformedName);
        assertInvalidResponse(Arrays.copyOf(RESPONSE, RESPONSE.length + 1));
        assertThrows(
                IOException.class,
                () ->
                        ZetaJobProtocol.readStatusResponse(
                                new ByteArrayInputStream(RESPONSE), JOB_ID + 1));
    }

    @Test
    void preservesSubmissionAndCancellationBytesAndValidatesBeforeDispatch() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] config = {'{', '}'};
        ZetaJobProtocol.writeSubmitRequest(out, JOB_ID, config);
        byte[] submit = Arrays.copyOf(REQUEST, 22);
        submit[7] = 3;
        submit[19] = 2;
        submit[20] = '{';
        submit[21] = '}';
        assertArrayEquals(submit, out.toByteArray());
        ZetaJobProtocol.Request request =
                ZetaJobProtocol.readRequest(new ByteArrayInputStream(submit));
        assertEquals(ZetaJobProtocol.Command.SUBMIT_JOB, request.getCommand());
        assertArrayEquals(config, request.getConfig());
        assertEquals(JOB_ID, request.getJobId());
        assertInvalidRequest(Arrays.copyOf(submit, 20));
        submit[16] = Byte.MAX_VALUE;
        assertInvalidRequest(submit);

        out.reset();
        ZetaJobProtocol.writeCancelRequest(out, JOB_ID, true);
        byte[] cancel = Arrays.copyOf(REQUEST, 17);
        cancel[7] = 5;
        cancel[16] = 1;
        assertArrayEquals(cancel, out.toByteArray());
        assertTrue(ZetaJobProtocol.readRequest(new ByteArrayInputStream(cancel)).isForce());
        cancel[16] = 2;
        assertInvalidRequest(cancel);

        out.reset();
        ZetaJobProtocol.writeAcknowledgment(out, ZetaJobProtocol.Command.CANCEL_JOB, JOB_ID);
        byte[] ack = REQUEST.clone();
        ack[7] = 6;
        assertArrayEquals(ack, out.toByteArray());
        assertThrows(
                IOException.class,
                () ->
                        ZetaJobProtocol.readAcknowledgment(
                                new ByteArrayInputStream(ack),
                                ZetaJobProtocol.Command.SUBMIT_JOB,
                                JOB_ID));
    }

    private static void assertInvalidRequest(byte[] bytes) {
        assertThrows(
                IOException.class,
                () -> ZetaJobProtocol.readRequest(new ByteArrayInputStream(bytes)));
    }

    private static void assertInvalidResponse(byte[] bytes) {
        assertThrows(
                IOException.class,
                () -> ZetaJobProtocol.readStatusResponse(new ByteArrayInputStream(bytes), JOB_ID));
    }
}
