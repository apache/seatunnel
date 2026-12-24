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

package org.apache.seatunnel.connectors.seatunnel.email;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.exception.SeaTunnelRuntimeException;
import org.apache.seatunnel.connectors.seatunnel.email.config.EmailSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.email.exception.EmailConnectorException;
import org.apache.seatunnel.connectors.seatunnel.email.sink.EmailSinkWriter;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class EmailSinkWriterTest {

    @Test
    void testWriteWithNullValues() {
        // Create a mock config
        Map<String, Object> configMap = new HashMap<>();
        configMap.put("email_from_address", "test@example.com");
        configMap.put("email_to_address", "receiver@example.com");
        configMap.put("email_authorization_code", "code");
        configMap.put("email_message_headline", "Test");
        configMap.put("email_message_content", "Test content");
        configMap.put("email_host", "smtp.example.com");
        configMap.put("email_transport_protocol", "smtp");
        configMap.put("email_smtp_auth", true);
        configMap.put("email_smtp_port", 465);
        configMap.put("email_attachment_name", "test.csv");
        configMap.put("email_field_delimiter", ",");

        ReadonlyConfig config = ReadonlyConfig.fromMap(configMap);
        EmailSinkConfig sinkConfig = new EmailSinkConfig(config);

        // Create row type with string fields
        String[] fieldNames = {"field1", "field2", "field3"};
        SeaTunnelDataType<?>[] fieldTypes = {
            BasicType.STRING_TYPE, BasicType.STRING_TYPE, BasicType.STRING_TYPE
        };
        SeaTunnelRowType rowType = new SeaTunnelRowType(fieldNames, fieldTypes);

        // Create writer
        EmailSinkWriter writer = new EmailSinkWriter(rowType, sinkConfig);

        // Test writing row with null values - should not throw NPE
        SeaTunnelRow row = new SeaTunnelRow(new Object[] {"value1", null, "value3"});

        Assertions.assertDoesNotThrow(() -> writer.write(row));

        // Test writing row with all null values - should not throw NPE
        SeaTunnelRow nullRow = new SeaTunnelRow(new Object[] {null, null, null});

        Assertions.assertDoesNotThrow(() -> writer.write(nullRow));
    }

    @Test
    void testCustomDelimiter() {
        // Create a mock config with custom delimiter
        Map<String, Object> configMap = new HashMap<>();
        configMap.put("email_from_address", "test@example.com");
        configMap.put("email_to_address", "receiver@example.com");
        configMap.put("email_authorization_code", "code");
        configMap.put("email_message_headline", "Test");
        configMap.put("email_message_content", "Test content");
        configMap.put("email_host", "smtp.example.com");
        configMap.put("email_transport_protocol", "smtp");
        configMap.put("email_smtp_auth", true);
        configMap.put("email_smtp_port", 465);
        configMap.put("email_attachment_name", "test.csv");
        configMap.put("email_field_delimiter", "|");

        ReadonlyConfig config = ReadonlyConfig.fromMap(configMap);
        EmailSinkConfig sinkConfig = new EmailSinkConfig(config);

        Assertions.assertEquals("|", sinkConfig.getEmailFieldDelimiter());
        Assertions.assertEquals("test.csv", sinkConfig.getEmailAttachmentName());
    }

    @Test
    void testWritersUseIndependentMailSessions(@TempDir Path tempDir) throws Exception {
        Path attachmentA = tempDir.resolve("a.csv");
        Path attachmentB = tempDir.resolve("b.csv");
        try (FakeSmtpServer serverA = new FakeSmtpServer();
                FakeSmtpServer serverB = new FakeSmtpServer()) {
            Map<String, Object> configA =
                    baseConfig(
                            attachmentA.toString(),
                            "127.0.0.1",
                            serverA.port(),
                            false,
                            "smtp",
                            ",");
            configA.put("email_message_content", "body-from-a");
            Map<String, Object> configB =
                    baseConfig(
                            attachmentB.toString(),
                            "127.0.0.1",
                            serverB.port(),
                            false,
                            "smtp",
                            ",");
            configB.put("email_message_content", "body-from-b");

            EmailSinkWriter writerA = new EmailSinkWriter(rowType(), sinkConfig(configA));
            EmailSinkWriter writerB = new EmailSinkWriter(rowType(), sinkConfig(configB));

            writerA.write(new SeaTunnelRow(new Object[] {"row-a", "value", "a"}));
            writerB.write(new SeaTunnelRow(new Object[] {"row-b", "value", "b"}));

            Assertions.assertDoesNotThrow(writerA::close);
            Assertions.assertDoesNotThrow(writerB::close);

            // Each writer must deliver to the SMTP server it was configured with, in close order.
            String messageA = serverA.awaitMessage();
            String messageB = serverB.awaitMessage();
            Assertions.assertTrue(
                    messageA.contains("body-from-a"),
                    "First writer's email should be delivered to its own SMTP server");
            Assertions.assertTrue(
                    messageA.contains("row-a,value,a"),
                    "First writer's email should carry its own attachment");
            Assertions.assertTrue(
                    messageB.contains("body-from-b"),
                    "Second writer's email should be delivered to its own SMTP server");
            Assertions.assertTrue(
                    messageB.contains("row-b,value,b"),
                    "Second writer's email should carry its own attachment");
            Assertions.assertEquals(
                    1,
                    serverA.messageCount(),
                    "Second writer's email must not be sent to the first writer's SMTP server");
            Assertions.assertFalse(Files.exists(attachmentA));
            Assertions.assertFalse(Files.exists(attachmentB));
        }
    }

    @Test
    void testCreateFileWritesUtf8FormattedRows(@TempDir Path tempDir) throws Exception {
        Path attachment = tempDir.resolve("report.csv");
        EmailSinkWriter writer =
                new EmailSinkWriter(
                        rowType(),
                        sinkConfig(
                                baseConfig(
                                        attachment.toString(),
                                        "127.0.0.1",
                                        2525,
                                        true,
                                        "smtp",
                                        "|")));

        writer.write(new SeaTunnelRow(new Object[] {"value1", null, "value3"}));
        writer.write(new SeaTunnelRow(new Object[] {"1", "2", "3"}));
        writer.write(new SeaTunnelRow(new Object[] {"caf\u00e9", "\u00fcber", "z"}));

        writer.createFile();

        List<String> lines = Files.readAllLines(attachment, StandardCharsets.UTF_8);
        Assertions.assertEquals(
                Arrays.asList("value1||value3", "1|2|3", "caf\u00e9|\u00fcber|z"), lines);
    }

    @Test
    void testLargeWritesAreFlushedIncrementally(@TempDir Path tempDir) throws Exception {
        Path attachment = tempDir.resolve("large.csv");
        EmailSinkWriter writer =
                new EmailSinkWriter(
                        rowType(),
                        sinkConfig(
                                baseConfig(
                                        attachment.toString(),
                                        "127.0.0.1",
                                        2525,
                                        false,
                                        "smtp",
                                        ",")));

        int rows = 3000;
        String padding = "-padding-padding-padding-padding-padding";
        for (int i = 0; i < rows; i++) {
            writer.write(new SeaTunnelRow(new Object[] {"row-" + i, "value-" + i + padding}));
        }

        // The bounded buffer must have flushed to disk before close().
        Assertions.assertTrue(Files.exists(attachment));
        Assertions.assertTrue(Files.size(attachment) > 0);

        writer.createFile();

        List<String> lines = Files.readAllLines(attachment, StandardCharsets.UTF_8);
        Assertions.assertEquals(rows, lines.size());
        Assertions.assertEquals("row-0,value-0" + padding, lines.get(0));
        Assertions.assertEquals(
                "row-" + (rows - 1) + ",value-" + (rows - 1) + padding, lines.get(rows - 1));
    }

    @Test
    void testCreateFileFailsCleanlyWhenAttachmentTargetIsDirectory(@TempDir Path tempDir)
            throws Exception {
        Path directory = Files.createDirectory(tempDir.resolve("attachment-dir"));
        EmailSinkWriter writer =
                new EmailSinkWriter(
                        rowType(),
                        sinkConfig(
                                baseConfig(
                                        directory.toString(),
                                        "127.0.0.1",
                                        2525,
                                        false,
                                        "smtp",
                                        ",")));

        writer.write(new SeaTunnelRow(new Object[] {"value1", "value2", "value3"}));

        Assertions.assertThrows(SeaTunnelRuntimeException.class, writer::createFile);
        Assertions.assertTrue(Files.isDirectory(directory));
    }

    @Test
    void testCloseDeletesAttachmentWhenSendFails(@TempDir Path tempDir) throws Exception {
        Path attachment = tempDir.resolve("failed-send.csv");
        int unusedPort;
        try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            unusedPort = socket.getLocalPort();
        }
        EmailSinkWriter writer =
                new EmailSinkWriter(
                        rowType(),
                        sinkConfig(
                                baseConfig(
                                        attachment.toString(),
                                        "127.0.0.1",
                                        unusedPort,
                                        false,
                                        "smtp",
                                        ",")));

        writer.write(new SeaTunnelRow(new Object[] {"value1", "value2", "value3"}));

        Assertions.assertThrows(EmailConnectorException.class, writer::close);
        Assertions.assertFalse(Files.exists(attachment));
    }

    @Test
    void testCloseDeletesAttachmentAfterSuccessfulSend(@TempDir Path tempDir) throws Exception {
        Path attachment = tempDir.resolve("sent.csv");
        try (FakeSmtpServer server = new FakeSmtpServer()) {
            EmailSinkWriter writer =
                    new EmailSinkWriter(
                            rowType(),
                            sinkConfig(
                                    baseConfig(
                                            attachment.toString(),
                                            "127.0.0.1",
                                            server.port(),
                                            false,
                                            "smtp",
                                            ",")));

            writer.write(new SeaTunnelRow(new Object[] {"value1", "value2", "value3"}));

            Assertions.assertDoesNotThrow(writer::close);
            Assertions.assertTrue(server.awaitMessage().contains("Subject: Test"));
            Assertions.assertFalse(Files.exists(attachment));
        }
    }

    private static EmailSinkConfig sinkConfig(Map<String, Object> configMap) {
        return new EmailSinkConfig(ReadonlyConfig.fromMap(configMap));
    }

    private static Map<String, Object> baseConfig(
            String attachmentName,
            String host,
            int port,
            boolean smtpAuth,
            String transportProtocol,
            String delimiter) {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put("email_from_address", "test@example.com");
        configMap.put("email_to_address", "receiver@example.com");
        configMap.put("email_authorization_code", "code");
        configMap.put("email_message_headline", "Test");
        configMap.put("email_message_content", "Test content");
        configMap.put("email_host", host);
        configMap.put("email_transport_protocol", transportProtocol);
        configMap.put("email_smtp_auth", smtpAuth);
        configMap.put("email_smtp_port", port);
        configMap.put("email_attachment_name", attachmentName);
        configMap.put("email_field_delimiter", delimiter);
        return configMap;
    }

    private static SeaTunnelRowType rowType() {
        String[] fieldNames = {"field1", "field2", "field3"};
        SeaTunnelDataType<?>[] fieldTypes = {
            BasicType.STRING_TYPE, BasicType.STRING_TYPE, BasicType.STRING_TYPE
        };
        return new SeaTunnelRowType(fieldNames, fieldTypes);
    }

    private static final class FakeSmtpServer implements AutoCloseable {
        private final ServerSocket serverSocket;
        private final Thread worker;
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final StringBuilder receivedData = new StringBuilder();
        private final CountDownLatch messageReceived = new CountDownLatch(1);
        private final AtomicInteger messageCount = new AtomicInteger();

        private FakeSmtpServer() throws IOException {
            this.serverSocket = new ServerSocket(0, 4, InetAddress.getLoopbackAddress());
            this.worker = new Thread(this::serve, "fake-smtp-server");
            this.worker.setDaemon(true);
            this.worker.start();
        }

        private int port() {
            return serverSocket.getLocalPort();
        }

        private int messageCount() {
            return messageCount.get();
        }

        private String awaitMessage() throws Exception {
            Assertions.assertTrue(
                    messageReceived.await(20, TimeUnit.SECONDS),
                    "No email was delivered to this SMTP server");
            if (failure.get() != null) {
                Assertions.fail("Fake SMTP server failed", failure.get());
            }
            return receivedData.toString();
        }

        private void serve() {
            try {
                while (!serverSocket.isClosed()) {
                    try (Socket socket = serverSocket.accept()) {
                        handleConnection(socket);
                    }
                }
            } catch (Throwable t) {
                if (!serverSocket.isClosed()) {
                    failure.set(t);
                }
            }
        }

        private void handleConnection(Socket socket) throws IOException {
            try (BufferedReader reader =
                            new BufferedReader(
                                    new InputStreamReader(
                                            socket.getInputStream(), StandardCharsets.US_ASCII));
                    BufferedWriter writer =
                            new BufferedWriter(
                                    new OutputStreamWriter(
                                            socket.getOutputStream(), StandardCharsets.US_ASCII))) {
                socket.setSoTimeout(15000);
                writeLine(writer, "220 localhost ESMTP");
                StringBuilder message = new StringBuilder();
                boolean inData = false;
                String line;
                while ((line = reader.readLine()) != null) {
                    if (inData) {
                        if (".".equals(line)) {
                            inData = false;
                            synchronized (receivedData) {
                                receivedData.append(message).append("\r\n");
                            }
                            messageCount.incrementAndGet();
                            messageReceived.countDown();
                            writeLine(writer, "250 OK");
                        } else {
                            message.append(line).append('\n');
                        }
                    } else if (line.startsWith("EHLO") || line.startsWith("HELO")) {
                        writeLine(writer, "250 localhost");
                    } else if (line.startsWith("MAIL FROM") || line.startsWith("RCPT TO")) {
                        writeLine(writer, "250 OK");
                    } else if (line.startsWith("DATA")) {
                        inData = true;
                        writeLine(writer, "354 End data with <CR><LF>.<CR><LF>");
                    } else if (line.startsWith("QUIT")) {
                        writeLine(writer, "221 Bye");
                        return;
                    } else {
                        writeLine(writer, "250 OK");
                    }
                }
            }
        }

        private static void writeLine(BufferedWriter writer, String line) throws IOException {
            writer.write(line);
            writer.write("\r\n");
            writer.flush();
        }

        @Override
        public void close() throws IOException {
            serverSocket.close();
        }
    }
}
