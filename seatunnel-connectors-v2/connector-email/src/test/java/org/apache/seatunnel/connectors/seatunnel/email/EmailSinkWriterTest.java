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

import javax.mail.BodyPart;
import javax.mail.MessagingException;
import javax.mail.Multipart;
import javax.mail.Session;
import javax.mail.internet.MimeMessage;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.lang.reflect.Field;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;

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
    void testWritersUseIndependentMailSessions() throws Exception {
        try (FakeSmtpServer serverA = new FakeSmtpServer();
                FakeSmtpServer serverB = new FakeSmtpServer()) {
            Map<String, Object> configA =
                    baseConfig("a.csv", "127.0.0.1", serverA.port(), false, "smtp", ",");
            configA.put("email_message_content", "body-from-a");
            Map<String, Object> configB =
                    baseConfig("b.csv", "127.0.0.1", serverB.port(), false, "smtp", ",");
            configB.put("email_message_content", "body-from-b");

            EmailSinkWriter writerA = new EmailSinkWriter(rowType(), sinkConfig(configA));
            EmailSinkWriter writerB = new EmailSinkWriter(rowType(), sinkConfig(configB));

            writerA.write(new SeaTunnelRow(new Object[] {"row-a", "value", "a"}));
            writerB.write(new SeaTunnelRow(new Object[] {"row-b", "value", "b"}));

            Assertions.assertDoesNotThrow(writerA::close);
            Assertions.assertDoesNotThrow(writerB::close);

            // Each writer must deliver to the SMTP server it was configured with, in close order.
            MimeMessage messageA = parseMessage(serverA.awaitMessage());
            MimeMessage messageB = parseMessage(serverB.awaitMessage());
            Assertions.assertEquals(
                    "body-from-a",
                    bodyText(messageA),
                    "First writer's email should be delivered to its own SMTP server");
            Assertions.assertEquals(
                    "row-a,value,a\n",
                    attachmentContent(messageA),
                    "First writer's email should carry its own attachment");
            Assertions.assertEquals("a.csv", attachmentFileName(messageA));
            Assertions.assertEquals(
                    "body-from-b",
                    bodyText(messageB),
                    "Second writer's email should be delivered to its own SMTP server");
            Assertions.assertEquals(
                    "row-b,value,b\n",
                    attachmentContent(messageB),
                    "Second writer's email should carry its own attachment");
            Assertions.assertEquals("b.csv", attachmentFileName(messageB));
            Assertions.assertEquals(
                    1,
                    serverA.messageCount(),
                    "Second writer's email must not be sent to the first writer's SMTP server");
            Assertions.assertEquals(1, serverB.messageCount());
        }
    }

    @Test
    void testCreateFileWritesUtf8FormattedRows() throws Exception {
        try (FakeSmtpServer server = new FakeSmtpServer()) {
            EmailSinkWriter writer =
                    new EmailSinkWriter(
                            rowType(),
                            sinkConfig(
                                    baseConfig(
                                            "report.txt",
                                            "127.0.0.1",
                                            server.port(),
                                            false,
                                            "smtp",
                                            "|")));

            writer.write(new SeaTunnelRow(new Object[] {"value1", null, "value3"}));
            writer.write(new SeaTunnelRow(new Object[] {"1", "2", "3"}));
            writer.write(new SeaTunnelRow(new Object[] {"caf\u00e9", "\u00fcber", "z"}));

            writer.createFile();

            Path tempAttachment = tempAttachmentFile(writer);
            Assertions.assertNotNull(tempAttachment);
            List<String> lines = Files.readAllLines(tempAttachment, StandardCharsets.UTF_8);
            Assertions.assertEquals(
                    Arrays.asList("value1||value3", "1|2|3", "caf\u00e9|\u00fcber|z"), lines);

            Assertions.assertDoesNotThrow(writer::close);
            MimeMessage message = parseMessage(server.awaitMessage());
            Assertions.assertEquals("report.txt", attachmentFileName(message));
            Assertions.assertTrue(
                    attachmentContentType(message).startsWith("text/plain"),
                    "Media type should follow the configured display name");
            Assertions.assertEquals(
                    "value1||value3\n1|2|3\ncaf\u00e9|\u00fcber|z\n", attachmentContent(message));
            Assertions.assertFalse(Files.exists(tempAttachment));
            Assertions.assertNull(tempAttachmentFile(writer));
        }
    }

    @Test
    void testLargeWritesAreFlushedIncrementally() throws Exception {
        try (FakeSmtpServer server = new FakeSmtpServer()) {
            EmailSinkWriter writer =
                    new EmailSinkWriter(
                            rowType(),
                            sinkConfig(
                                    baseConfig(
                                            "large.csv",
                                            "127.0.0.1",
                                            server.port(),
                                            false,
                                            "smtp",
                                            ",")));

            int rows = 3000;
            String padding = "-padding-padding-padding-padding-padding";
            for (int i = 0; i < rows; i++) {
                writer.write(new SeaTunnelRow(new Object[] {"row-" + i, "value-" + i + padding}));
            }

            // The bounded buffer must have flushed to the writer's own temp file before close().
            Path tempAttachment = tempAttachmentFile(writer);
            Assertions.assertNotNull(tempAttachment);
            Assertions.assertTrue(Files.exists(tempAttachment));
            Assertions.assertTrue(Files.size(tempAttachment) > 0);

            writer.createFile();

            List<String> lines = Files.readAllLines(tempAttachment, StandardCharsets.UTF_8);
            Assertions.assertEquals(rows, lines.size());
            Assertions.assertEquals("row-0,value-0" + padding, lines.get(0));
            Assertions.assertEquals(
                    "row-" + (rows - 1) + ",value-" + (rows - 1) + padding, lines.get(rows - 1));

            Assertions.assertDoesNotThrow(writer::close);
            MimeMessage message = parseMessage(server.awaitMessage());
            Assertions.assertEquals("large.csv", attachmentFileName(message));
            Assertions.assertFalse(Files.exists(tempAttachment));
            Assertions.assertNull(tempAttachmentFile(writer));
        }
    }

    @Test
    void testCloseDeletesAttachmentWhenSendFails() throws Exception {
        try (FakeSmtpServer server = FakeSmtpServer.rejectingDelivery()) {
            EmailSinkWriter writer =
                    new EmailSinkWriter(
                            rowType(),
                            sinkConfig(
                                    baseConfig(
                                            "failed-send.csv",
                                            "127.0.0.1",
                                            server.port(),
                                            false,
                                            "smtp",
                                            ",")));

            writer.write(new SeaTunnelRow(new Object[] {"value1", "value2", "value3"}));
            writer.createFile();
            Path tempAttachment = tempAttachmentFile(writer);
            Assertions.assertNotNull(tempAttachment);
            Assertions.assertTrue(Files.exists(tempAttachment));

            Assertions.assertThrows(EmailConnectorException.class, writer::close);
            Assertions.assertFalse(Files.exists(tempAttachment));
            Assertions.assertNull(tempAttachmentFile(writer));
            Assertions.assertEquals(0, server.messageCount());
        }
    }

    @Test
    void testCloseDeletesAttachmentAfterSuccessfulSend() throws Exception {
        try (FakeSmtpServer server = new FakeSmtpServer()) {
            EmailSinkWriter writer =
                    new EmailSinkWriter(
                            rowType(),
                            sinkConfig(
                                    baseConfig(
                                            "sent.csv",
                                            "127.0.0.1",
                                            server.port(),
                                            false,
                                            "smtp",
                                            ",")));

            writer.write(new SeaTunnelRow(new Object[] {"value1", "value2", "value3"}));
            writer.createFile();
            Path tempAttachment = tempAttachmentFile(writer);
            Assertions.assertNotNull(tempAttachment);
            Assertions.assertTrue(Files.exists(tempAttachment));

            Assertions.assertDoesNotThrow(writer::close);
            MimeMessage message = parseMessage(server.awaitMessage());
            Assertions.assertEquals("Test", message.getSubject());
            Assertions.assertEquals("sent.csv", attachmentFileName(message));
            Assertions.assertEquals("value1,value2,value3\n", attachmentContent(message));
            Assertions.assertFalse(Files.exists(tempAttachment));
            Assertions.assertNull(tempAttachmentFile(writer));
        }
    }

    @Test
    void testClosePreservesExistingConfiguredFile(@TempDir Path tempDir) throws Exception {
        Path existingFile = tempDir.resolve("existing.csv");
        Files.writeString(existingFile, "do-not-overwrite\n", StandardCharsets.UTF_8);
        Set<Path> tempFilesBefore = tempEmailFiles();
        try (FakeSmtpServer server = new FakeSmtpServer()) {
            EmailSinkWriter writer =
                    new EmailSinkWriter(
                            rowType(),
                            sinkConfig(
                                    baseConfig(
                                            existingFile.toString(),
                                            "127.0.0.1",
                                            server.port(),
                                            false,
                                            "smtp",
                                            ",")));

            writer.write(new SeaTunnelRow(new Object[] {"value1", "value2", "value3"}));

            Assertions.assertDoesNotThrow(writer::close);
            MimeMessage message = parseMessage(server.awaitMessage());
            Assertions.assertEquals(existingFile.toString(), attachmentFileName(message));
            Assertions.assertEquals("value1,value2,value3\n", attachmentContent(message));
        }
        Assertions.assertTrue(Files.exists(existingFile));
        Assertions.assertEquals(
                "do-not-overwrite\n", Files.readString(existingFile, StandardCharsets.UTF_8));
        assertNoNewTempEmailFiles(tempFilesBefore);
    }

    @Test
    void testInterleavedWritersWithSharedAttachmentNameStayIsolated() throws Exception {
        Set<Path> tempFilesBefore = tempEmailFiles();
        try (FakeSmtpServer serverA = new FakeSmtpServer();
                FakeSmtpServer serverB = new FakeSmtpServer()) {
            Map<String, Object> configA =
                    baseConfig("shared.csv", "127.0.0.1", serverA.port(), false, "smtp", ",");
            configA.put("email_message_content", "body-from-a");
            Map<String, Object> configB =
                    baseConfig("shared.csv", "127.0.0.1", serverB.port(), false, "smtp", ",");
            configB.put("email_message_content", "body-from-b");

            EmailSinkWriter writerA = new EmailSinkWriter(rowType(), sinkConfig(configA));
            EmailSinkWriter writerB = new EmailSinkWriter(rowType(), sinkConfig(configB));

            int rowsPerWriter = 200;
            String padding = "x".repeat(512);
            for (int i = 0; i < rowsPerWriter; i++) {
                writerA.write(new SeaTunnelRow(new Object[] {"alpha-" + i, padding, "A"}));
                writerB.write(new SeaTunnelRow(new Object[] {"beta-" + i, padding, "B"}));
            }

            Path tempFileA = tempAttachmentFile(writerA);
            Path tempFileB = tempAttachmentFile(writerB);
            Assertions.assertNotNull(tempFileA);
            Assertions.assertNotNull(tempFileB);
            Assertions.assertNotEquals(tempFileA, tempFileB);
            Assertions.assertTrue(Files.exists(tempFileA));
            Assertions.assertTrue(Files.exists(tempFileB));

            Assertions.assertDoesNotThrow(writerA::close);
            Assertions.assertDoesNotThrow(writerB::close);

            MimeMessage messageA = parseMessage(serverA.awaitMessage());
            MimeMessage messageB = parseMessage(serverB.awaitMessage());
            Assertions.assertEquals("body-from-a", bodyText(messageA));
            Assertions.assertEquals("body-from-b", bodyText(messageB));
            Assertions.assertEquals("shared.csv", attachmentFileName(messageA));
            Assertions.assertEquals("shared.csv", attachmentFileName(messageB));

            String contentA = attachmentContent(messageA);
            String contentB = attachmentContent(messageB);
            Assertions.assertEquals(rowsPerWriter, contentA.lines().count());
            Assertions.assertEquals(rowsPerWriter, contentB.lines().count());
            Assertions.assertTrue(contentA.contains("alpha-0,"));
            Assertions.assertTrue(contentA.contains("alpha-" + (rowsPerWriter - 1) + ","));
            Assertions.assertFalse(contentA.contains("beta-"));
            Assertions.assertTrue(contentB.contains("beta-0,"));
            Assertions.assertTrue(contentB.contains("beta-" + (rowsPerWriter - 1) + ","));
            Assertions.assertFalse(contentB.contains("alpha-"));

            Assertions.assertEquals(1, serverA.messageCount());
            Assertions.assertEquals(1, serverB.messageCount());
            Assertions.assertFalse(Files.exists(tempFileA));
            Assertions.assertFalse(Files.exists(tempFileB));
            Assertions.assertNull(tempAttachmentFile(writerA));
            Assertions.assertNull(tempAttachmentFile(writerB));
        }
        assertNoNewTempEmailFiles(tempFilesBefore);
    }

    @Test
    void testFlushFailureKeepsBufferAndSkipsSending(@TempDir Path tempDir) throws Exception {
        Set<Path> tempFilesBefore = tempEmailFiles();
        try (FakeSmtpServer server = new FakeSmtpServer()) {
            EmailSinkWriter writer =
                    new EmailSinkWriter(
                            rowType(),
                            sinkConfig(
                                    baseConfig(
                                            "flush-failure.csv",
                                            "127.0.0.1",
                                            server.port(),
                                            false,
                                            "smtp",
                                            ",")));
            // A directory cannot be opened for appending, deterministically failing the flush.
            Path failingTempFile = Files.createDirectory(tempDir.resolve("flush-failure.tmp"));
            setTempAttachmentFile(writer, failingTempFile);

            String payload = "payload-".repeat(10000);
            String expectedBuffer = "value1," + payload + ",value3\n";
            Assertions.assertThrows(
                    SeaTunnelRuntimeException.class,
                    () ->
                            writer.write(
                                    new SeaTunnelRow(new Object[] {"value1", payload, "value3"})));

            Assertions.assertTrue(writeFailed(writer));
            Assertions.assertEquals(expectedBuffer, bufferedContent(writer));
            Assertions.assertFalse(
                    Files.exists(failingTempFile),
                    "Failed temporary attachment should be cleaned up");
            Assertions.assertNull(tempAttachmentFile(writer));

            Assertions.assertDoesNotThrow(writer::close);
            Assertions.assertEquals(
                    0, server.messageCount(), "close() must not send email after a flush failure");
            Assertions.assertEquals(expectedBuffer, bufferedContent(writer));
        }
        assertNoNewTempEmailFiles(tempFilesBefore);
    }

    @Test
    void testFlushFailureRetainsTempPathWhenCleanupDeleteFails(@TempDir Path tempDir)
            throws Exception {
        Set<Path> tempFilesBefore = tempEmailFiles();
        try (FakeSmtpServer server = new FakeSmtpServer()) {
            EmailSinkWriter writer =
                    new EmailSinkWriter(
                            rowType(),
                            sinkConfig(
                                    baseConfig(
                                            "cleanup-retry.csv",
                                            "127.0.0.1",
                                            server.port(),
                                            false,
                                            "smtp",
                                            ",")));
            // A directory cannot be opened for appending and a non-empty directory cannot be
            // deleted, deterministically failing both the spill and its immediate cleanup.
            Path failingTempFile = Files.createDirectory(tempDir.resolve("cleanup-retry.tmp"));
            Path keptChild = failingTempFile.resolve("keep.tmp");
            Files.writeString(keptChild, "keep", StandardCharsets.UTF_8);
            setTempAttachmentFile(writer, failingTempFile);

            String payload = "payload-".repeat(10000);
            String expectedBuffer = "value1," + payload + ",value3\n";
            Assertions.assertThrows(
                    SeaTunnelRuntimeException.class,
                    () ->
                            writer.write(
                                    new SeaTunnelRow(new Object[] {"value1", payload, "value3"})));

            Assertions.assertTrue(writeFailed(writer));
            Assertions.assertEquals(expectedBuffer, bufferedContent(writer));
            Assertions.assertEquals(
                    failingTempFile,
                    tempAttachmentFile(writer),
                    "Failed deletion must keep the temp path for later cleanup");
            Assertions.assertTrue(Files.exists(failingTempFile));

            Files.delete(keptChild);
            Assertions.assertDoesNotThrow(writer::close);
            Assertions.assertFalse(
                    Files.exists(failingTempFile),
                    "close() must retry cleanup for a retained temp path");
            Assertions.assertNull(tempAttachmentFile(writer));
            Assertions.assertEquals(
                    0, server.messageCount(), "close() must not send email after a flush failure");
            Assertions.assertEquals(expectedBuffer, bufferedContent(writer));
        }
        assertNoNewTempEmailFiles(tempFilesBefore);
    }

    @Test
    void testSendFailureCleansTempFileAndPreservesConnectorException() throws Exception {
        Set<Path> tempFilesBefore = tempEmailFiles();
        try (FakeSmtpServer server = FakeSmtpServer.rejectingDelivery()) {
            EmailSinkWriter writer =
                    new EmailSinkWriter(
                            rowType(),
                            sinkConfig(
                                    baseConfig(
                                            "send-failure.csv",
                                            "127.0.0.1",
                                            server.port(),
                                            false,
                                            "smtp",
                                            ",")));

            writer.write(new SeaTunnelRow(new Object[] {"value1", "value2", "value3"}));
            writer.createFile();
            Path tempAttachment = tempAttachmentFile(writer);
            Assertions.assertNotNull(tempAttachment);
            Assertions.assertTrue(Files.exists(tempAttachment));

            EmailConnectorException exception =
                    Assertions.assertThrows(EmailConnectorException.class, writer::close);
            Assertions.assertTrue(
                    exception.getCause() instanceof MessagingException,
                    "Original send failure should be preserved as the cause");
            Assertions.assertFalse(Files.exists(tempAttachment));
            Assertions.assertNull(tempAttachmentFile(writer));
            Assertions.assertEquals(0, server.messageCount());
        }
        assertNoNewTempEmailFiles(tempFilesBefore);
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

    private static MimeMessage parseMessage(String rawMessage) throws Exception {
        String crlfMessage = rawMessage.replace("\r\n", "\n").replace("\n", "\r\n");
        return new MimeMessage(
                Session.getInstance(new Properties()),
                new ByteArrayInputStream(crlfMessage.getBytes(StandardCharsets.ISO_8859_1)));
    }

    private static String bodyText(MimeMessage message) throws Exception {
        Multipart multipart = (Multipart) message.getContent();
        for (int i = 0; i < multipart.getCount(); i++) {
            BodyPart part = multipart.getBodyPart(i);
            if (part.getFileName() == null) {
                Object content = part.getContent();
                return content == null ? "" : content.toString();
            }
        }
        return "";
    }

    private static String attachmentFileName(MimeMessage message) throws Exception {
        Multipart multipart = (Multipart) message.getContent();
        for (int i = 0; i < multipart.getCount(); i++) {
            BodyPart part = multipart.getBodyPart(i);
            if (part.getFileName() != null) {
                return part.getFileName();
            }
        }
        return null;
    }

    private static String attachmentContentType(MimeMessage message) throws Exception {
        Multipart multipart = (Multipart) message.getContent();
        for (int i = 0; i < multipart.getCount(); i++) {
            BodyPart part = multipart.getBodyPart(i);
            if (part.getFileName() != null) {
                return part.getContentType();
            }
        }
        return null;
    }

    private static String attachmentContent(MimeMessage message) throws Exception {
        Multipart multipart = (Multipart) message.getContent();
        for (int i = 0; i < multipart.getCount(); i++) {
            BodyPart part = multipart.getBodyPart(i);
            if (part.getFileName() != null) {
                try (InputStream inputStream = part.getInputStream()) {
                    return new String(inputStream.readAllBytes(), StandardCharsets.UTF_8)
                            .replace("\r\n", "\n");
                }
            }
        }
        return null;
    }

    private static Field privateField(String name) throws Exception {
        Field field = EmailSinkWriter.class.getDeclaredField(name);
        field.setAccessible(true);
        return field;
    }

    private static Path tempAttachmentFile(EmailSinkWriter writer) throws Exception {
        return (Path) privateField("tempAttachmentFile").get(writer);
    }

    private static void setTempAttachmentFile(EmailSinkWriter writer, Path path) throws Exception {
        privateField("tempAttachmentFile").set(writer, path);
    }

    private static String bufferedContent(EmailSinkWriter writer) throws Exception {
        return ((StringBuilder) privateField("stringBuffer").get(writer)).toString();
    }

    private static boolean writeFailed(EmailSinkWriter writer) throws Exception {
        return privateField("writeFailed").getBoolean(writer);
    }

    private static Set<Path> tempEmailFiles() throws IOException {
        Path tempDir = Paths.get(System.getProperty("java.io.tmpdir"));
        try (Stream<Path> files = Files.list(tempDir)) {
            return files.filter(
                            path -> {
                                String name = path.getFileName().toString();
                                return name.startsWith("seatunnel-email-") && name.endsWith(".tmp");
                            })
                    .collect(Collectors.toSet());
        }
    }

    private static void assertNoNewTempEmailFiles(Set<Path> tempFilesBefore) throws IOException {
        Set<Path> leaked = tempEmailFiles();
        leaked.removeAll(tempFilesBefore);
        Assertions.assertTrue(leaked.isEmpty(), "Temporary attachment files leaked: " + leaked);
    }

    private static final class FakeSmtpServer implements AutoCloseable {
        private final ServerSocket serverSocket;
        private final Thread worker;
        private final boolean rejectData;
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final StringBuilder receivedData = new StringBuilder();
        private final CountDownLatch messageReceived = new CountDownLatch(1);
        private final AtomicInteger messageCount = new AtomicInteger();

        private FakeSmtpServer() throws IOException {
            this(false);
        }

        private FakeSmtpServer(boolean rejectData) throws IOException {
            this.rejectData = rejectData;
            this.serverSocket = new ServerSocket(0, 4, InetAddress.getLoopbackAddress());
            this.worker = new Thread(this::serve, "fake-smtp-server");
            this.worker.setDaemon(true);
            this.worker.start();
        }

        private static FakeSmtpServer rejectingDelivery() throws IOException {
            return new FakeSmtpServer(true);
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
                                            socket.getInputStream(), StandardCharsets.ISO_8859_1));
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
                        if (rejectData) {
                            writeLine(writer, "554 Transaction failed");
                        } else {
                            inData = true;
                            writeLine(writer, "354 End data with <CR><LF>.<CR><LF>");
                        }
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
