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

package org.apache.seatunnel.connectors.seatunnel.email.sink;

import org.apache.seatunnel.api.sink.SupportMultiTableSinkWriter;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.common.exception.CommonError;
import org.apache.seatunnel.connectors.seatunnel.common.sink.AbstractSinkWriter;
import org.apache.seatunnel.connectors.seatunnel.email.config.EmailSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.email.config.EmailSinkOptions;
import org.apache.seatunnel.connectors.seatunnel.email.exception.EmailConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.email.exception.EmailConnectorException;

import com.sun.mail.util.MailSSLSocketFactory;
import lombok.extern.slf4j.Slf4j;

import javax.activation.DataHandler;
import javax.activation.FileDataSource;
import javax.activation.FileTypeMap;
import javax.mail.Address;
import javax.mail.Authenticator;
import javax.mail.BodyPart;
import javax.mail.Message;
import javax.mail.Multipart;
import javax.mail.PasswordAuthentication;
import javax.mail.Session;
import javax.mail.Transport;
import javax.mail.internet.InternetAddress;
import javax.mail.internet.MimeBodyPart;
import javax.mail.internet.MimeMessage;
import javax.mail.internet.MimeMultipart;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Properties;

@Slf4j
public class EmailSinkWriter extends AbstractSinkWriter<SeaTunnelRow, Void>
        implements SupportMultiTableSinkWriter<Void> {

    /**
     * Maximum number of buffered characters before the attachment buffer is flushed to disk. This
     * keeps memory usage bounded for long-running or high-volume jobs while avoiding per-row file
     * writes.
     */
    private static final int BUFFER_FLUSH_THRESHOLD = 64 * 1024;

    private final SeaTunnelRowType seaTunnelRowType;
    private final EmailSinkConfig config;
    private final StringBuilder stringBuffer;
    /**
     * Temporary file owned exclusively by this writer: created on the first spill or {@link
     * #createFile()}, and cleared only after cleanup successfully deletes it. If deletion fails the
     * path is retained for a later cleanup attempt. A null value means the writer currently owns no
     * temporary file.
     */
    private Path tempAttachmentFile;

    private boolean hasData;
    /**
     * Set when spilling buffered rows fails. A failed spill may leave unsent rows in {@link
     * #stringBuffer}; {@link #close()} checks this flag and skips sending a partial attachment.
     */
    private boolean writeFailed = false;

    public EmailSinkWriter(SeaTunnelRowType seaTunnelRowType, EmailSinkConfig pluginConfig) {
        this.seaTunnelRowType = seaTunnelRowType;
        this.config = pluginConfig;
        this.stringBuffer = new StringBuilder();
        this.hasData = false;
    }

    @Override
    public void write(SeaTunnelRow element) {
        Object[] fields = element.getFields();

        for (int i = 0; i < fields.length; i++) {
            Object field = fields[i];
            // Handle null field values to avoid NPE
            if (field == null) {
                stringBuffer.append("");
            } else {
                stringBuffer.append(field.toString());
            }
            if (i < fields.length - 1) {
                stringBuffer.append(config.getEmailFieldDelimiter());
            }
        }
        stringBuffer.append("\n");
        hasData = true;
        if (stringBuffer.length() >= BUFFER_FLUSH_THRESHOLD) {
            flushBuffer(false, "write");
        }
    }

    @Override
    public void close() {
        try {
            if (writeFailed) {
                log.warn("Attachment write failed, skipping email");
                return;
            }
            // Only send email if there was data written successfully
            if (!hasData) {
                log.info("No data to send, skipping email");
                return;
            }

            createFile();
            try {
                Properties properties = new Properties();
                properties.setProperty("mail.host", config.getEmailHost());
                properties.setProperty(
                        "mail.transport.protocol", config.getEmailTransportProtocol());
                properties.setProperty("mail.smtp.auth", config.getEmailSmtpAuth().toString());
                properties.setProperty("mail.smtp.port", config.getEmailSmtpPort().toString());

                MailSSLSocketFactory sf = new MailSSLSocketFactory();
                sf.setTrustAllHosts(true);
                properties.put("mail.smtp.ssl.socketFactory", sf);
                Session session = createSession(properties);
                // Create the default MimeMessage object
                MimeMessage message = new MimeMessage(session);

                // Set the email address
                message.setFrom(new InternetAddress(config.getEmailFromAddress()));

                // Set the recipient email address
                String[] emailAddresses = config.getEmailToAddress().split(",");
                Address[] addresses = new Address[emailAddresses.length];
                for (int i = 0; i < emailAddresses.length; i++) {
                    addresses[i] = new InternetAddress(emailAddresses[i]);
                }
                if (addresses.length > 0) {
                    message.setRecipients(Message.RecipientType.TO, addresses);
                }

                // Setting the Email subject
                message.setSubject(config.getEmailMessageHeadline());

                // Create Message
                BodyPart messageBodyPart = new MimeBodyPart();

                // Set Message content
                messageBodyPart.setText(config.getEmailMessageContent());

                // Create multiple messages
                Multipart multipart = new MimeMultipart();
                // Set up the text message section
                multipart.addBodyPart(messageBodyPart);
                // accessory
                messageBodyPart = new MimeBodyPart();
                String displayName = resolveAttachmentDisplayName(config.getEmailAttachmentName());
                FileDataSource source =
                        new FileDataSource(tempAttachmentFile.toFile()) {
                            @Override
                            public String getContentType() {
                                return FileTypeMap.getDefaultFileTypeMap()
                                        .getContentType(displayName);
                            }
                        };
                messageBodyPart.setDataHandler(new DataHandler(source));
                messageBodyPart.setFileName(displayName);
                multipart.addBodyPart(messageBodyPart);
                message.setContent(multipart);

                //   send a message
                Transport.send(message);
                log.info("Sent message successfully....");
            } catch (Exception e) {
                throw new EmailConnectorException(
                        EmailConnectorErrorCode.SEND_EMAIL_FAILED, "Send email failed", e);
            }
        } finally {
            cleanupTempAttachmentFile();
        }
    }

    /**
     * Creates an independent JavaMail {@link Session} for this writer. {@link
     * Session#getInstance(Properties)} is used instead of {@link
     * Session#getDefaultInstance(Properties)} so multiple writers in the same JVM do not share SMTP
     * host, port or authentication configuration.
     *
     * @param properties JavaMail properties for this writer
     * @return an independent mail session
     */
    private Session createSession(Properties properties) {
        if (config.getEmailSmtpAuth()) {
            properties.put("mail.smtp.ssl.enable", "true");
            return Session.getInstance(
                    properties,
                    new Authenticator() {
                        @Override
                        protected PasswordAuthentication getPasswordAuthentication() {
                            return new PasswordAuthentication(
                                    config.getEmailFromAddress(),
                                    config.getEmailAuthorizationCode());
                        }
                    });
        }
        return Session.getInstance(properties);
    }

    /**
     * Flushes buffered attachment content to disk and finalizes the attachment file. Any reader of
     * the attachment can see the complete content after this method returns.
     */
    public void createFile() {
        flushBuffer(true, "create");
        log.info("Create File successfully....");
    }

    /**
     * Spills buffered rows into this writer's temporary file. Ownership of the file begins when it
     * is created and is released only when cleanup deletes it; if deletion fails, the path is
     * retained for a later cleanup attempt. The buffer is cleared only after the buffered writer
     * closes without an exception; on failure {@link #writeFailed} disables email delivery in
     * {@link #close()}, and the buffer is left intact.
     */
    private void flushBuffer(boolean createEmptyFile, String operation) {
        boolean nothingToFlush = stringBuffer.length() == 0;
        if (nothingToFlush && !createEmptyFile) {
            return;
        }
        if (nothingToFlush && tempAttachmentFile != null) {
            return;
        }
        try {
            if (tempAttachmentFile == null) {
                tempAttachmentFile = Files.createTempFile("seatunnel-email-", ".tmp");
            }
            try (BufferedWriter writer =
                    Files.newBufferedWriter(
                            tempAttachmentFile,
                            StandardCharsets.UTF_8,
                            StandardOpenOption.APPEND)) {
                if (!nothingToFlush) {
                    writer.write(stringBuffer.toString());
                }
            }
            if (!nothingToFlush) {
                stringBuffer.setLength(0);
            }
        } catch (IOException e) {
            writeFailed = true;
            String target =
                    tempAttachmentFile != null
                            ? tempAttachmentFile.toString()
                            : "seatunnel-email temporary file";
            cleanupTempAttachmentFile(e);
            throw CommonError.fileOperationFailed("Email", operation, target, e);
        }
    }

    private void cleanupTempAttachmentFile() {
        cleanupTempAttachmentFile(null);
    }

    private void cleanupTempAttachmentFile(IOException failure) {
        Path path = tempAttachmentFile;
        if (path == null) {
            return;
        }
        try {
            Files.deleteIfExists(path);
            tempAttachmentFile = null;
        } catch (IOException e) {
            if (failure != null) {
                failure.addSuppressed(e);
            }
            log.warn(
                    "Failed to delete email temporary attachment file {}; retaining path for a later cleanup attempt",
                    path,
                    e);
        }
    }

    /**
     * Resolves the MIME display filename. The configured value is used only for attachment metadata
     * and is never opened as a local file path.
     */
    private String resolveAttachmentDisplayName(String attachmentName) {
        if (attachmentName == null || attachmentName.trim().isEmpty()) {
            return EmailSinkOptions.EMAIL_ATTACHMENT_NAME.defaultValue();
        }
        return attachmentName;
    }
}
