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

package org.apache.seatunnel.connectors.doris.sink.committer;

import org.apache.seatunnel.shade.com.fasterxml.jackson.core.type.TypeReference;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.connectors.doris.config.DorisSinkConfig;
import org.apache.seatunnel.connectors.doris.exception.DorisConnectorErrorCode;
import org.apache.seatunnel.connectors.doris.exception.DorisConnectorException;
import org.apache.seatunnel.connectors.doris.sink.HttpPutBuilder;
import org.apache.seatunnel.connectors.doris.sink.LoadStatus;
import org.apache.seatunnel.connectors.doris.util.DorisRedirectExceptionBuilder;
import org.apache.seatunnel.connectors.doris.util.HttpUtil;
import org.apache.seatunnel.connectors.doris.util.ResponseUtil;

import org.apache.commons.codec.binary.Base64;
import org.apache.http.Header;
import org.apache.http.HttpHeaders;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.util.EntityUtils;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.Serializable;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/** The committer to commit transaction. */
@Slf4j
/**
 * Commits the Doris transactions that the writers pre-committed for a checkpoint.
 *
 * <p>It runs as the aggregated committer, so Zeta stores the commit info of each checkpoint with
 * the checkpoint and passes it to {@link #restoreCommit(List)} when the job is restored from that
 * checkpoint.
 */
public class DorisCommitter
        implements SinkAggregatedCommitter<DorisCommitInfo, DorisAggregatedCommitInfo> {
    private static final String COMMIT_PATTERN = "http://%s/api/%s/_stream_load_2pc";
    private static final String LOAD_STATE_PATTERN = "http://%s/api/%s/get_load_state?label=%s";
    private static final int HTTP_OK = 200;
    private static final int HTTP_TEMPORARY_REDIRECT = 307;
    private static final String LOAD_STATE_VISIBLE = "VISIBLE";
    private static final String LOAD_STATE_ABORTED = "ABORTED";
    private static final String LOAD_STATE_CANCELLED = "CANCELLED";
    // Zeta serializes the committer with its task, so the client is created where it runs.
    private transient CloseableHttpClient httpClient;
    private final DorisSinkConfig dorisSinkConfig;
    private final int maxRetry;
    private final long visibilityTimeoutMs;
    private final RetrySleeper retrySleeper;

    public DorisCommitter(DorisSinkConfig dorisSinkConfig) {
        this(dorisSinkConfig, null, DorisCommitter::sleepBeforeRetry);
    }

    public DorisCommitter(DorisSinkConfig dorisSinkConfig, CloseableHttpClient client) {
        this(dorisSinkConfig, client, DorisCommitter::sleepBeforeRetry);
    }

    DorisCommitter(
            DorisSinkConfig dorisSinkConfig,
            CloseableHttpClient client,
            RetrySleeper retrySleeper) {
        this.dorisSinkConfig = dorisSinkConfig;
        this.httpClient = client;
        this.maxRetry = dorisSinkConfig.getMaxRetries();
        this.visibilityTimeoutMs = dorisSinkConfig.getVisibilityTimeoutMs();
        this.retrySleeper = retrySleeper;
    }

    @Override
    public List<DorisAggregatedCommitInfo> commit(
            List<DorisAggregatedCommitInfo> aggregatedCommitInfos) throws IOException {
        for (DorisCommitInfo commitInfo : flatten(aggregatedCommitInfos)) {
            commitTransaction(commitInfo);
        }
        return Collections.emptyList();
    }

    /**
     * Commits the pre-committed transactions of a restored checkpoint again.
     *
     * <p>{@link #commit(List)} accepts a transaction that Doris reports as committed and then waits
     * until its load label is VISIBLE, so a transaction committed before the restore passes. An
     * aborted or cancelled transaction makes it throw. Doris removes a finished transaction and its
     * label together once they expire, and then reports the transaction as not found, so it cannot
     * tell whether the transaction was committed or aborted. That also makes it throw, so the
     * restore fails instead of moving past rows that may not be visible.
     */
    @Override
    public List<DorisAggregatedCommitInfo> restoreCommit(
            List<DorisAggregatedCommitInfo> aggregatedCommitInfos) throws IOException {
        for (DorisCommitInfo commitInfo : flatten(aggregatedCommitInfos)) {
            try {
                commitTransaction(commitInfo);
            } catch (DorisConnectorException e) {
                if (!isTransactionNotFound(commitInfo, e)) {
                    throw e;
                }
                throw new DorisConnectorException(
                        DorisConnectorErrorCode.COMMIT_FAILED,
                        "Doris transaction "
                                + commitInfo.getTxbID()
                                + " (label "
                                + commitInfo.getLabel()
                                + ") of the restored checkpoint is no longer known to Doris, so "
                                + "it is unknown whether it was committed or aborted. Start the "
                                + "job without this checkpoint once its rows are checked in Doris",
                        e);
            }
        }
        return Collections.emptyList();
    }

    /** Doris answers {@code transaction [<id>] not found} for a transaction it does not know. */
    private static boolean isTransactionNotFound(
            DorisCommitInfo commitInfo, DorisConnectorException e) {
        return e.getSeaTunnelErrorCode() == DorisConnectorErrorCode.COMMIT_FAILED
                && e.getMessage() != null
                && e.getMessage().contains("transaction [" + commitInfo.getTxbID() + "] not found");
    }

    @Override
    public DorisAggregatedCommitInfo combine(List<DorisCommitInfo> commitInfos) {
        return new DorisAggregatedCommitInfo(new ArrayList<>(commitInfos));
    }

    @Override
    public void abort(List<DorisAggregatedCommitInfo> aggregatedCommitInfos) throws IOException {
        for (DorisCommitInfo commitInfo : flatten(aggregatedCommitInfos)) {
            abortTransaction(commitInfo);
        }
    }

    @Override
    public void close() throws IOException {
        if (httpClient != null) {
            httpClient.close();
            httpClient = null;
        }
    }

    /**
     * {@code SinkAggregatedCommitterTask} passes {@code null} to {@link #abort(List)} for a
     * checkpoint without commit info.
     */
    private static List<DorisCommitInfo> flatten(
            List<DorisAggregatedCommitInfo> aggregatedCommitInfos) {
        if (aggregatedCommitInfos == null) {
            return Collections.emptyList();
        }
        return aggregatedCommitInfos.stream()
                .flatMap(info -> info.getCommitInfos().stream())
                .collect(Collectors.toList());
    }

    private CloseableHttpClient httpClient() {
        if (httpClient == null) {
            httpClient = new HttpUtil().getHttpClient();
        }
        return httpClient;
    }

    private void commitTransaction(DorisCommitInfo committable)
            throws IOException, DorisConnectorException {
        String reasonPhrase = null;
        IOException lastIOException = null;
        DorisConnectorException lastRedirectException = null;
        List<String> retryHosts = resolveFrontendRetryHosts(committable.getHostPort());
        for (int attempt = 0; attempt <= maxRetry; attempt++) {
            String hostPort = retryHosts.get(attempt % retryHosts.size());
            String requestUrl = String.format(COMMIT_PATTERN, hostPort, committable.getDb());
            HttpPutBuilder putBuilder = new HttpPutBuilder();
            putBuilder
                    .setUrl(requestUrl)
                    .baseAuth(dorisSinkConfig.getUsername(), dorisSinkConfig.getPassword())
                    .addCommonHeader()
                    .addTxnId(committable.getTxbID())
                    .setEmptyEntity()
                    .commit();
            CloseableHttpResponse response;
            try {
                response =
                        HttpUtil.executeWithRedirectTracking(
                                httpClient(),
                                putBuilder.build(),
                                requestUrl,
                                dorisSinkConfig.isDirectToBe(),
                                dorisSinkConfig.getEnable2PC(),
                                "commit");
            } catch (DorisConnectorException e) {
                lastRedirectException = e;
                log.error("commit transaction redirect follow-up failed on {}: ", hostPort, e);
                sleepBeforeNextAttempt(attempt);
                continue;
            } catch (IOException e) {
                lastIOException = e;
                log.error("commit transaction failed on {}: ", hostPort, e);
                sleepBeforeNextAttempt(attempt);
                continue;
            }
            try (CloseableHttpResponse closeableResponse = response) {
                int statusCode = closeableResponse.getStatusLine().getStatusCode();
                reasonPhrase = closeableResponse.getStatusLine().getReasonPhrase();
                if (statusCode == HTTP_TEMPORARY_REDIRECT) {
                    Header location = closeableResponse.getFirstHeader("Location");
                    throw new DorisConnectorException(
                            DorisConnectorErrorCode.STREAM_LOAD_FAILED,
                            DorisRedirectExceptionBuilder.build(
                                    requestUrl,
                                    location == null ? null : location.getValue(),
                                    dorisSinkConfig.isDirectToBe(),
                                    dorisSinkConfig.getEnable2PC(),
                                    "commit"));
                }
                if (statusCode != HTTP_OK) {
                    log.warn("commit failed with {}, reason {}", hostPort, reasonPhrase);
                    sleepBeforeNextAttempt(attempt);
                    continue;
                }
                handleCommitSuccess(committable, hostPort, closeableResponse);
                waitUntilLoadVisible(committable, retryHosts);
                return;
            }
        }

        if (lastRedirectException != null) {
            throw lastRedirectException;
        }
        if (lastIOException != null && reasonPhrase == null) {
            throw lastIOException;
        }
        throw new DorisConnectorException(DorisConnectorErrorCode.STREAM_LOAD_FAILED, reasonPhrase);
    }

    private void abortTransaction(DorisCommitInfo committable)
            throws IOException, DorisConnectorException {
        List<String> retryHosts = resolveFrontendRetryHosts(committable.getHostPort());
        String responseStatus = null;
        IOException lastIOException = null;
        DorisConnectorException lastRedirectException = null;
        for (int attempt = 0; attempt <= maxRetry; attempt++) {
            String hostPort = retryHosts.get(attempt % retryHosts.size());
            String requestUrl = String.format(COMMIT_PATTERN, hostPort, committable.getDb());
            HttpPutBuilder builder = new HttpPutBuilder();
            builder.setUrl(requestUrl)
                    .baseAuth(dorisSinkConfig.getUsername(), dorisSinkConfig.getPassword())
                    .addCommonHeader()
                    .addTxnId(committable.getTxbID())
                    .setEmptyEntity()
                    .abort();
            CloseableHttpResponse response;
            try {
                response =
                        HttpUtil.executeWithRedirectTracking(
                                httpClient(),
                                builder.build(),
                                requestUrl,
                                dorisSinkConfig.isDirectToBe(),
                                dorisSinkConfig.getEnable2PC(),
                                "abort");
            } catch (DorisConnectorException e) {
                lastRedirectException = e;
                log.error("abort transaction redirect follow-up failed on {}: ", hostPort, e);
                sleepBeforeNextAttempt(attempt);
                continue;
            } catch (IOException e) {
                lastIOException = e;
                log.error("abort transaction failed on {}: ", hostPort, e);
                sleepBeforeNextAttempt(attempt);
                continue;
            }
            try (CloseableHttpResponse closeableResponse = response) {
                int statusCode = closeableResponse.getStatusLine().getStatusCode();
                responseStatus = closeableResponse.getStatusLine().toString();
                if (statusCode == HTTP_TEMPORARY_REDIRECT) {
                    Header location = closeableResponse.getFirstHeader("Location");
                    throw new DorisConnectorException(
                            DorisConnectorErrorCode.STREAM_LOAD_FAILED,
                            DorisRedirectExceptionBuilder.build(
                                    requestUrl,
                                    location == null ? null : location.getValue(),
                                    dorisSinkConfig.isDirectToBe(),
                                    dorisSinkConfig.getEnable2PC(),
                                    "abort"));
                }
                if (statusCode != HTTP_OK || closeableResponse.getEntity() == null) {
                    log.warn(
                            "abort transaction response: {}",
                            closeableResponse.getStatusLine().toString());
                    sleepBeforeNextAttempt(attempt);
                    continue;
                }
                handleAbortSuccess(committable, closeableResponse);
                return;
            }
        }
        if (lastRedirectException != null) {
            throw lastRedirectException;
        }
        if (lastIOException != null && responseStatus == null) {
            throw lastIOException;
        }
        throw new DorisConnectorException(
                DorisConnectorErrorCode.STREAM_LOAD_FAILED,
                responseStatus == null
                        ? "Fail to abort transaction "
                                + committable.getTxbID()
                                + " with frontends "
                                + dorisSinkConfig.getFrontends()
                        : responseStatus);
    }

    private void handleCommitSuccess(
            DorisCommitInfo committable, String hostPort, CloseableHttpResponse response)
            throws IOException {
        ObjectMapper mapper = new ObjectMapper();
        if (response.getEntity() != null) {
            String loadResult = EntityUtils.toString(response.getEntity());
            Map<String, String> res =
                    mapper.readValue(loadResult, new TypeReference<HashMap<String, String>>() {});
            if (!LoadStatus.SUCCESS.equals(res.get("status"))
                    && !ResponseUtil.isCommitted(res.get("msg"))) {
                log.error(
                        "commit transaction error url:{},TxnId:{},result:{}",
                        String.format(COMMIT_PATTERN, hostPort, committable.getDb()),
                        committable.getTxbID(),
                        loadResult);
                throw new DorisConnectorException(
                        DorisConnectorErrorCode.COMMIT_FAILED, loadResult);
            } else {
                log.info("load result {}", loadResult);
            }
        }
    }

    /**
     * Waits until the 2PC load is visible before reporting the checkpoint as committed. Bounded by
     * {@link DorisSinkConfig#getVisibilityTimeoutMs()} so a stuck or unknown state cannot block the
     * checkpoint forever; ABORTED / CANCELLED remain terminal failures.
     */
    private void waitUntilLoadVisible(DorisCommitInfo committable, List<String> retryHosts)
            throws IOException {
        if (committable.getLabel() == null) {
            log.warn(
                    "Skip waiting for Doris load visibility because the restored commit info has no label. txnId: {}",
                    committable.getTxbID());
            return;
        }

        long deadlineNanos = System.nanoTime() + visibilityTimeoutMs * 1_000_000L;
        int attempt = 0;
        while (true) {
            String hostPort = retryHosts.get(attempt % retryHosts.size());
            try {
                if (isLoadVisible(committable, hostPort)) {
                    return;
                }
            } catch (DorisConnectorException e) {
                throw e;
            } catch (IOException e) {
                log.warn(
                        "Failed to get Doris load state for label {} from {}. Retrying.",
                        committable.getLabel(),
                        hostPort,
                        e);
            }
            if (System.nanoTime() >= deadlineNanos) {
                throw new DorisConnectorException(
                        DorisConnectorErrorCode.COMMIT_FAILED,
                        "Timed out after "
                                + visibilityTimeoutMs
                                + "ms waiting for Doris load label "
                                + committable.getLabel()
                                + " to reach VISIBLE state.");
            }
            retrySleeper.sleep(Math.min(++attempt, 5));
        }
    }

    private boolean isLoadVisible(DorisCommitInfo committable, String hostPort) throws IOException {
        String encodedLabel =
                URLEncoder.encode(committable.getLabel(), StandardCharsets.UTF_8.name());
        String requestUrl =
                String.format(LOAD_STATE_PATTERN, hostPort, committable.getDb(), encodedLabel);
        HttpGet get = new HttpGet(requestUrl);
        String authInfo = dorisSinkConfig.getUsername() + ":" + dorisSinkConfig.getPassword();
        get.setHeader(
                HttpHeaders.AUTHORIZATION,
                "Basic "
                        + new String(
                                Base64.encodeBase64(authInfo.getBytes(StandardCharsets.UTF_8)),
                                StandardCharsets.UTF_8));
        try (CloseableHttpResponse response =
                HttpUtil.executeWithRedirectTracking(
                        httpClient(),
                        get,
                        requestUrl,
                        dorisSinkConfig.isDirectToBe(),
                        dorisSinkConfig.getEnable2PC(),
                        "get-load-state")) {
            if (response.getStatusLine().getStatusCode() != HTTP_OK
                    || response.getEntity() == null) {
                throw new IOException(
                        "Failed to get Doris load state, response: " + response.getStatusLine());
            }
            String responseBody = EntityUtils.toString(response.getEntity());
            Map<String, Object> result =
                    new ObjectMapper()
                            .readValue(
                                    responseBody, new TypeReference<HashMap<String, Object>>() {});
            String loadState = String.valueOf(result.get("data"));
            if (LOAD_STATE_VISIBLE.equalsIgnoreCase(loadState)) {
                log.info("Doris load label {} is visible", committable.getLabel());
                return true;
            }
            if (LOAD_STATE_ABORTED.equalsIgnoreCase(loadState)
                    || LOAD_STATE_CANCELLED.equalsIgnoreCase(loadState)) {
                throw new DorisConnectorException(
                        DorisConnectorErrorCode.COMMIT_FAILED,
                        "Doris load label "
                                + committable.getLabel()
                                + " reached terminal state "
                                + loadState);
            }
            log.info("Doris load label {} is in state {}", committable.getLabel(), loadState);
            return false;
        }
    }

    private void sleepBeforeNextAttempt(int attempt) throws IOException {
        if (attempt < maxRetry) {
            retrySleeper.sleep(attempt + 1);
        }
    }

    private static void sleepBeforeRetry(int retry) throws IOException {
        try {
            int shift = Math.min(Math.max(retry - 1, 0), 4);
            Thread.sleep(1000L * (1L << shift));
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted during Doris retry backoff", ie);
        }
    }

    private void handleAbortSuccess(DorisCommitInfo committable, CloseableHttpResponse response)
            throws IOException {
        ObjectMapper mapper = new ObjectMapper();
        String loadResult = EntityUtils.toString(response.getEntity());
        Map<String, String> res =
                mapper.readValue(loadResult, new TypeReference<HashMap<String, String>>() {});
        if (!LoadStatus.SUCCESS.equals(res.get("status"))) {
            if (ResponseUtil.isCommitted(res.get("msg"))) {
                throw new DorisConnectorException(
                        DorisConnectorErrorCode.STREAM_LOAD_FAILED,
                        "try abort committed transaction, " + "do you recover from old savepoint?");
            }
            log.warn(
                    "Fail to abort transaction. txnId: {}, error: {}",
                    committable.getTxbID(),
                    res.get("msg"));
        }
    }

    private List<String> resolveFrontendRetryHosts(String preferredHostPort) {
        List<String> hosts = new ArrayList<>();
        hosts.add(preferredHostPort);
        Arrays.stream(dorisSinkConfig.getFrontends().split(","))
                .map(String::trim)
                .filter(host -> !host.isEmpty())
                .filter(host -> !host.equals(preferredHostPort))
                .forEach(hosts::add);
        return hosts;
    }

    @FunctionalInterface
    interface RetrySleeper extends Serializable {
        void sleep(int retry) throws IOException;
    }
}
