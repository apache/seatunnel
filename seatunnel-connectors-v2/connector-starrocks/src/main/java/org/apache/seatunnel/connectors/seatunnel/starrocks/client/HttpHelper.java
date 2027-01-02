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

package org.apache.seatunnel.connectors.seatunnel.starrocks.client;

import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.connectors.seatunnel.starrocks.config.SinkConfig;

import org.apache.http.HttpEntity;
import org.apache.http.HttpRequestInterceptor;
import org.apache.http.HttpStatus;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpEntityEnclosingRequestBase;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.client.methods.HttpPut;
import org.apache.http.entity.ByteArrayEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.DefaultRedirectStrategy;
import org.apache.http.impl.client.HttpClientBuilder;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.protocol.HTTP;
import org.apache.http.util.EntityUtils;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.URL;
import java.util.HashMap;
import java.util.Map;

@Slf4j
public class HttpHelper {
    private static final int DEFAULT_CONNECT_TIMEOUT = 1000000;

    private SinkConfig sinkConfig;

    public HttpHelper() {}

    public HttpHelper(SinkConfig sinkConfig) {
        this.sinkConfig = sinkConfig;
    }

    public HttpEntity getHttpEntity(CloseableHttpResponse resp) {
        int code = resp.getStatusLine().getStatusCode();
        if (HttpStatus.SC_OK != code) {
            log.warn("Request failed with code:{}", code);
            return null;
        }
        HttpEntity respEntity = resp.getEntity();
        if (null == respEntity) {
            log.warn("Request failed with empty response.");
            return null;
        }
        return respEntity;
    }

    public String doHttpPost(String postUrl, Map<String, String> header, String postBody)
            throws IOException {
        log.info("Executing POST from {}.", postUrl);
        try (CloseableHttpClient httpClient = HttpClients.createDefault()) {
            HttpPost httpPost = new HttpPost(postUrl);
            if (null != header) {
                for (Map.Entry<String, String> entry : header.entrySet()) {
                    httpPost.setHeader(entry.getKey(), String.valueOf(entry.getValue()));
                }
            }
            httpPost.setEntity(new ByteArrayEntity(postBody.getBytes()));
            try (CloseableHttpResponse resp = httpClient.execute(httpPost)) {
                HttpEntity respEntity = getHttpEntity(resp);
                return respEntity != null ? EntityUtils.toString(respEntity, "UTF-8") : null;
            }
        }
    }

    public String doHttpGet(String getUrl) throws IOException {
        log.info("Executing GET from {}.", getUrl);
        try (CloseableHttpClient httpclient = buildHttpClient()) {
            HttpGet httpGet = new HttpGet(getUrl);
            try (CloseableHttpResponse resp = httpclient.execute(httpGet)) {
                HttpEntity respEntity = resp.getEntity();
                if (null == respEntity) {
                    log.warn("Request failed with empty response.");
                    return null;
                }
                return EntityUtils.toString(respEntity);
            }
        }
    }

    public Map<String, Object> doHttpGet(String getUrl, Map<String, String> header)
            throws IOException {
        return doHttpGet(getUrl, header, 0);
    }

    /**
     * Executes a JSON GET request with a caller-provided deadline for connection and response I/O.
     *
     * @param getUrl target URL
     * @param header request headers
     * @param timeoutMs timeout in milliseconds, or zero to preserve the client default
     * @return parsed JSON response, or null when the response has no usable entity
     */
    Map<String, Object> doHttpGet(String getUrl, Map<String, String> header, int timeoutMs)
            throws IOException {
        return doHttpGet(getUrl, header, timeoutMs, timeoutMs);
    }

    @SuppressWarnings("unchecked")
    Map<String, Object> doHttpGet(
            String getUrl, Map<String, String> header, int connectTimeoutMs, int socketTimeoutMs)
            throws IOException {
        log.info("Executing GET from {}.", getUrl);
        try (CloseableHttpClient httpclient = HttpClients.createDefault()) {
            HttpGet httpGet = new HttpGet(getUrl);
            if (connectTimeoutMs > 0 || socketTimeoutMs > 0) {
                RequestConfig.Builder configBuilder = RequestConfig.custom();
                if (connectTimeoutMs > 0) {
                    configBuilder
                            .setConnectTimeout(connectTimeoutMs)
                            .setConnectionRequestTimeout(connectTimeoutMs);
                }
                if (socketTimeoutMs > 0) {
                    configBuilder.setSocketTimeout(socketTimeoutMs);
                }
                httpGet.setConfig(configBuilder.build());
            }
            if (null != header) {
                for (Map.Entry<String, String> entry : header.entrySet()) {
                    httpGet.setHeader(entry.getKey(), String.valueOf(entry.getValue()));
                }
            }
            try (CloseableHttpResponse resp = httpclient.execute(httpGet)) {
                HttpEntity respEntity = getHttpEntity(resp);
                if (null == respEntity) {
                    log.warn("Request failed with empty response.");
                    return null;
                }
                return JsonUtils.parseObject(EntityUtils.toString(respEntity), Map.class);
            }
        }
    }

    public Map<String, Object> doHttpPut(String url, byte[] data, Map<String, String> header)
            throws IOException {
        HttpPut put = new HttpPut(url);
        put.setEntity(new ByteArrayEntity(data));
        return executeStreamLoadRequest(put, header);
    }

    Map<String, Object> doHttpPut(
            String url,
            byte[] data,
            Map<String, String> header,
            int connectTimeoutMs,
            int socketTimeoutMs)
            throws IOException {
        HttpPut put = new HttpPut(url);
        put.setEntity(new ByteArrayEntity(data));
        return executeStreamLoadRequest(put, header, connectTimeoutMs, socketTimeoutMs);
    }

    Map<String, Object> executeStreamLoadRequest(
            HttpEntityEnclosingRequestBase loadRequest, Map<String, String> header)
            throws IOException {
        return executeStreamLoadRequest(loadRequest, header, -1, sinkConfig.getHttpSocketTimeout());
    }

    @SuppressWarnings("unchecked")
    Map<String, Object> executeStreamLoadRequest(
            HttpEntityEnclosingRequestBase loadRequest,
            Map<String, String> header,
            int connectTimeoutMs,
            int socketTimeoutMs)
            throws IOException {
        final HttpClientBuilder httpClientBuilder =
                HttpClients.custom()
                        .addInterceptorFirst(
                                (HttpRequestInterceptor)
                                        (request, context) -> {
                                            // fighting org.apache.http.protocol.RequestContent's
                                            // ProtocolException("Content-Length header already
                                            // present");
                                            request.removeHeaders(HTTP.CONTENT_LEN);
                                        })
                        .setRedirectStrategy(
                                new DefaultRedirectStrategy() {
                                    @Override
                                    protected boolean isRedirectable(String method) {
                                        return true;
                                    }
                                });
        if (sinkConfig.isEnable2PC()) {
            // Replaying a transaction/load request would append the same rows twice.
            httpClientBuilder.disableAutomaticRetries();
        }
        try (CloseableHttpClient httpclient = httpClientBuilder.build()) {
            if (null != header) {
                for (Map.Entry<String, String> entry : header.entrySet()) {
                    loadRequest.setHeader(entry.getKey(), String.valueOf(entry.getValue()));
                }
            }
            RequestConfig.Builder requestConfigBuilder =
                    RequestConfig.custom()
                            .setSocketTimeout(socketTimeoutMs)
                            .setRedirectsEnabled(true);
            if (connectTimeoutMs > 0) {
                requestConfigBuilder
                        .setConnectTimeout(connectTimeoutMs)
                        .setConnectionRequestTimeout(connectTimeoutMs);
            }
            loadRequest.setConfig(requestConfigBuilder.build());
            try (CloseableHttpResponse resp = httpclient.execute(loadRequest)) {
                int code = resp.getStatusLine().getStatusCode();
                if (HttpStatus.SC_OK != code) {
                    String errorText;
                    try {
                        HttpEntity respEntity = resp.getEntity();
                        errorText = EntityUtils.toString(respEntity);
                    } catch (Exception err) {
                        errorText = "find errorText failed: " + err.getMessage();
                    }
                    log.warn("Request failed with code:{}, err:{}", code, errorText);
                    Map<String, Object> errorMap = new HashMap<>();
                    errorMap.put("Status", "Fail");
                    errorMap.put("Message", errorText);
                    return errorMap;
                }
                HttpEntity respEntity = resp.getEntity();
                if (null == respEntity) {
                    log.warn("Request failed with empty response.");
                    return null;
                }
                return JsonUtils.parseObject(EntityUtils.toString(respEntity), Map.class);
            }
        }
    }

    private CloseableHttpClient buildHttpClient() {
        final HttpClientBuilder httpClientBuilder =
                HttpClients.custom()
                        .setRedirectStrategy(
                                new DefaultRedirectStrategy() {
                                    @Override
                                    protected boolean isRedirectable(String method) {
                                        return true;
                                    }
                                });
        return httpClientBuilder.build();
    }

    public boolean tryHttpConnection(String host) {
        return tryHttpConnection(host, DEFAULT_CONNECT_TIMEOUT);
    }

    boolean tryHttpConnection(String host, int connectTimeoutMs) {
        try {
            URL url = new URL(host);
            HttpURLConnection co = (HttpURLConnection) url.openConnection();
            co.setConnectTimeout(connectTimeoutMs);
            co.setReadTimeout(connectTimeoutMs);
            co.connect();
            co.disconnect();
            return true;
        } catch (Exception e1) {
            log.warn("Failed to connect to address:{}", host, e1);
            return false;
        }
    }
}
