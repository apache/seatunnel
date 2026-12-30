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

package org.apache.seatunnel.connectors.seatunnel.http.client;

import org.apache.seatunnel.shade.com.google.common.base.Strings;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;
import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;
import org.apache.seatunnel.shade.org.apache.commons.lang3.exception.ExceptionUtils;

import org.apache.seatunnel.common.utils.JsonUtils;
import org.apache.seatunnel.connectors.seatunnel.http.config.HttpParameter;
import org.apache.seatunnel.connectors.seatunnel.http.config.HttpSourceOptions;

import org.apache.commons.collections4.MapUtils;
import org.apache.http.HttpStatus;
import org.apache.http.NameValuePair;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.entity.UrlEncodedFormEntity;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpDelete;
import org.apache.http.client.methods.HttpEntityEnclosingRequestBase;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.client.methods.HttpPut;
import org.apache.http.client.methods.HttpRequestBase;
import org.apache.http.client.utils.URIBuilder;
import org.apache.http.entity.ByteArrayEntity;
import org.apache.http.entity.ContentType;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.message.BasicNameValuePair;
import org.apache.http.protocol.HTTP;
import org.apache.http.util.EntityUtils;

import com.github.rholder.retry.Attempt;
import com.github.rholder.retry.RetryListener;
import com.github.rholder.retry.Retryer;
import com.github.rholder.retry.RetryerBuilder;
import com.github.rholder.retry.StopStrategies;
import com.github.rholder.retry.WaitStrategies;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.UnsupportedEncodingException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Slf4j
public class HttpClientProvider implements AutoCloseable {
    private static final String ENCODING = "UTF-8";
    private static final String APPLICATION_JSON = "application/json";
    private static final String APPLICATION_FORM = "application/x-www-form-urlencoded";
    private static final int INITIAL_CAPACITY = 16;
    private RequestConfig requestConfig;
    private final CloseableHttpClient httpClient;
    private final Retryer<CloseableHttpResponse> retryer;

    public HttpClientProvider(HttpParameter httpParameter) {
        this(httpParameter, null);
    }

    /**
     * @param requestPacer optional hook run before every wire attempt, including automatic
     *     transport retries inside the HTTP client and retries by this provider, so callers can
     *     enforce a per-request rate limit that no retry path can bypass.
     */
    public HttpClientProvider(HttpParameter httpParameter, Runnable requestPacer) {
        this.httpClient =
                requestPacer == null
                        ? HttpClients.createDefault()
                        : HttpClients.custom()
                                .addInterceptorFirst(
                                        (org.apache.http.HttpRequestInterceptor)
                                                (request, context) -> requestPacer.run())
                                .build();
        this.retryer = buildRetryer(httpParameter);
        this.requestConfig =
                RequestConfig.custom()
                        .setConnectTimeout(httpParameter.getConnectTimeoutMs())
                        .setSocketTimeout(httpParameter.getSocketTimeoutMs())
                        .build();
    }

    private Retryer<CloseableHttpResponse> buildRetryer(HttpParameter httpParameter) {
        if (httpParameter.getRetry() < 1) {
            return RetryerBuilder.<CloseableHttpResponse>newBuilder().build();
        }
        return RetryerBuilder.<CloseableHttpResponse>newBuilder()
                .retryIfException(ex -> ExceptionUtils.indexOfType(ex, IOException.class) != -1)
                .withStopStrategy(StopStrategies.stopAfterAttempt(httpParameter.getRetry()))
                .withWaitStrategy(
                        WaitStrategies.fibonacciWait(
                                httpParameter.getRetryBackoffMultiplierMillis(),
                                httpParameter.getRetryBackoffMaxMillis(),
                                TimeUnit.MILLISECONDS))
                .withRetryListener(
                        new RetryListener() {
                            @Override
                            public <V> void onRetry(Attempt<V> attempt) {
                                if (attempt.hasException()) {
                                    log.warn(
                                            String.format(
                                                    "[%d] request http failed",
                                                    attempt.getAttemptNumber()),
                                            attempt.getExceptionCause());
                                }
                            }
                        })
                .build();
    }

    public HttpResponse execute(
            String url,
            String method,
            Map<String, String> headers,
            Map<String, String> params,
            String body,
            boolean keepParamsAsForm)
            throws Exception {
        // convert method option to uppercase
        method = method.toUpperCase(Locale.ROOT);

        // Preserve a configured POST body verbatim. Parsing it as HOCON and serializing the
        // resulting map again flattens nested JSON keys (for example, data.type becomes
        // data->type) before the request is sent. This only applies when the caller did not
        // explicitly request a form-encoded body via Content-Type, in which case the legacy
        // HOCON-to-form-parameter conversion below must still run to keep existing jobs
        // (which configure a JSON-shaped body together with Content-Type
        // application/x-www-form-urlencoded) working.
        if (HttpPost.METHOD_NAME.equals(method)
                && !keepParamsAsForm
                && !Strings.isNullOrEmpty(body)
                && !isFormContentType(headers)) {
            return doPost(url, headers, params, body);
        }

        Map<String, Object> bodyMap = new HashMap<>();
        // If body is set but bodyMap is not, convert body to bodyMap
        if (!Strings.isNullOrEmpty(body)) {
            bodyMap =
                    ConfigFactory.parseString(body).entrySet().stream()
                            .collect(
                                    Collectors.toMap(
                                            Map.Entry::getKey,
                                            entry -> entry.getValue().unwrapped(),
                                            (v1, v2) -> v2));
        }

        // Keep the original post  logic
        if (HttpPost.METHOD_NAME.equals(method) && keepParamsAsForm) {
            // Compatible with old versions
            if (MapUtils.isNotEmpty(params)) {
                headers = MapUtils.isEmpty(headers) ? new HashMap<>() : headers;
                headers.putIfAbsent(HTTP.CONTENT_TYPE, APPLICATION_FORM);
            }
            if (MapUtils.isEmpty(bodyMap)) {
                bodyMap = new HashMap<>();
            }
            bodyMap.putAll(params);
            return doPost(url, headers, Collections.emptyMap(), bodyMap);
        }
        if (HttpPost.METHOD_NAME.equals(method)) {
            // Create access address
            return doPost(url, headers, params, bodyMap);
        }
        if (HttpGet.METHOD_NAME.equals(method)) {
            return doGet(url, headers, params);
        }
        if (HttpPut.METHOD_NAME.equals(method)) {
            return doPut(url, params);
        }
        if (HttpDelete.METHOD_NAME.equals(method)) {
            return doDelete(url, params);
        }
        // if http method that user assigned is not support by http provider, default do get
        return doGet(url, headers, params);
    }

    public HttpResponse executeBinary(
            String url,
            String method,
            Map<String, String> headers,
            Map<String, String> params,
            String body,
            boolean keepParamsAsForm)
            throws Exception {
        method = method.toUpperCase(Locale.ROOT);
        if (HttpGet.METHOD_NAME.equals(method)) {
            URIBuilder uriBuilder = new URIBuilder(url);
            addParameters(uriBuilder, params);
            HttpGet httpGet = new HttpGet(uriBuilder.build());
            httpGet.setConfig(requestConfig);
            addHeaders(httpGet, headers);
            return getResponseBinary(httpGet);
        }
        if (HttpPost.METHOD_NAME.equals(method)) {
            if (keepParamsAsForm) {
                return doPostBinary(url, headers, params, body);
            }
            HttpPost httpPost = new HttpPost(url);
            httpPost.setConfig(requestConfig);
            addHeaders(httpPost, headers);
            if (!Strings.isNullOrEmpty(body)) {
                httpPost.setEntity(new StringEntity(body, ContentType.APPLICATION_JSON));
            } else {
                addParameters(httpPost, params);
            }
            return getResponseBinary(httpPost);
        }
        // fallback to GET for other methods
        URIBuilder uriBuilder = new URIBuilder(url);
        addParameters(uriBuilder, params);
        HttpGet httpGet = new HttpGet(uriBuilder.build());
        httpGet.setConfig(requestConfig);
        addHeaders(httpGet, headers);
        return getResponseBinary(httpGet);
    }

    private HttpResponse doPostBinary(
            String url, Map<String, String> headers, Map<String, String> params, String body)
            throws Exception {
        Map<String, Object> bodyMap = new HashMap<>();
        if (!Strings.isNullOrEmpty(body)) {
            bodyMap =
                    ConfigFactory.parseString(body).entrySet().stream()
                            .collect(
                                    Collectors.toMap(
                                            Map.Entry::getKey,
                                            entry -> entry.getValue().unwrapped(),
                                            (v1, v2) -> v2));
        }
        if (MapUtils.isNotEmpty(params)) {
            headers = MapUtils.isEmpty(headers) ? new HashMap<>() : headers;
            headers.putIfAbsent(HTTP.CONTENT_TYPE, APPLICATION_FORM);
        }
        if (MapUtils.isEmpty(bodyMap)) {
            bodyMap = new HashMap<>();
        }
        bodyMap.putAll(params);
        URIBuilder uriBuilder = new URIBuilder(url);
        HttpPost httpPost = new HttpPost(uriBuilder.build());
        httpPost.setConfig(requestConfig);
        addHeaders(httpPost, headers);
        addBody(httpPost, bodyMap);
        return getResponseBinary(httpPost);
    }

    /**
     * Streams binary response directly in chunks without buffering the entire body. The consumer is
     * called once per chunk with a SeaTunnelRow containing (byte[] data, String filename, long
     * partIndex).
     */
    public int executeBinaryStreaming(
            String url,
            String method,
            Map<String, String> headers,
            Map<String, String> params,
            String body,
            boolean keepParamsAsForm,
            long chunkSize,
            String urlForFilename,
            java.util.function.Consumer<Object[]> chunkConsumer)
            throws Exception {
        int bufferSize = HttpSourceOptions.validateBinaryChunkSize(chunkSize);
        HttpRequestBase request =
                buildRequest(url, method, headers, params, body, keepParamsAsForm);
        try (CloseableHttpResponse response = retryWithException(request)) {
            if (response == null
                    || response.getStatusLine() == null
                    || response.getStatusLine().getStatusCode() >= 300) {
                int code =
                        response != null && response.getStatusLine() != null
                                ? response.getStatusLine().getStatusCode()
                                : HttpStatus.SC_INTERNAL_SERVER_ERROR;
                return code;
            }

            if (response.getEntity() == null) {
                return response.getStatusLine().getStatusCode();
            }

            String contentDisposition = null;
            if (response.getFirstHeader("Content-Disposition") != null) {
                contentDisposition = response.getFirstHeader("Content-Disposition").getValue();
            }
            String filename =
                    org.apache.seatunnel.connectors.seatunnel.http.source.FilenameExtractor.extract(
                            contentDisposition, urlForFilename);

            try (java.io.InputStream in = response.getEntity().getContent()) {
                byte[] buffer = new byte[bufferSize];
                long partIndex = 0;
                int bytesRead;
                while ((bytesRead = in.read(buffer)) > 0) {
                    byte[] chunk = new byte[bytesRead];
                    System.arraycopy(buffer, 0, chunk, 0, bytesRead);
                    chunkConsumer.accept(new Object[] {chunk, filename, partIndex});
                    partIndex++;
                }
            }
            return response.getStatusLine().getStatusCode();
        }
    }

    private HttpRequestBase buildRequest(
            String url,
            String method,
            Map<String, String> headers,
            Map<String, String> params,
            String body,
            boolean keepParamsAsForm)
            throws Exception {
        method = method.toUpperCase(Locale.ROOT);
        if (HttpGet.METHOD_NAME.equals(method)) {
            URIBuilder uriBuilder = new URIBuilder(url);
            addParameters(uriBuilder, params);
            HttpGet httpGet = new HttpGet(uriBuilder.build());
            httpGet.setConfig(requestConfig);
            addHeaders(httpGet, headers);
            return httpGet;
        }
        if (HttpPost.METHOD_NAME.equals(method)) {
            HttpPost httpPost = new HttpPost(url);
            httpPost.setConfig(requestConfig);
            if (keepParamsAsForm) {
                Map<String, Object> bodyMap = new HashMap<>();
                if (!Strings.isNullOrEmpty(body)) {
                    bodyMap =
                            ConfigFactory.parseString(body).entrySet().stream()
                                    .collect(
                                            Collectors.toMap(
                                                    Map.Entry::getKey,
                                                    entry -> entry.getValue().unwrapped(),
                                                    (v1, v2) -> v2));
                }
                if (MapUtils.isNotEmpty(params)) {
                    headers = MapUtils.isEmpty(headers) ? new HashMap<>() : headers;
                    headers.putIfAbsent(HTTP.CONTENT_TYPE, APPLICATION_FORM);
                }
                if (MapUtils.isEmpty(bodyMap)) {
                    bodyMap = new HashMap<>();
                }
                bodyMap.putAll(params);
                addHeaders(httpPost, headers);
                addBody(httpPost, bodyMap);
            } else {
                addHeaders(httpPost, headers);
                if (!Strings.isNullOrEmpty(body)) {
                    httpPost.setEntity(new StringEntity(body, ContentType.APPLICATION_JSON));
                } else {
                    addParameters(httpPost, params);
                }
            }
            return httpPost;
        }
        // fallback to GET for other methods
        URIBuilder uriBuilder = new URIBuilder(url);
        addParameters(uriBuilder, params);
        HttpGet httpGet = new HttpGet(uriBuilder.build());
        httpGet.setConfig(requestConfig);
        addHeaders(httpGet, headers);
        return httpGet;
    }

    /**
     * Send a get request without request headers and request parameters
     *
     * @param url request address
     * @return http response result
     * @throws Exception information
     */
    public HttpResponse doGet(String url) throws Exception {
        return doGet(url, Collections.emptyMap(), Collections.emptyMap());
    }

    /**
     * Send a get request with request parameters
     *
     * @param url request address
     * @param params request parameter map
     * @return http response result
     * @throws Exception information
     */
    public HttpResponse doGet(String url, Map<String, String> params) throws Exception {
        return doGet(url, Collections.emptyMap(), params);
    }

    /**
     * Send a get request with request headers and request parameters
     *
     * @param url request address
     * @param headers request header map
     * @param params request parameter map
     * @return http response result
     * @throws Exception information
     */
    public HttpResponse doGet(String url, Map<String, String> headers, Map<String, String> params)
            throws Exception {
        // Create access address
        URIBuilder uriBuilder = new URIBuilder(url);
        // add parameter to uri
        addParameters(uriBuilder, params);
        // create a new http get
        HttpGet httpGet = new HttpGet(uriBuilder.build());
        // set default request config
        httpGet.setConfig(requestConfig);
        // set request header
        addHeaders(httpGet, headers);
        // return http response
        return getResponse(httpGet);
    }

    /**
     * Send a post request without request headers and request parameters
     *
     * @param url request address
     * @return http response result
     * @throws Exception information
     */
    public HttpResponse doPost(String url) throws Exception {
        return doPost(url, Collections.emptyMap(), Collections.emptyMap());
    }

    /**
     * Send post request with request parameters
     *
     * @param url request address
     * @param params request parameter map
     * @return http response result
     * @throws Exception information
     */
    public HttpResponse doPost(String url, Map<String, String> params) throws Exception {
        return doPost(url, Collections.emptyMap(), params);
    }

    /**
     * Send a post request with request headers and request parameters
     *
     * @param url request address
     * @param headers request header map
     * @param params request parameter map
     * @return http response result
     * @throws Exception information
     */
    public HttpResponse doPost(String url, Map<String, String> headers, Map<String, String> params)
            throws Exception {
        // create a new http get
        HttpPost httpPost = new HttpPost(url);
        // set default request config
        httpPost.setConfig(requestConfig);
        // set request header
        addHeaders(httpPost, headers);
        // set request params
        addParameters(httpPost, params);
        // return http response
        return getResponse(httpPost);
    }

    /**
     * Send a post request with request body and without headers
     *
     * @param url request address
     * @param body request body conetent
     * @return http response result
     * @throws Exception information
     */
    public HttpResponse doPost(String url, String body) throws Exception {
        return doPost(url, Collections.emptyMap(), body);
    }

    /**
     * Send a post request with request headers and request body
     *
     * @param url request address
     * @param headers request header map
     * @param body request body content
     * @return http response result
     * @throws Exception information
     */
    public HttpResponse doPost(String url, Map<String, String> headers, String body)
            throws Exception {
        // create a new http post
        HttpPost httpPost = new HttpPost(url);
        // set default request config
        httpPost.setConfig(requestConfig);
        // set request header
        addHeaders(httpPost, headers);
        // add body in request
        addBody(httpPost, body);
        // return http response
        return getResponse(httpPost);
    }

    private HttpResponse doPost(
            String url, Map<String, String> headers, Map<String, String> params, String body)
            throws Exception {
        URIBuilder uriBuilder = new URIBuilder(url);
        addParameters(uriBuilder, params);
        return doPost(uriBuilder.build().toString(), headers, body);
    }

    /**
     * Send a post request with request headers and request body
     *
     * @param url request address
     * @param headers request header map
     * @param byteArrayEntity request snappy body content
     * @return http response result
     * @throws Exception information
     */
    public HttpResponse doPost(
            String url, Map<String, String> headers, ByteArrayEntity byteArrayEntity)
            throws Exception {
        // create a new http post
        HttpPost httpPost = new HttpPost(url);
        // set default request config
        httpPost.setConfig(requestConfig);
        // set request header
        addHeaders(httpPost, headers);
        // add body in request
        httpPost.getRequestLine();
        httpPost.setEntity(byteArrayEntity);
        // return http response
        return getResponse(httpPost);
    }

    /**
     * Send a post request with request headers , request parameters and request body
     *
     * @param headers request header map
     * @param params request parameter map
     * @param body request body
     * @return http response result
     * @throws Exception information
     */
    public HttpResponse doPost(
            String url,
            Map<String, String> headers,
            Map<String, String> params,
            Map<String, Object> body)
            throws Exception {
        URIBuilder uriBuilder = new URIBuilder(url);
        // add parameter to uri
        addParameters(uriBuilder, params);
        HttpPost httpPost = new HttpPost(uriBuilder.build());
        // set default request config
        httpPost.setConfig(requestConfig);
        // set request header
        addHeaders(httpPost, headers);
        // add body in request
        addBody(httpPost, body);
        // return http response
        return getResponse(httpPost);
    }

    /**
     * Send a put request without request parameters
     *
     * @param url request address
     * @return http response result
     * @throws Exception information
     */
    public HttpResponse doPut(String url) throws Exception {
        return doPut(url, Collections.emptyMap());
    }

    /**
     * Send a put request with request parameters
     *
     * @param url request address
     * @param params request parameter map
     * @return http response result
     * @throws Exception information
     */
    public HttpResponse doPut(String url, Map<String, String> params) throws Exception {
        // create a new http put
        HttpPut httpPut = new HttpPut(url);
        // set default request config
        httpPut.setConfig(requestConfig);
        // set request params
        addParameters(httpPut, params);
        // return http response
        return getResponse(httpPut);
    }

    /**
     * Send delete request without request parameters
     *
     * @param url request address
     * @return http response result
     * @throws Exception information
     */
    public HttpResponse doDelete(String url) throws Exception {
        // create a new http delete
        HttpDelete httpDelete = new HttpDelete(url);
        // set default request config
        httpDelete.setConfig(requestConfig);
        // return http response
        return getResponse(httpDelete);
    }

    /**
     * Send delete request with request parameters
     *
     * @param url request address
     * @param params request parameter map
     * @return http response result
     * @throws Exception information
     */
    public HttpResponse doDelete(String url, Map<String, String> params) throws Exception {
        if (params == null) {
            params = new HashMap<>(INITIAL_CAPACITY);
        }

        params.put("_method", "delete");
        return doPost(url, params);
    }

    private HttpResponse getResponse(HttpRequestBase request) throws Exception {
        // execute request
        try (CloseableHttpResponse httpResponse = retryWithException(request)) {
            // get return result
            if (httpResponse != null && httpResponse.getStatusLine() != null) {
                String content = "";
                if (httpResponse.getEntity() != null) {
                    content = EntityUtils.toString(httpResponse.getEntity(), ENCODING);
                }
                return new HttpResponse(httpResponse.getStatusLine().getStatusCode(), content);
            }
        }
        return new HttpResponse(HttpStatus.SC_INTERNAL_SERVER_ERROR);
    }

    private HttpResponse getResponseBinary(HttpRequestBase request) throws Exception {
        try (CloseableHttpResponse httpResponse = retryWithException(request)) {
            if (httpResponse != null && httpResponse.getStatusLine() != null) {
                byte[] bodyBytes = null;
                if (httpResponse.getEntity() != null) {
                    bodyBytes = EntityUtils.toByteArray(httpResponse.getEntity());
                }
                String contentDisposition = null;
                if (httpResponse.getFirstHeader("Content-Disposition") != null) {
                    contentDisposition =
                            httpResponse.getFirstHeader("Content-Disposition").getValue();
                }
                return new HttpResponse(
                        httpResponse.getStatusLine().getStatusCode(),
                        bodyBytes,
                        contentDisposition);
            }
        }
        return new HttpResponse(HttpStatus.SC_INTERNAL_SERVER_ERROR);
    }

    private CloseableHttpResponse retryWithException(HttpRequestBase request) throws Exception {
        return retryer.call(() -> httpClient.execute(request));
    }

    private void addParameters(URIBuilder builder, Map<String, String> params) {
        if (Objects.isNull(params) || params.isEmpty()) {
            return;
        }
        params.forEach(builder::setParameter);
    }

    private void addParameters(HttpEntityEnclosingRequestBase request, Map<String, String> params)
            throws UnsupportedEncodingException {
        if (Objects.isNull(params) || params.isEmpty()) {
            return;
        }
        List<NameValuePair> parameters = new ArrayList<>();
        Set<Map.Entry<String, String>> entrySet = params.entrySet();
        for (Map.Entry<String, String> e : entrySet) {
            String name = e.getKey();
            String value = e.getValue();
            NameValuePair pair = new BasicNameValuePair(name, value);
            parameters.add(pair);
        }
        // Set to the request's http object
        request.setEntity(new UrlEncodedFormEntity(parameters, ENCODING));
    }

    private void addHeaders(HttpRequestBase request, Map<String, String> headers) {
        if (Objects.isNull(headers) || headers.isEmpty()) {
            return;
        }
        headers.forEach(request::addHeader);
    }

    private static boolean isFormContentType(Map<String, String> headers) {
        if (MapUtils.isEmpty(headers)) {
            return false;
        }
        return headers.entrySet().stream()
                .filter(entry -> HTTP.CONTENT_TYPE.equalsIgnoreCase(entry.getKey()))
                .map(Map.Entry::getValue)
                .filter(Objects::nonNull)
                .anyMatch(value -> APPLICATION_FORM.equalsIgnoreCase(value.trim()));
    }

    static void addBody(HttpEntityEnclosingRequestBase request, Map<String, Object> body)
            throws UnsupportedEncodingException {
        if (MapUtils.isEmpty(body)) {
            body = new HashMap<>();
        }
        boolean isFormSubmit =
                request.getHeaders(HTTP.CONTENT_TYPE) != null
                        && request.getHeaders(HTTP.CONTENT_TYPE).length > 0
                        && APPLICATION_FORM.equalsIgnoreCase(
                                request.getHeaders(HTTP.CONTENT_TYPE)[0].getValue());
        if (isFormSubmit) {
            if (MapUtils.isNotEmpty(body)) {
                List<NameValuePair> parameters = new ArrayList<>();
                Set<Map.Entry<String, Object>> entrySet = body.entrySet();
                for (Map.Entry<String, Object> e : entrySet) {
                    String name = e.getKey();
                    String value = e.getValue().toString();
                    NameValuePair pair = new BasicNameValuePair(name, value);
                    parameters.add(pair);
                }
                // Set to the request's http object
                request.setEntity(new UrlEncodedFormEntity(parameters, ENCODING));
            }
        } else {
            // if user no define content-type, set default content-type
            if (!request.containsHeader(HTTP.CONTENT_TYPE)) {
                request.addHeader(HTTP.CONTENT_TYPE, APPLICATION_JSON);
            }

            StringEntity entity =
                    new StringEntity(JsonUtils.toJsonString(body), ContentType.APPLICATION_JSON);
            request.setEntity(entity);
        }
    }

    private void addBody(HttpEntityEnclosingRequestBase request, String body) {
        // The caller may have already supplied a Content-Type header via the headers map.
        // We must not append a second Content-Type, otherwise the outgoing request carries
        // duplicate Content-Type headers and the behaviour becomes implementation-defined
        // (RFC 7230 §3.2.2 forbids duplicate non-list headers). Mirror the correct pattern
        // already used by addBody(Map).
        if (StringUtils.isBlank(body)) {
            body = "";
        }

        StringEntity entity = new StringEntity(body, ContentType.APPLICATION_JSON);
        if (!request.containsHeader(HTTP.CONTENT_TYPE)) {
            request.addHeader(HTTP.CONTENT_TYPE, APPLICATION_JSON);
        }
        request.setEntity(entity);
    }

    @Override
    public void close() throws IOException {
        if (Objects.nonNull(httpClient)) {
            httpClient.close();
        }
    }
}
