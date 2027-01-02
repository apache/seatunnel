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
package org.apache.seatunnel.connectors.seatunnel.ebayfinance;

import org.apache.http.HttpRequest;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.Signature;
import java.security.interfaces.RSAPrivateKey;
import java.security.spec.PKCS8EncodedKeySpec;
import java.time.Instant;
import java.util.Base64;

/**
 * Signs native finance GET requests using an operator-provided RSA keypair on Java 11.
 *
 * <p>No provider key is created, registered, downloaded or installed in a global security provider.
 */
final class EbayFinanceSignature {
    private final RSAPrivateKey key;
    private final String jwe;

    EbayFinanceSignature(EbayFinanceConfig config) {
        key = config.signingPrivateKey == null ? null : privateKey(config.signingPrivateKey);
        jwe = config.signingKeyJwe;
    }

    static void validate(String pem, String jwe) {
        if (jwe.length() > 16384 || !jwe.matches("[A-Za-z0-9_-]+(?:\\.[A-Za-z0-9_-]*){4}"))
            throw EbayFinanceConfig.invalid("signing_key_jwe");
        privateKey(pem);
    }

    private static RSAPrivateKey privateKey(String pem) {
        if (pem.length() > 16384) throw EbayFinanceConfig.invalid("signing_private_key");
        try {
            String value =
                    pem.replace("-----BEGIN PRIVATE KEY-----", "")
                            .replace("-----END PRIVATE KEY-----", "")
                            .replaceAll("\\s+", "");
            RSAPrivateKey key =
                    (RSAPrivateKey)
                            KeyFactory.getInstance("RSA")
                                    .generatePrivate(
                                            new PKCS8EncodedKeySpec(
                                                    Base64.getDecoder().decode(value)));
            if (key.getModulus().bitLength() < 2048 || key.getModulus().bitLength() > 8192)
                throw EbayFinanceConfig.invalid("signing_private_key RSA size");
            return key;
        } catch (GeneralSecurityException | IllegalArgumentException | ClassCastException invalid) {
            throw EbayFinanceConfig.invalid("signing_private_key");
        }
    }

    /**
     * Recomputes the signature for every attempt, including its creation time.
     *
     * <p>The provider's no-body GET profile covers the key, method, path and authority.
     */
    void sign(HttpRequest request, String host, String path) {
        if (key == null) return;
        String parameters =
                "(\"x-ebay-signature-key\" \"@method\" \"@path\" \"@authority\");created="
                        + Instant.now().getEpochSecond();
        String base =
                "\"x-ebay-signature-key\": "
                        + jwe
                        + "\n\"@method\": GET\n\"@path\": "
                        + path
                        + "\n\"@authority\": "
                        + host
                        + "\n\"@signature-params\": "
                        + parameters;
        try {
            Signature signature = Signature.getInstance("SHA256withRSA");
            signature.initSign(key);
            signature.update(base.getBytes(StandardCharsets.US_ASCII));
            request.addHeader("x-ebay-signature-key", jwe);
            request.addHeader("Signature-Input", "sig1=" + parameters);
            request.addHeader(
                    "Signature",
                    "sig1=:" + Base64.getEncoder().encodeToString(signature.sign()) + ":");
        } catch (GeneralSecurityException invalid) {
            throw new EbayFinanceException("cannot sign the finance request");
        }
    }
}
