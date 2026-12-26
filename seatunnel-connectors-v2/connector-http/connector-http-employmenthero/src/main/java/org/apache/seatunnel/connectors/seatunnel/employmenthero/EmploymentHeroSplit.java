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
package org.apache.seatunnel.connectors.seatunnel.employmenthero;

import org.apache.seatunnel.api.source.SourceSplit;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Captures bounded discovered relationships and exact publication coordinates without credentials.
 *
 * <p>Discovery updates are committed only together with their fully published page transition.
 */
final class EmploymentHeroSplit implements SourceSplit {
    private static final long serialVersionUID = 1L;
    final String scope;
    List<String> organisations = new ArrayList<>(), employees = new ArrayList<>();
    int resourceIndex, parentIndex, pageCount, pageNumber = 1, row;
    String digest;

    EmploymentHeroSplit(String scope) {
        this.scope = scope;
    }

    @Override
    public String splitId() {
        return "employmenthero-account-scan";
    }

    String organisation(EmploymentHeroConfig config) {
        EmploymentHeroResource r = config.scanResources.get(resourceIndex);
        return r.level == 0
                ? null
                : r.level == 1
                        ? organisations.get(parentIndex)
                        : employees.get(parentIndex).substring(0, 36);
    }

    String employee(EmploymentHeroConfig config) {
        return config.scanResources.get(resourceIndex).level == 2
                ? employees.get(parentIndex).substring(37)
                : null;
    }

    int parentCount(EmploymentHeroConfig config) {
        int level = config.scanResources.get(resourceIndex).level;
        return level == 0 ? 1 : level == 1 ? organisations.size() : employees.size();
    }

    void skipEmptyParents(EmploymentHeroConfig config) {
        while (resourceIndex < config.scanResources.size() && parentIndex >= parentCount(config)) {
            ++resourceIndex;
            parentIndex = 0;
        }
    }
    /**
     * Rejects changed scope, invalid discovered relationships and inconsistent recovery positions.
     *
     * <p>The size cap applies to both discovery lists before any restored request starts.
     */
    void validate(EmploymentHeroConfig config) {
        if (!config.scope.equals(scope)
                || organisations == null
                || employees == null
                || organisations.size() > config.maxSubjects - employees.size()
                || resourceIndex < 0
                || resourceIndex > config.scanResources.size()
                || parentIndex < 0
                || pageCount < 0
                || pageCount > config.maxPages
                || pageNumber < 1
                || row < 0
                || row >= config.pageSize
                || digest != null && !digest.matches("[A-Za-z0-9_-]{43}")
                || (row == 0) != (digest == null))
            throw EmploymentHeroConfig.invalid("checkpoint scope or position");
        Set<String> orgs = new HashSet<>();
        for (String org : organisations)
            if (!EmploymentHeroConfig.identifier(org).equals(org) || !orgs.add(org))
                throw EmploymentHeroConfig.invalid("checkpoint organisation");
        Set<String> pairs = new HashSet<>();
        for (String pair : employees) {
            if (pair == null
                    || pair.length() != 73
                    || pair.charAt(36) != '/'
                    || !orgs.contains(pair.substring(0, 36))
                    || !EmploymentHeroConfig.identifier(pair.substring(37))
                            .equals(pair.substring(37))
                    || !pairs.add(pair))
                throw EmploymentHeroConfig.invalid("checkpoint employee relationship");
        }
        if (resourceIndex == config.scanResources.size()) {
            if (parentIndex != 0 || pageCount != 0 || pageNumber != 1 || row != 0)
                throw EmploymentHeroConfig.invalid("terminal checkpoint");
        } else if (parentIndex >= parentCount(config) || pageNumber != (long) pageCount + 1)
            throw EmploymentHeroConfig.invalid("checkpoint parent or page");
    }

    EmploymentHeroSplit copy() {
        EmploymentHeroSplit copy = new EmploymentHeroSplit(scope);
        copy.organisations = new ArrayList<>(organisations);
        copy.employees = new ArrayList<>(employees);
        copy.resourceIndex = resourceIndex;
        copy.parentIndex = parentIndex;
        copy.pageCount = pageCount;
        copy.pageNumber = pageNumber;
        copy.row = row;
        copy.digest = digest;
        return copy;
    }
}
