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

package org.apache.seatunnel.connectors.seatunnel.file.sink.config;

import org.apache.seatunnel.common.exception.CommonErrorCodeDeprecated;
import org.apache.seatunnel.connectors.seatunnel.file.exception.FileConnectorException;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** Resolves file sink columns once per schema, without changing configured directory names. */
public final class FileSinkColumnIndex {
    private static final int AMBIGUOUS = -1;

    private final String[] fields;
    private final Map<String, Integer> exact = new HashMap<>();
    private final Map<String, Integer> folded = new HashMap<>();

    public FileSinkColumnIndex(String[] fields) {
        this.fields = fields;
        for (int i = 0; i < fields.length; i++) {
            String field = fields[i];
            exact.merge(field, i, (first, second) -> AMBIGUOUS);
            folded.merge(field.toLowerCase(Locale.ROOT), i, (first, second) -> AMBIGUOUS);
        }
    }

    /** Returns null for a missing column. Only a unique match may ignore case. */
    public Integer resolve(String name) {
        if (name == null) {
            return null;
        }
        Integer index = exact.get(name);
        if (index == null) {
            index = folded.get(name.toLowerCase(Locale.ROOT));
        }
        if (index != null && index == AMBIGUOUS) {
            throw new FileConnectorException(
                    CommonErrorCodeDeprecated.ILLEGAL_ARGUMENT,
                    "File sink column ["
                            + name
                            + "] is ambiguous. Use the exact input column name.");
        }
        return index;
    }

    /** A case-only fallback must not redirect a dropped column to an existing sibling. */
    public Integer resolveRetained(String name, FileSinkColumnIndex previous) {
        Integer index = resolve(name);
        if (index != null
                && previous.exact.containsKey(fields[index])
                && !previous.exact.get(fields[index]).equals(previous.resolve(name))) {
            return null;
        }
        return index;
    }

    /** Look up a schema event in the selected columns, which may omit the partition key. */
    public int positionIn(List<String> selected, String name) {
        int exactPosition = selected.indexOf(name);
        if (exactPosition >= 0) {
            return exactPosition;
        }
        Integer index = resolve(name);
        if (index != null) {
            for (int i = 0; i < selected.size(); i++) {
                if (index.equals(resolve(selected.get(i)))) {
                    return i;
                }
            }
        }
        return -1;
    }

    /** Ordinary output columns may be missing, for example after a DROP. */
    public List<Integer> resolvePresent(List<String> names) {
        List<Integer> indices = new ArrayList<>(names.size());
        for (String name : names) {
            Integer index = resolve(name);
            if (index != null) {
                indices.add(index);
            }
        }
        return indices;
    }
}
