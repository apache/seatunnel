<!--
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements.  See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to You under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Engine architecture checks

Run the pull-request architecture check from the repository root.

```bash
bash tools/github/check_engine_architecture.sh --build
```

Omit `--build` to use existing production class directories. Missing or empty output in a
protected module fails the check.

ArchUnit verifies dependency direction in the engine and keeps concrete backends and runtime
types out of the storage and serialization contracts. Maven Enforcer checks direct and
transitive dependencies during Maven `validate`, including dependencies that code never imports.
Test-only dependencies are allowed. The rules are defined in the engine parent POM. A protected
module sets `engine.layer.check.phase` or `engine.contract.check.phase` to `validate`.

The existing engine implementation and the repository's source checks are unchanged. The merge
queue runs Enforcer as part of its existing Maven build, without rerunning ArchUnit.
