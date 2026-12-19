#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""Tests for the rule-based diagnosis of a job waiting in the scheduler queue.

`/job-info` can say a job has been PENDING for twenty minutes but not why, so
the diagnosis used to end by telling the reader to go and check free slots and
worker count themselves. `/pending-jobs` already publishes exactly that, plus
which jobs hold the slots and which task groups went unsatisfied.

The payload shape here is the one Gson produces from the engine's POJOs:
camelCase field names, `clusterSnapshot`/`queueSummary`/`pendingJobs` at the
top level, and `jobId` as a number rather than the string the CLI holds -- the
last of which is why the lookup compares `str()` on both sides.
"""

from seatunnel_cli.diagnostics.pending import diagnose_pending

JOB_ID = "886061371254374401"


def _rules(findings):
    return [f.rule for f in findings]


def _by_rule(findings, rule):
    return next(f for f in findings if f.rule == rule)


def _job_info(tag_filter=None):
    """The `/job-info` response the caller already holds.

    The job's own tag filter lives here, as the `tag_filter` env option --
    NOT in the `/pending-jobs` response, whose `tagFilter` is the caller's
    own query filter and is always empty for a `jobId`-only request.
    """
    env = {"job.mode": "BATCH"}
    if tag_filter is not None:
        env["tag_filter"] = tag_filter
    return {"jobId": JOB_ID, "jobStatus": "PENDING", "envOptions": env}


def _response(job=None, cluster=None, queue=None):
    entry = {
        "jobId": int(JOB_ID),
        "jobName": "orders-sync",
        "jobStatus": "PENDING",
        "totalTaskGroups": 6,
        "allocatedTaskGroups": 3,
        "lackingTaskGroups": 3,
    }
    entry.update(job or {})
    # collectClusterSnapshot populates `workers` on every path that has a
    # resource manager, so a realistic payload always carries it. Fixed-slot
    # by default; the dynamic cases set it explicitly.
    snapshot = {
        "totalSlots": 10,
        "freeSlots": 0,
        "assignedSlots": 10,
        "workerCount": 2,
        "workers": [
            {"address": "w1", "freeSlots": 0, "dynamicSlot": False},
            {"address": "w2", "freeSlots": 0, "dynamicSlot": False},
        ],
    }
    snapshot.update(cluster or {})
    summary = {"size": 1, "scheduleStrategy": "WAIT", "lackingTaskGroups": 3}
    summary.update(queue or {})
    return {
        "pendingJobs": [entry],
        "clusterSnapshot": snapshot,
        "queueSummary": summary,
    }


class TestUnusableInput:
    """Anything that is not a usable response yields nothing, never an error.

    The caller fetches this best-effort after `/job-info` has already produced
    a diagnosis, so a cluster that predates the endpoint, or a job that leaves
    the queue between the two requests, must not turn a working diagnosis into
    a failure.
    """

    def test_a_failed_fetch_yields_nothing(self):
        assert diagnose_pending(None, JOB_ID) == []

    def test_a_non_object_body_yields_nothing(self):
        assert diagnose_pending([], JOB_ID) == []
        assert diagnose_pending("nope", JOB_ID) == []

    def test_a_job_no_longer_in_the_queue_yields_nothing(self):
        # The good outcome: it started between the two requests.
        assert diagnose_pending(_response(), "999") == []

    def test_a_server_that_ignored_the_jobid_filter_still_matches(self):
        # An older server may answer with the whole queue, so the match is made
        # client-side rather than assumed.
        payload = _response()
        payload["pendingJobs"].insert(0, {"jobId": 123, "lackingTaskGroups": 1})
        assert "task_groups_unsatisfied" in _rules(diagnose_pending(payload, JOB_ID))

    def test_a_missing_cluster_snapshot_does_not_stop_the_job_level_rules(self):
        payload = _response()
        del payload["clusterSnapshot"]
        assert "task_groups_unsatisfied" in _rules(diagnose_pending(payload, JOB_ID))


class TestCapacity:
    def test_a_full_cluster_is_named_with_its_numbers(self):
        findings = diagnose_pending(_response(), JOB_ID)

        assert "cluster_out_of_slots" in _rules(findings)
        finding = _by_rule(findings, "cluster_out_of_slots")
        assert "10" in finding.detail
        assert "freeSlots=0/10" in finding.evidence

    def test_free_slots_fewer_than_needed_is_an_error(self):
        findings = diagnose_pending(
            _response(cluster={"freeSlots": 1}, job={"lackingTaskGroups": 3}), JOB_ID
        )

        assert "not_enough_free_slots" in _rules(findings)

    def test_no_registered_worker_is_its_own_finding(self):
        # Distinct from "all slots busy": nothing will ever be scheduled, and
        # the fix is to start a worker, not to wait.
        findings = diagnose_pending(
            _response(cluster={"workerCount": 0, "totalSlots": 0, "freeSlots": 0}), JOB_ID
        )

        assert "no_workers" in _rules(findings)
        assert "cluster_out_of_slots" not in _rules(findings)

    def test_the_task_group_shortfall_is_reported_with_the_total(self):
        findings = diagnose_pending(_response(), JOB_ID)

        finding = _by_rule(findings, "task_groups_unsatisfied")
        assert "3" in finding.detail and "6" in finding.detail
        assert finding.evidence == "lackingTaskGroups=3/6"


class TestPlacement:
    """A tag filter that matches nothing looks like a capacity problem.

    It is not one: adding slots to the untagged workers changes nothing, so
    leading with the free-slot count would send the reader the wrong way.

    The filter is read from `/job-info`'s `envOptions.tag_filter`. Review of
    this PR established that the `tagFilter` in the `/pending-jobs` response
    cannot serve: `PendingJobsServlet.doGet` strips `jobId`/`limit`/`pretty`
    and passes the remaining query parameters down as tags, which the
    collector copies into that field -- so for the CLI's `jobId`-only request
    it is always empty, and rules built on it never fire against a real
    cluster. These tests therefore carry the tag in `job_info`, and one of
    them pins that the queue response's own `tagFilter` is ignored.
    """

    def test_no_worker_with_the_requested_tags_is_an_error(self):
        findings = diagnose_pending(
            _response(
                cluster={
                    "freeSlots": 8,
                    "workers": [{"address": "w1", "tags": {"group": "ml"}, "freeSlots": 8}],
                }
            ),
            JOB_ID,
            _job_info(tag_filter={"group": "etl"}),
        )

        assert "no_worker_matches_tags" in _rules(findings)

    def test_a_tag_mismatch_suppresses_the_capacity_line(self):
        # Reporting "8 slots free" next to "no worker matches" is a
        # contradiction in the reader's eyes, and the capacity figure is the
        # misleading half.
        findings = diagnose_pending(
            _response(
                cluster={
                    "freeSlots": 8,
                    "workers": [{"address": "w1", "tags": {"group": "ml"}, "freeSlots": 8}],
                }
            ),
            JOB_ID,
            _job_info(tag_filter={"group": "etl"}),
        )

        assert "cluster_capacity" not in _rules(findings)
        assert "not_enough_free_slots" not in _rules(findings)

    def test_tagged_workers_that_are_full_are_distinguished_from_a_mismatch(self):
        findings = diagnose_pending(
            _response(
                cluster={
                    "freeSlots": 8,
                    "workers": [
                        {"address": "w1", "tags": {"group": "etl"}, "freeSlots": 0},
                        {"address": "w2", "tags": {"group": "ml"}, "freeSlots": 8},
                    ],
                }
            ),
            JOB_ID,
            _job_info(tag_filter={"group": "etl"}),
        )

        assert "tagged_workers_full" in _rules(findings)
        assert "no_worker_matches_tags" not in _rules(findings)

    def test_a_matching_worker_with_room_reports_no_placement_problem(self):
        findings = diagnose_pending(
            _response(
                job={"lackingTaskGroups": 0},
                cluster={
                    "freeSlots": 8,
                    "workers": [{"address": "w1", "tags": {"group": "etl"}, "freeSlots": 8}],
                },
            ),
            JOB_ID,
            _job_info(tag_filter={"group": "etl"}),
        )

        assert "no_worker_matches_tags" not in _rules(findings)
        assert "tagged_workers_full" not in _rules(findings)

    def test_the_queue_responses_own_tagfilter_is_not_used_as_the_jobs_tags(self):
        # The real wire format: the queue response carries an empty tagFilter
        # for a jobId-only request, and a placement rule must not fire off a
        # value the CLI itself supplied.
        payload = _response(
            job={"tagFilter": {"group": "etl"}},
            cluster={
                "freeSlots": 8,
                "workers": [{"address": "w1", "tags": {"group": "ml"}, "freeSlots": 8}],
            },
        )

        findings = diagnose_pending(payload, JOB_ID, _job_info())

        assert "no_worker_matches_tags" not in _rules(findings)
        assert "tag_filter_present" not in _rules(findings)

    def test_a_job_without_tags_reports_no_placement_problem(self):
        findings = diagnose_pending(_response(), JOB_ID, _job_info())

        assert "no_worker_matches_tags" not in _rules(findings)
        assert "tag_filter_present" not in _rules(findings)


class TestDynamicSlots:
    """A dynamic-slot worker reports no free slots while it still has room.

    `ResourceRequestHandler.preCheckWorkerResource` falls back to workers with
    `isDynamicSlot()` and allocates from their unassigned CPU and memory when
    no tracked slot matches. Dynamic slots are on in the packaged config, so a
    hard "every slot is in use" would be wrong on a default cluster.
    """

    def test_a_dynamic_worker_is_not_reported_as_exhausted_capacity(self):
        findings = diagnose_pending(
            _response(
                cluster={
                    "totalSlots": 0,
                    "freeSlots": 0,
                    "workerCount": 1,
                    "workers": [{"address": "w1", "freeSlots": 0, "dynamicSlot": True}],
                }
            ),
            JOB_ID,
            _job_info(),
        )

        assert "cluster_out_of_slots" not in _rules(findings)
        assert "not_enough_free_slots" not in _rules(findings)
        assert "dynamic_slots_available" in _rules(findings)

    def test_a_fixed_slot_cluster_is_still_reported_as_exhausted(self):
        findings = diagnose_pending(
            _response(
                cluster={
                    "workers": [{"address": "w1", "freeSlots": 0, "dynamicSlot": False}],
                }
            ),
            JOB_ID,
            _job_info(),
        )

        assert "cluster_out_of_slots" in _rules(findings)
        assert "dynamic_slots_available" not in _rules(findings)

    def test_a_dynamic_worker_outside_the_tag_filter_does_not_excuse_capacity(self):
        # Only the workers that could host this job matter; a dynamic worker
        # the job cannot be placed on says nothing about its wait.
        findings = diagnose_pending(
            _response(
                cluster={
                    "workers": [
                        {"address": "w1", "tags": {"group": "etl"}, "freeSlots": 0,
                         "dynamicSlot": False},
                        {"address": "w2", "tags": {"group": "ml"}, "freeSlots": 0,
                         "dynamicSlot": True},
                    ],
                }
            ),
            JOB_ID,
            _job_info(tag_filter={"group": "etl"}),
        )

        assert "dynamic_slots_available" not in _rules(findings)
        assert "tagged_workers_full" in _rules(findings)


class TestWhoIsHoldingTheSlots:
    def test_blocking_jobs_are_named(self):
        findings = diagnose_pending(
            _response(job={"blockingJobIds": [7788, 7789]}), JOB_ID
        )

        finding = _by_rule(findings, "blocked_by_jobs")
        assert "7788" in finding.detail and "7789" in finding.detail

    def test_a_long_blocking_list_is_truncated(self):
        findings = diagnose_pending(
            _response(job={"blockingJobIds": list(range(1, 9))}), JOB_ID
        )

        finding = _by_rule(findings, "blocked_by_jobs")
        assert "and 3 more" in finding.detail
        assert finding.evidence == "blockingJobIds=8"

    def test_an_empty_blocking_list_says_nothing(self):
        assert "blocked_by_jobs" not in _rules(
            diagnose_pending(_response(job={"blockingJobIds": []}), JOB_ID)
        )


class TestTaskGroupDetail:
    def test_unallocated_task_groups_are_named(self):
        findings = diagnose_pending(
            _response(
                job={
                    "lackingTaskGroupDiagnostics": [
                        {"taskFullName": "pipeline-1 [Source[0]-Jdbc]", "allocated": False},
                        {"taskFullName": "pipeline-1 [Sink[0]-Console]", "allocated": True},
                    ]
                }
            ),
            JOB_ID,
        )

        finding = _by_rule(findings, "unallocated_task_groups")
        assert "Source[0]-Jdbc" in finding.detail
        # An allocated group is not a problem and must not be listed.
        assert "Sink[0]-Console" not in finding.detail
        assert finding.evidence == "unallocated=1"

    def test_identical_failure_reasons_are_grouped_with_a_count(self):
        findings = diagnose_pending(
            _response(
                job={
                    "lackingTaskGroupDiagnostics": [
                        {"taskFullName": "a", "allocated": False, "failureReason": "NO_ENOUGH_RESOURCE"},
                        {"taskFullName": "b", "allocated": False, "failureReason": "NO_ENOUGH_RESOURCE"},
                    ]
                }
            ),
            JOB_ID,
        )

        finding = _by_rule(findings, "task_group_allocation_reason")
        assert "NO_ENOUGH_RESOURCE" in finding.detail
        assert "2" in finding.detail


class TestQueuePosition:
    """Position comes from the enqueue timestamps, not the allocation counts.

    Review of this PR showed the counts cannot carry it:
    `PendingDiagnosticsCollector.buildTaskDiagnostic` marks a task group
    unallocated whenever its request future is absent, so a job the scheduler
    has not reached yet reports *every* group lacking -- which is exactly the
    job waiting its turn. Gating on "lacking == 0" therefore excluded the case
    this rule exists for, and would have called the queue head "behind another
    job" whenever its counts had not been filled in.
    """

    def test_a_job_queued_after_the_oldest_is_told_it_is_behind_one(self):
        findings = diagnose_pending(
            _response(
                job={"enqueueTimestamp": 2_000, "checkCount": 4},
                queue={"size": 3, "scheduleStrategy": "WAIT",
                       "oldestEnqueueTimestamp": 1_000},
            ),
            JOB_ID,
            _job_info(),
        )

        assert "waiting_behind_queue" in _rules(findings)

    def test_an_unchecked_follower_is_still_reported(self):
        # The case the old gate excluded: no check has run, so every task
        # group reads as lacking, yet this is precisely a job waiting its turn.
        findings = diagnose_pending(
            _response(
                job={"enqueueTimestamp": 2_000, "checkCount": 0,
                     "lackingTaskGroups": 6, "allocatedTaskGroups": 0},
                queue={"size": 3, "scheduleStrategy": "WAIT",
                       "oldestEnqueueTimestamp": 1_000},
            ),
            JOB_ID,
            _job_info(),
        )

        finding = _by_rule(findings, "waiting_behind_queue")
        assert "not yet attempted" in finding.detail
        assert "checkCount=0" in finding.evidence

    def test_an_unchecked_jobs_counts_are_not_reported_as_a_shortfall(self):
        # Same response: the placeholder counts must not become findings of
        # their own, or the reader is told six task groups lack slots when
        # nothing has looked yet.
        findings = diagnose_pending(
            _response(
                job={"enqueueTimestamp": 2_000, "checkCount": 0,
                     "lackingTaskGroups": 6, "allocatedTaskGroups": 0},
                queue={"size": 3, "scheduleStrategy": "WAIT",
                       "oldestEnqueueTimestamp": 1_000},
            ),
            JOB_ID,
            _job_info(),
        )

        assert "task_groups_unsatisfied" not in _rules(findings)
        assert "unallocated_task_groups" not in _rules(findings)

    def test_the_queue_head_is_not_said_to_be_behind_anything(self):
        findings = diagnose_pending(
            _response(
                job={"enqueueTimestamp": 1_000, "checkCount": 0},
                queue={"size": 3, "scheduleStrategy": "WAIT",
                       "oldestEnqueueTimestamp": 1_000},
            ),
            JOB_ID,
            _job_info(),
        )

        assert "waiting_behind_queue" not in _rules(findings)

    def test_missing_timestamps_produce_no_queue_claim(self):
        findings = diagnose_pending(
            _response(queue={"size": 3, "scheduleStrategy": "WAIT"}), JOB_ID, _job_info()
        )

        assert "waiting_behind_queue" not in _rules(findings)

    def test_reject_strategy_does_not_produce_a_queue_finding(self):
        # REJECT does not queue, so queue position cannot be the reason.
        findings = diagnose_pending(
            _response(
                job={"enqueueTimestamp": 2_000},
                queue={"size": 3, "scheduleStrategy": "REJECT",
                       "oldestEnqueueTimestamp": 1_000},
            ),
            JOB_ID,
            _job_info(),
        )

        assert "waiting_behind_queue" not in _rules(findings)


class TestEngineStatedReason:
    def test_the_schedulers_own_reason_is_reported_first(self):
        findings = diagnose_pending(
            _response(
                job={
                    "failureReason": "NO_ENOUGH_RESOURCE",
                    "failureMessage": "required 3 slots, obtained 0",
                }
            ),
            JOB_ID,
        )

        assert findings[0].rule == "pending_failure_reason"
        assert "NO_ENOUGH_RESOURCE" in findings[0].detail
        assert "required 3 slots" in findings[0].detail


class TestConservativeWhenWorkersUnknown:
    def test_no_worker_list_means_no_hard_capacity_claim(self):
        # "Fixed capacity" cannot be established without the per-worker
        # detail, and a hard error would then be a guess.
        payload = _response()
        del payload["clusterSnapshot"]["workers"]

        findings = diagnose_pending(payload, JOB_ID, _job_info())

        assert "cluster_out_of_slots" not in _rules(findings)
        finding = _by_rule(findings, "cluster_capacity")
        assert "workers=unavailable" in finding.evidence
