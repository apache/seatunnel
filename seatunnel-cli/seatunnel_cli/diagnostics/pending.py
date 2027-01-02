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

"""Turn one ``/pending-jobs`` response into findings, without calling a model.

``/job-info`` can say a job has been PENDING for twenty minutes, but not why.
The answer -- how many slots the cluster has, how many are free, which jobs
hold them, and which of this job's task groups went unsatisfied -- is already
published at ``/pending-jobs``, so the diagnosis can state it instead of
telling the reader to go and look.

The rules here cover the three distinct reasons a job sits in the queue, which
need different actions:

  * not enough capacity anywhere -- wait, stop another job, or add a worker
  * capacity exists but no worker carries the job's tags -- a placement
    problem, where adding slots to the wrong workers changes nothing
  * the scheduler is holding the job behind others in a FIFO queue -- nothing
    is wrong with the job itself

Same contract as the other rule modules: every line is derived from a field
the engine publishes, nothing is inferred from a model, and a field that is
absent produces no finding rather than a guess.
"""

from __future__ import annotations

from seatunnel_cli.diagnostics.jobs import Finding, as_int


def _int(value) -> int | None:
    return as_int(value)


def _job_entry(pending: dict, job_id: str) -> dict | None:
    """The entry for this job, whether or not the server honoured ``jobId``.

    The endpoint accepts a ``jobId`` filter, but an older server may ignore an
    unknown parameter and answer with the whole queue, so the match is made
    here rather than assumed.
    """
    jobs = pending.get("pendingJobs")
    if not isinstance(jobs, list):
        return None
    for entry in jobs:
        if isinstance(entry, dict) and str(entry.get("jobId")) == str(job_id):
            return entry
    return None


def _capacity_findings(cluster: dict, lacking: int | None, tags: dict) -> list[Finding]:
    total = _int(cluster.get("totalSlots"))
    free = _int(cluster.get("freeSlots"))
    workers = _int(cluster.get("workerCount"))
    if total is None or free is None:
        return []

    evidence = f"freeSlots={free}/{total}"
    if workers is not None:
        evidence += f" workerCount={workers}"

    if workers == 0:
        return [
            Finding(
                "error",
                "no_workers",
                "No workers are registered with the cluster, so nothing can be "
                "scheduled. The job will stay queued until a worker joins.",
                evidence,
            )
        ]

    # A shortfall is only certain when every eligible worker has fixed
    # capacity. With a dynamic-slot worker the free-slot count understates
    # what can still be allocated, so the hard errors below would be wrong.
    eligible = _eligible_workers(cluster, tags)
    if eligible is None:
        # No worker list, so "fixed capacity" cannot be established and a hard
        # error would be a guess. collectClusterSnapshot does populate it on
        # every path that has a resource manager, so this is the shape of an
        # older or partial response rather than a normal one.
        return [
            Finding(
                "info",
                "cluster_capacity",
                f"The cluster reports {free} of {total} slots free. Whether that is the "
                f"whole picture could not be established: the response carried no "
                f"per-worker detail, so dynamic slots cannot be ruled out.",
                evidence + " workers=unavailable",
            )
        ]
    if _any_dynamic(eligible):
        return [
            Finding(
                "info",
                "dynamic_slots_available",
                f"The cluster reports {free} of {total} slots free, but a worker is "
                f"configured with dynamic slots, so capacity is not a fixed count and "
                f"more may still be allocated from its spare CPU and memory.",
                evidence + " dynamicSlot=true",
            )
        ]

    if free == 0:
        detail = f"Every one of the cluster's {total} slots is in use"
        if lacking:
            detail += f", and this job still needs {lacking} more"
        detail += "."
        return [Finding("error", "cluster_out_of_slots", detail, evidence)]
    if lacking is not None and lacking > free:
        return [
            Finding(
                "error",
                "not_enough_free_slots",
                f"This job needs {lacking} more slots and the cluster has {free} "
                f"free, so it cannot start with the current capacity.",
                evidence,
            )
        ]
    return [
        Finding(
            "info",
            "cluster_capacity",
            f"The cluster has {free} of {total} slots free.",
            evidence,
        )
    ]


def job_tag_filter(job_info) -> dict:
    """The job's own ``tag_filter``, read from ``/job-info``'s ``envOptions``.

    Deliberately *not* the ``tagFilter`` in the ``/pending-jobs`` response.
    That field is the caller's own query filter, not the job's configuration:
    ``PendingJobsServlet.doGet`` strips ``jobId``/``limit``/``pretty`` and
    passes every remaining query parameter down as tags, which
    ``PendingDiagnosticsCollector`` copies straight into ``tagFilter``. Since
    the CLI asks only for ``jobId``, that field always comes back empty, and a
    placement rule built on it would never fire against a real cluster.

    The job's configured filter is an env option (``EnvCommonOptions``
    ``NODE_TAG_FILTER``, key ``tag_filter``) and job-info already publishes
    the env options, so it is read from the response the caller already holds.
    """
    if not isinstance(job_info, dict):
        return {}
    env = job_info.get("envOptions")
    if not isinstance(env, dict):
        return {}
    tags = env.get("tag_filter")
    if not isinstance(tags, dict):
        return {}
    return {str(k): str(v) for k, v in tags.items() if k is not None and v is not None}


def _eligible_workers(cluster: dict, tags: dict) -> list[dict] | None:
    """Workers that could host this job, or None when the list is unavailable."""
    workers = cluster.get("workers")
    if not isinstance(workers, list):
        return None
    eligible = []
    for worker in workers:
        if not isinstance(worker, dict):
            continue
        if tags:
            worker_tags = worker.get("tags")
            if not isinstance(worker_tags, dict) or not all(
                str(worker_tags.get(k)) == str(v) for k, v in tags.items()
            ):
                continue
        eligible.append(worker)
    return eligible


def _any_dynamic(workers: list[dict] | None) -> bool:
    """Whether a dynamic-slot worker could still take this job.

    A dynamic-slot worker reports no free slots once its tracked list is
    empty, yet ``ResourceRequestHandler.preCheckWorkerResource`` falls back to
    exactly those workers and allocates from their unassigned CPU and memory.
    Dynamic slots are on in the packaged config, so reporting "every slot is
    in use" as a hard error would be wrong on a default cluster.
    """
    if workers is None:
        return False
    return any(w.get("dynamicSlot") is True for w in workers)


def _tag_findings(tags: dict, cluster: dict) -> list[Finding]:
    """A placement problem looks like a capacity problem but is not one.

    When a job carries tags, only workers carrying the same tags can host it.
    A cluster with free slots on the wrong workers leaves the job queued
    forever, and adding slots to those workers never helps -- so this is
    separated from raw capacity rather than folded into it.
    """
    if not tags:
        return []

    shown = ", ".join(f"{k}={v}" for k, v in sorted(tags.items()))
    matching = _eligible_workers(cluster, tags)
    if matching is None:
        return [
            Finding(
                "info",
                "tag_filter_present",
                f"The job requests workers tagged {shown}; only workers with those "
                f"tags can run it.",
                f"tag_filter={shown}",
            )
        ]

    if not matching:
        return [
            Finding(
                "error",
                "no_worker_matches_tags",
                f"No registered worker carries the tags this job requests ({shown}). "
                f"Free slots elsewhere in the cluster cannot be used for it, so adding "
                f"capacity to the other workers will not start it.",
                f"tag_filter={shown} matchingWorkers=0",
            )
        ]

    free_on_matching = sum(_int(w.get("freeSlots")) or 0 for w in matching)
    if free_on_matching == 0:
        if _any_dynamic(matching):
            # A dynamic-slot worker reports no free slots with room left, so
            # "full" would be wrong -- see _any_dynamic.
            return []
        return [
            Finding(
                "error",
                "tagged_workers_full",
                f"The {len(matching)} worker(s) tagged {shown} have no free slots, "
                f"even if the rest of the cluster does. Only those workers can run "
                f"this job.",
                f"tag_filter={shown} matchingWorkers={len(matching)} freeOnMatching=0",
            )
        ]
    return []


def _blocking_findings(entry: dict) -> list[Finding]:
    blocking = entry.get("blockingJobIds")
    if not isinstance(blocking, list) or not blocking:
        return []
    ids = [str(j) for j in blocking if j is not None]
    if not ids:
        return []
    shown = ", ".join(ids[:5])
    if len(ids) > 5:
        shown += f", and {len(ids) - 5} more"
    # Deliberately not "it will start when one of them releases capacity".
    # collectBlockingJobs lists every other owner in the slots it saw at the
    # last check, with no claim that any single one holds enough: if this job
    # is three slots short and two jobs hold one and two, stopping either
    # alone still leaves it waiting. Promising otherwise would have an
    # operator stop a job for nothing.
    return [
        Finding(
            "warning",
            "blocked_by_jobs",
            f"At the last check, slots this job needs were held by: {shown}. How much "
            f"any one of them would release is not reported, so stopping a single job "
            f"may not be enough.",
            f"blockingJobIds={len(ids)}",
        )
    ]


def _task_group_findings(entry: dict) -> list[Finding]:
    groups = entry.get("lackingTaskGroupDiagnostics")
    if not isinstance(groups, list) or not groups:
        return []

    reasons: dict[str, int] = {}
    unallocated = []
    for group in groups:
        if not isinstance(group, dict):
            continue
        if group.get("allocated") is True:
            continue
        name = group.get("taskFullName")
        if isinstance(name, str) and name.strip():
            unallocated.append(name.strip())
        reason = group.get("failureReason")
        if isinstance(reason, str) and reason.strip():
            reasons[reason.strip()] = reasons.get(reason.strip(), 0) + 1

    findings = []
    if unallocated:
        shown = ", ".join(unallocated[:3])
        if len(unallocated) > 3:
            shown += f", and {len(unallocated) - 3} more"
        findings.append(
            Finding(
                "info",
                "unallocated_task_groups",
                f"Task groups still without a slot: {shown}.",
                f"unallocated={len(unallocated)}",
            )
        )
    for reason, count in sorted(reasons.items(), key=lambda kv: -kv[1]):
        findings.append(
            Finding(
                "warning",
                "task_group_allocation_reason",
                f"The engine reported {reason} for {count} task group(s).",
                f"failureReason={reason} count={count}",
            )
        )
    return findings


def _queue_findings(pending: dict, entry: dict) -> list[Finding]:
    """A FIFO queue can hold a job behind an earlier one.

    Position is taken from the enqueue timestamps, not from the allocation
    counts. The counts cannot carry it: ``buildTaskDiagnostic`` marks a task
    group unallocated whenever its request future is absent, so a job the
    scheduler has not reached yet reports *every* group lacking -- which is
    exactly the job waiting its turn. Reading "lacking > 0" as "waiting on
    capacity" therefore excluded the case this rule is for, and would have
    called the queue head "behind another job" whenever its counts had not
    been filled in.
    """
    summary = pending.get("queueSummary")
    if not isinstance(summary, dict):
        return []
    # WAIT keeps the queue ordered, so a job behind a blocked one waits for it
    # even when the cluster could host it. REJECT does not queue at all, so a
    # job sitting here under REJECT is not waiting on queue position.
    strategy = summary.get("scheduleStrategy")
    if not isinstance(strategy, str) or strategy.strip().upper() != "WAIT":
        return []
    size = _int(summary.get("size"))
    if size is None or size <= 1:
        return []

    enqueued = _int(entry.get("enqueueTimestamp"))
    oldest = _int(summary.get("oldestEnqueueTimestamp"))
    if enqueued is None or oldest is None or enqueued <= oldest:
        # Either the timestamps are unavailable, or this job *is* the oldest --
        # the head of the queue is not waiting behind anything.
        return []

    checks = _int(entry.get("checkCount"))
    detail = (
        f"At least one job was queued before this one, and the schedule strategy is "
        f"WAIT with {size} jobs in the queue, so part of the wait is queue position "
        f"rather than capacity."
    )
    if checks == 0:
        # No check has run, so the allocation counts in this response are
        # placeholders rather than measurements; say so instead of letting
        # them be read as findings.
        detail += (
            " The scheduler has not yet attempted to allocate for it, so its task-group"
            " counts are not yet meaningful."
        )
    evidence = f"scheduleStrategy=WAIT queueSize={size} enqueuedAfterOldest=true"
    if checks is not None:
        evidence += f" checkCount={checks}"
    return [Finding("warning", "waiting_behind_queue", detail, evidence)]


def diagnose_pending(pending, job_id: str, job_info=None) -> list[Finding]:
    """Apply every rule to one ``/pending-jobs`` response.

    ``job_info`` is the ``/job-info`` response the caller already holds. It is
    the source of the job's own ``tag_filter``; see :func:`job_tag_filter` for
    why the ``tagFilter`` in this response cannot be used for that.

    Returns an empty list for anything that is not a usable response, so the
    caller can pass a failed or empty fetch straight through: a cluster that
    predates the endpoint, or a job no longer in the queue by the time the
    second request lands, must not turn a working diagnosis into an error.
    """
    if not isinstance(pending, dict):
        return []
    entry = _job_entry(pending, job_id)
    if entry is None:
        return []

    cluster = pending.get("clusterSnapshot")
    cluster = cluster if isinstance(cluster, dict) else {}
    tags = job_tag_filter(job_info)
    # checkCount == 0 means the scheduler has not attempted an allocation for
    # this job yet. buildTaskDiagnostic reports a task group as unallocated
    # whenever its request future is absent, so in that state every group is
    # marked lacking whatever the cluster looks like -- the counts are
    # placeholders, not measurements, and must not be reported as a shortfall.
    checked = _int(entry.get("checkCount"))
    counts_meaningful = checked is None or checked > 0
    lacking = _int(entry.get("lackingTaskGroups")) if counts_meaningful else None

    findings: list[Finding] = []

    # The engine's own stated reason comes first when it has one: it is the
    # most specific thing available, and the capacity rules below are an
    # explanation of it rather than a competing opinion.
    reason = entry.get("failureReason")
    message = entry.get("failureMessage")
    if isinstance(reason, str) and reason.strip():
        detail = f"The scheduler reported {reason.strip()} for this job."
        if isinstance(message, str) and message.strip():
            detail += f" {message.strip()}"
        findings.append(
            Finding("error", "pending_failure_reason", detail, f"failureReason={reason.strip()}")
        )

    allocated = _int(entry.get("allocatedTaskGroups"))
    total = _int(entry.get("totalTaskGroups"))
    if lacking is not None and lacking > 0 and total:
        findings.append(
            Finding(
                "error",
                "task_groups_unsatisfied",
                f"{lacking} of this job's {total} task groups have no slot"
                + (f" ({allocated} allocated)." if allocated is not None else "."),
                f"lackingTaskGroups={lacking}/{total}",
            )
        )

    # Tags before raw capacity: when a tag filter matches nothing, the free
    # slot count is true but irrelevant, and leading with it sends the reader
    # to add capacity that cannot be used.
    tag_findings = _tag_findings(tags, cluster)
    findings.extend(tag_findings)
    if not any(f.severity == "error" for f in tag_findings):
        findings.extend(_capacity_findings(cluster, lacking, tags))
    findings.extend(_blocking_findings(entry))
    if counts_meaningful:
        findings.extend(_task_group_findings(entry))
    findings.extend(_queue_findings(pending, entry))
    return findings
