'''
PsiJ plugin for ORBIT — HPC job submission.

Three-class pattern
-------------------
PSIJSession   Endpoint-side session: holds one PsiJ ``Executor`` per submit call,
              manages job state via callbacks and background polling, streams
              stdout/stderr incrementally.

PSIJClient    Application-side thin HTTP wrapper: delegates to the endpoint service
              over the broker (``submit_job``, ``get_job_status``, ``list_jobs``,
              ``cancel_job``, ``submit_tunneled``, ``tunnel_status``).

PluginPSIJ    Registers the plugin with the endpoint, adds URL routes, and wires
              requests to the correct PSIJSession via ``_forward()``.
'''

import asyncio
import logging
import math
import os
import pathlib
import shutil
import socket
import time

from datetime import timedelta
from typing import Any, Dict
from urllib.parse import urlparse

from fastapi import FastAPI, HTTPException, Request

import psij

from . import batch_system
from . import tunnel
from . import utils
from .plugin_base import Plugin
from .plugin_session_base import PluginSession
from .client import PluginClient

log = logging.getLogger("radical.orbit")

# ---------------------------------------------------------------------------
# Route templates — single-sourced so the ``add_route_*`` registration and the
# client-helper (and broker-hosted dispatcher) URL formatting cannot drift.
# Each template doubles as the ``add_route_*`` path (``{name}`` = path param)
# and as a ``.format(...)`` string for the helpers.  Every psij route is
# formatted by a ``PSIJClient`` helper, so all of them are lifted here.
# ---------------------------------------------------------------------------
ROUTE_SUBMIT          = 'submit/{sid}'
ROUTE_SUBMIT_TUNNELED = 'submit_tunneled/{sid}'
ROUTE_TUNNEL_STATUS   = 'tunnel_status/{endpoint_name}'
ROUTE_STATUS          = 'status/{sid}/{job_id}'
ROUTE_LIST_JOBS       = 'list_jobs/{sid}'
ROUTE_CANCEL          = 'cancel/{sid}/{job_id}'

# Default poll interval for job status updates (in seconds)
PSIJ_POLL_INTERVAL = 5.0

# consecutive STATE_UNKNOWN polls tolerated after the job has been seen
# RUNNING — beyond this we conclude the job left the queue and bail
UNKNOWN_TOLERANCE = 3

# Where this plugin writes: job stdout/stderr capture under ``output/``
# and psij's own work directory (generated launch scripts) under ``work/``.
# ``$RADICAL_ORBIT_PSIJ_DIR`` moves the whole tree -- HPC home directories
# are quota'd, and a full home made every ``submit_tunneled`` on a
# Perlmutter compute node fail with "[Errno 122] Disk quota exceeded"
# (2026-09-08).  Resolved per call so an operator or a test can set it
# after import.
_PSIJ_DIR_ENV = 'RADICAL_ORBIT_PSIJ_DIR'


def _psij_dir() -> pathlib.Path:
    raw = os.environ.get(_PSIJ_DIR_ENV)
    if raw:
        return pathlib.Path(raw).expanduser()
    return utils.orbit_dir() / 'psij'


def _output_base() -> pathlib.Path:
    return _psij_dir() / 'output'


# Maximum age (days) for stale output directories cleaned up on session creation
_OUTPUT_MAX_AGE_DAYS = 7

# Diagnostic: when set (truthy env var), pass ``keep_files=True`` into the
# batch-scheduler executor config so PsiJ leaves its generated submit
# scripts under ``~/.psij/work/<scheduler>/`` for inspection.  Off by
# default to keep the workdir tidy.
_KEEP_PSIJ_FILES = os.environ.get('RADICAL_ORBIT_PSIJ_KEEP_FILES', '').lower() \
                   in ('1', 'true', 'yes', 'on')


# Terminal states that don't need further polling
TERMINAL_STATES = {'COMPLETED', 'FAILED', 'CANCELED'}

# Graceful cancel of endpoint jobs (``submit_tunneled``): ``cancel_job`` first
# asks the broker to disconnect the child endpoint (which then unregisters,
# runs ``on_host_stop`` and exits) and waits up to this many seconds for the
# job to end before falling back to ``job.cancel()`` (``scancel`` / ``qdel``,
# which signals every process of the job at once).  ``0`` disables the
# graceful step.  Resolved per call, like ``$RADICAL_ORBIT_PSIJ_DIR``.
_CANCEL_GRACE_ENV = 'RADICAL_ORBIT_PSIJ_CANCEL_GRACE'
CANCEL_GRACE      = 30.0
CANCEL_POLL       = 1.0     # job-state poll interval within the grace period


def _cancel_grace() -> float:
    raw = os.environ.get(_CANCEL_GRACE_ENV, '').strip()
    if not raw:
        return CANCEL_GRACE
    try:
        grace = float(raw)
        if grace < 0 or not math.isfinite(grace):
            raise ValueError(raw)
        return grace
    except ValueError:
        log.warning("[psij] ignoring invalid $%s=%r, using %.0f s",
                    _CANCEL_GRACE_ENV, raw, CANCEL_GRACE)
        return CANCEL_GRACE


def _normalize_state(state) -> str:
    """Normalize a PsiJ JobState to a plain string (strip 'JobState.' prefix)."""
    s = str(state)
    return s[9:] if s.startswith('JobState.') else s


def _read_output_file(job, attr: str, offset: int = 0) -> str:
    """Read stdout or stderr from a job's spec path attribute.

    Args:
        job:    PsiJ job object.
        attr:   Attribute name on job.spec ('stdout_path' or 'stderr_path').
        offset: Byte offset to start reading from (0 = full file).

    Returns:
        Content read from the file starting at offset.
    """
    try:
        path = getattr(job.spec, attr, None)
        if path and os.path.exists(str(path)):
            with open(str(path), 'r') as f:
                if offset > 0:
                    f.seek(offset)
                return f.read()
    except Exception as e:
        log.debug("Failed to read %s for job: %s", attr, e)
    return ""


def _output_file_size(job, attr: str) -> int:
    """Return the byte size of a job's stdout/stderr file, or 0."""
    try:
        path = getattr(job.spec, attr, None)
        if path and os.path.exists(str(path)):
            return os.path.getsize(str(path))
    except Exception:
        pass
    return 0


class PSIJSession(PluginSession):
    '''
    Session-specific PSIJ state.
    '''

    def __init__(self, sid: str, **kwargs: Any):
        super().__init__(sid)
        self._jobs: Dict[str, Any] = {}       # job_id -> psij.Job
        self._job_meta: Dict[str, dict] = {}  # job_id -> submission metadata
        self._job_states: Dict[str, str] = {}  # track last known state per job
        self._cancelled_jobs: set = set()      # job_ids the user asked to cancel
        self._poll_task = None

        # Persistent output directory for this session's job stdout/stderr
        self._output_dir = _output_base() / sid
        self._cleanup_stale_output()
        self._output_dir.mkdir(parents=True, exist_ok=True)

    def is_busy(self) -> bool:
        """Probed at the idle deadline: busy while a job is not terminal --
        reaping the session would stop its status polling and remove the
        running jobs' output dir.  A copy: psij threads mutate ``_jobs``."""
        return any(self._job_states.get(j) not in TERMINAL_STATES
                   for j in list(self._jobs))

    def _effective_state(self, job_id: str, raw_state: str) -> str:
        """Map a psij state to what the caller should see.

        psij's PBS backend only flags Exit_status == 265 as CANCELED
        (pbs_base.py:135-139); sites like Aurora return a different code,
        so a cancelled job surfaces as COMPLETED/FAILED.  We remember
        which jobs the user asked to cancel and report those as CANCELED
        regardless of what the backend says.
        """
        if job_id in self._cancelled_jobs and raw_state in ('COMPLETED', 'FAILED'):
            return 'CANCELED'
        known = self._job_states.get(job_id)
        if known in TERMINAL_STATES and raw_state not in TERMINAL_STATES:
            return known    # e.g. a failed submit: psij still says NEW
        return raw_state

    def _cleanup_stale_output(self) -> None:
        """Remove output directories older than _OUTPUT_MAX_AGE_DAYS."""
        base = _output_base()
        if not base.exists():
            return
        cutoff = time.time() - _OUTPUT_MAX_AGE_DAYS * 86400
        for entry in base.iterdir():
            if not entry.is_dir() or entry == self._output_dir:
                continue
            try:
                if entry.stat().st_mtime < cutoff:
                    shutil.rmtree(entry)
                    log.info("Cleaned up stale output dir: %s", entry)
            except Exception as e:
                log.debug("Failed to clean up %s: %s", entry, e)

    def _notify_state(self, job_id: str, status=None) -> None:
        """Normalize, dedupe and emit a ``job_status`` notification.

        The single source of job-status notifications: both the submit-time
        psij callback and the background poll loop call this, so they share
        one dedupe store (``self._job_states``) and one payload shape — a
        transition can therefore never double-fire.  *status* defaults to the
        job's current ``status`` (the poll path); the callback passes the
        transition status it was handed.  A no-op when the state has not
        changed since the last emission.
        """
        job = self._jobs.get(job_id)
        if job is None:
            return
        if status is None:
            status = job.status
        if self._job_states.get(job_id) in TERMINAL_STATES:
            return      # terminal is final (a requested cancel remaps a
                        # racing end before it is recorded: _effective_state)
        state = self._effective_state(job_id, _normalize_state(status.state))
        if state == self._job_states.get(job_id):
            return
        self._job_states[job_id] = state
        is_terminal = state in TERMINAL_STATES
        self.notify("job_status", {
            "job_id":    job_id,
            "state":     state,
            "exit_code": status.exit_code if is_terminal else None,
            "stdout":    _read_output_file(job, 'stdout_path') if is_terminal else "",
            "stderr":    _read_output_file(job, 'stderr_path') if is_terminal else "",
        })

    async def submit_job(self, job_spec_dict: Dict[str, Any],
                         executor_name: str = 'local',
                         endpoint_name: 'str | None' = None,
                         endpoint_owned: bool = False) -> Dict[str, Any]:
        '''
        Submit a job via PSIJ.

        *endpoint_name* marks a job that runs an ORBIT endpoint
        (``submit_tunneled``): its output survives :meth:`close`, and with
        *endpoint_owned* (the name was not connected at submit time)
        :meth:`cancel_job` may stop that endpoint through ORBIT first.
        '''
        try:

            # ``auto``: the batch system of the host this session runs on --
            # the submitting endpoint knows its scheduler, its caller (e.g.
            # a task dispatcher on a broker outside the facility) may not
            backend = batch_system.detect_batch_system()
            if executor_name == 'auto':
                executor_name = backend.psij_executor
                queue = (job_spec_dict.get('attributes')
                         or {}).get('queue_name')
                if executor_name == 'local' and queue:
                    log.warning("[psij] no batch system detected on this "
                                "host: job for queue %r runs locally", queue)

            spec = psij.JobSpec()
            executable = job_spec_dict.get('executable')
            arguments  = job_spec_dict.get('arguments')

            spec.executable = executable
            if arguments:
                spec.arguments = arguments
            if 'directory' in job_spec_dict:
                spec.directory = job_spec_dict['directory']
            if 'environment' in job_spec_dict:
                spec.environment = job_spec_dict['environment']
            if 'attributes' in job_spec_dict:
                attribs = job_spec_dict['attributes']
                spec.attributes = psij.JobAttributes()
                duration = attribs.get("duration")
                if duration:
                    spec.attributes.duration = timedelta(seconds=int(duration))
                spec.attributes.queue_name = attribs.get("queue_name")
                spec.attributes.account = attribs.get("account")
                spec.attributes.reservation_id = attribs.get("reservation_id")

            # Resource spec: pass any ``ResourceSpecV1`` field through
            # verbatim (``node_count``, ``exclusive_node_use``, etc).
            # An unknown key here raises TypeError -- caller bug, not
            # something to silently swallow.
            res = job_spec_dict.get('resources') or {}
            if res:
                spec.resources = psij.ResourceSpecV1(**res)

            # Merge site defaults for PSIJ custom_attributes with the
            # caller's (caller wins on conflict).  Defaults come from the
            # detected batch_system backend — e.g. Aurora's PBS requires
            # filesystems= on every submission, which the UI / Python API
            # users are not expected to know.  Only applied when the
            # chosen executor matches the detected backend.
            defaults = (backend.default_custom_attributes()
                        if backend.psij_executor == executor_name else {})
            caller_ca = dict(job_spec_dict.get('custom_attributes') or {})
            merged_ca = {**defaults, **caller_ca}
            if merged_ca:
                if spec.attributes is None:
                    spec.attributes = psij.JobAttributes()
                spec.attributes.custom_attributes = merged_ca
                if defaults:
                    added = {k: v for k, v in defaults.items()
                             if k not in caller_ca}
                    if added:
                        log.info("[psij] backend=%s injected defaults: %s",
                                 backend.name, added)

            job = psij.Job(spec)

            out_path = str(self._output_dir / f"{job.id}.out")
            err_path = str(self._output_dir / f"{job.id}.err")
            spec.stdout_path = out_path
            spec.stderr_path = err_path

            # ``keep_files=True`` only meaningful for batch-scheduler
            # executors (slurm/pbs/lsf/cobalt/...).  ``local`` ignores it.
            work_dir = _psij_dir() / 'work'
            work_dir.mkdir(parents=True, exist_ok=True)
            if _KEEP_PSIJ_FILES and executor_name in ('slurm', 'pbs', 'lsf',
                                                       'cobalt', 'flux'):
                from psij.executors.batch.batch_scheduler_executor \
                    import BatchSchedulerExecutorConfig
                ex_config = BatchSchedulerExecutorConfig(
                    keep_files=True, work_directory=work_dir)
                log.info("[psij] RADICAL_ORBIT_PSIJ_KEEP_FILES set: "
                         "executor=%s keep_files=True", executor_name)
            else:
                ex_config = psij.JobExecutorConfig(work_directory=work_dir)

            ex = psij.JobExecutor.get_instance(executor_name,
                                                config=ex_config)

            # Set poll interval for status updates
            if hasattr(ex, 'poll_interval'):
                ex.poll_interval = PSIJ_POLL_INTERVAL

            self._jobs[job.id] = job

            # Store submission metadata for later retrieval
            attribs = job_spec_dict.get('attributes', {})
            self._job_meta[job.id] = {
                'executable':  executable,
                'arguments':   arguments or [],
                'executor':    executor_name,
                'directory':   job_spec_dict.get('directory'),
                'queue_name':  attribs.get('queue_name'),
                'account':     attribs.get('account'),
                'node_count':  attribs.get('node_count'),
                'duration':    attribs.get('duration'),
            }
            if endpoint_name:
                self._job_meta[job.id]['endpoint_name']  = endpoint_name
                self._job_meta[job.id]['endpoint_owned'] = endpoint_owned

            # Register status callback BEFORE submit so no transitions are
            # missed; it shares the dedupe/payload path with the poll loop.
            job_id = job.id

            def _on_status(j, status):
                self._notify_state(job_id, status)

            job.set_job_status_callback(_on_status)

            try:
                ex.submit(job)
            except Exception as e:
                # never submitted: no further state will arrive from psij.
                # Record and notify FAILED (stays visible, stops pinning) --
                # unless psij's callback already reported a terminal state
                if self._job_states.get(job.id) not in TERMINAL_STATES:
                    self._job_states[job.id] = 'FAILED'
                    self.notify("job_status", {
                        "job_id": job.id, "state": 'FAILED',
                        "exit_code": None, "stdout": "",
                        "stderr": f"submit failed: {e}"})
                raise

            # Start background polling for job status updates
            self._start_polling()

            log.info("Submitted job %s to %s", job.id, executor_name)
            return {"job_id": job.id, "native_id": job.native_id}

        except Exception as e:
            log.exception("Job submission failed: %s", e)
            raise HTTPException(status_code=500, detail=str(e)) from e

    async def get_job_status(self, job_id: str,
                            stdout_offset: int = 0,
                            stderr_offset: int = 0) -> Dict[str, Any]:
        '''
        Get job status with metadata and optional stdout/stderr offset.
        '''
        job = self._jobs.get(job_id)
        if not job:
            raise HTTPException(status_code=404, detail=f"Job {job_id} not found")

        status    = job.status
        state_str = _normalize_state(status.state)
        state_str = self._effective_state(job_id, state_str)

        stdout_content = _read_output_file(job, 'stdout_path', stdout_offset)
        stderr_content = _read_output_file(job, 'stderr_path', stderr_offset)

        meta = self._job_meta.get(job_id, {})

        return {
            "job_id":        job_id,
            "native_id":     job.native_id,
            "state":         state_str,
            "message":       status.message,
            "exit_code":     status.exit_code,
            "time":          status.time,
            "executable":    meta.get('executable'),
            "arguments":     meta.get('arguments', []),
            "executor":      meta.get('executor'),
            "directory":     meta.get('directory'),
            "queue_name":    meta.get('queue_name'),
            "account":       meta.get('account'),
            "node_count":    meta.get('node_count'),
            "duration":      meta.get('duration'),
            "stdout":        stdout_content,
            "stderr":        stderr_content,
            "stdout_offset": _output_file_size(job, 'stdout_path'),
            "stderr_offset": _output_file_size(job, 'stderr_path'),
        }

    async def list_jobs(self) -> Dict[str, Any]:
        '''
        List all jobs in this session with current state and metadata.
        '''
        jobs = []
        for job_id, job in self._jobs.items():
            state_str = _normalize_state(job.status.state)
            state_str = self._effective_state(job_id, state_str)
            meta      = self._job_meta.get(job_id, {})
            jobs.append({
                "job_id":     job_id,
                "native_id":  job.native_id,
                "state":      state_str,
                "exit_code":  job.status.exit_code,
                "executable": meta.get('executable'),
                "arguments":  meta.get('arguments', []),
                "executor":   meta.get('executor'),
                "queue_name": meta.get('queue_name'),
                "account":    meta.get('account'),
                "node_count": meta.get('node_count'),
            })
        return {"jobs": jobs}

    async def cancel_job(self, job_id: str,
                         stop_endpoint=None) -> Dict[str, Any]:
        '''
        Cancel a job.

        For an *active* job that runs an endpoint this plugin launched,
        *stop_endpoint* (``name -> bool``, True when the stop request was
        sent) asks ORBIT to stop that endpoint first; the job then gets
        ``_cancel_grace()`` seconds to end on its own.  Only a confirmed end
        (a terminal state from psij or the batch system) skips
        ``job.cancel()`` and reports ``graceful: True``; otherwise the job is
        cancelled as well and the reply carries ``graceful: False``,
        ``endpoint_stopped: True``.  Other jobs (and calls without
        *stop_endpoint*) are cancelled at once, as before.
        '''
        job = self._jobs.get(job_id)
        if not job:
            raise HTTPException(status_code=404, detail=f"Job {job_id} not found")

        # Record intent *before* calling cancel() so any status update
        # that races with qdel gets mapped through _effective_state -- but
        # not for a job already finished: its final state stands
        sent    = False
        outcome = None
        if self._job_states.get(job_id) not in TERMINAL_STATES:
            self._cancelled_jobs.add(job_id)

            meta  = self._job_meta.get(job_id, {})
            name  = meta.get('endpoint_name') if meta.get('endpoint_owned') \
                    else None
            grace = _cancel_grace() if name and stop_endpoint else 0
            # A job that is not running cannot have registered the endpoint
            # under that name: whatever holds the name is not ours.
            if grace > 0 and not await self._job_active(job_id):
                log.info("[psij] cancel job %s: not running, endpoint %s not "
                         "stopped through ORBIT", job_id, name)
                grace = 0
            if grace > 0:
                try:
                    sent = bool(stop_endpoint(name))
                except Exception as e:
                    log.warning("[psij] stopping endpoint %s failed: %s",
                                name, e)
            if sent:
                log.info("[psij] cancel job %s: asked ORBIT to stop endpoint "
                         "%s, waiting up to %.0f s", job_id, name, grace)
                outcome = await self._wait_final(job_id, grace)
                if outcome == 'ended':
                    log.info("[psij] cancel job %s: endpoint %s stopped, job "
                             "ended without a batch cancel", job_id, name)
                    return {"job_id": job_id, "status": "canceled",
                            "graceful": True}
                if outcome == 'gone':
                    log.info("[psij] cancel job %s: left the queue after "
                             "stopping endpoint %s (end not confirmed) -- "
                             "cancelling it anyway", job_id, name)
                else:
                    log.warning("[psij] cancel job %s: still running %.0f s "
                                "after stopping endpoint %s -- cancelling the "
                                "job", job_id, grace, name)
        try:
            job.cancel()
        except Exception as e:
            # also after 'gone': cancelling an ended job is a no-op for psij
            # (final state) and scancel -Q, so an error here is a real failure
            # (e.g. the slurmctld outage that made squeue answer UNKNOWN)
            log.exception("Job cancellation failed: %s", e)
            raise HTTPException(status_code=500, detail=str(e)) from e
        ret = {"job_id": job_id, "status": "canceled"}
        if sent:
            ret.update(graceful=False, endpoint_stopped=True)
        return ret

    def _batch_backend(self, job_id: str):
        """The detected batch backend if *job_id* went through its executor
        (the native id of a ``local`` job is a pid, not a batch job id),
        else None."""
        meta    = self._job_meta.get(job_id, {})
        backend = batch_system.detect_batch_system()
        if self._jobs[job_id].native_id is not None \
                and backend.psij_executor == meta.get('executor') \
                and backend.psij_executor != 'local':
            return backend
        return None

    async def _job_active(self, job_id: str) -> bool:
        """Running now: psij says ACTIVE, or (psij polls the queue only every
        30 s) the batch system says RUNNING."""
        job = self._jobs[job_id]
        if _normalize_state(job.status.state) == 'ACTIVE':
            return True
        backend = self._batch_backend(job_id)
        return backend is not None and await asyncio.to_thread(
            backend.job_state, job.native_id) == batch_system.STATE_RUNNING

    async def _wait_final(self, job_id: str, grace: float) -> 'str | None':
        """Wait up to *grace* seconds for *job_id* to end.

        Returns ``'ended'`` for a terminal state from psij or the batch
        system, ``'gone'`` when the batch system lost the job after having
        seen it (``UNKNOWN`` ``UNKNOWN_TOLERANCE`` times in a row: squeue
        drops a finished job from its default listing at once on Perlmutter,
        but also answers UNKNOWN when it fails -- so not a confirmed end),
        and None on timeout.  psij notices a batch job's end only at its
        queue poll (30 s by default), hence the batch system is asked too."""
        job      = self._jobs[job_id]
        backend  = self._batch_backend(job_id)
        deadline = time.monotonic() + grace
        seen     = False      # batch state other than UNKNOWN seen
        unknown  = 0          # consecutive UNKNOWN polls after that
        while True:
            if _normalize_state(job.status.state) in TERMINAL_STATES:
                return 'ended'
            if backend is not None:
                state = await asyncio.to_thread(backend.job_state,
                                                job.native_id)
                if state in batch_system.TERMINAL_STATES:
                    return 'ended'
                if state != batch_system.STATE_UNKNOWN:
                    seen, unknown = True, 0
                elif seen:
                    unknown += 1
                    if unknown >= UNKNOWN_TOLERANCE:
                        return 'gone'
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            await asyncio.sleep(min(CANCEL_POLL, remaining))

    async def close(self) -> dict:
        '''
        Close the session and stop polling.

        The output directory is removed -- except the stdout/stderr of
        endpoint jobs (``submit_tunneled``), which are kept for post-mortem
        (their paths are logged) and age out with the stale-output cleanup.
        '''
        if self._poll_task:
            self._poll_task.cancel()
            try:
                await self._poll_task
            except asyncio.CancelledError:
                pass
            self._poll_task = None

        keep = [jid for jid, meta in self._job_meta.items()
                if meta.get('endpoint_name')]
        if keep and self._output_dir.exists():
            for jid in list(self._jobs):
                if jid in keep:
                    continue
                for ext in ('out', 'err'):
                    try:
                        (self._output_dir / f"{jid}.{ext}").unlink(
                            missing_ok=True)
                    except Exception as e:
                        log.debug("Failed to remove output of %s: %s", jid, e)
            for jid in keep:
                log.info("[psij] session %s closed: kept output of endpoint "
                         "job %s (endpoint %s): %s.{out,err}", self.sid, jid,
                         self._job_meta[jid]['endpoint_name'],
                         self._output_dir / jid)

        # Clean up this session's output directory
        elif self._output_dir.exists():
            try:
                shutil.rmtree(self._output_dir)
            except Exception as e:
                log.debug("Failed to remove output dir %s: %s",
                          self._output_dir, e)

        return await super().close()

    def _start_polling(self):
        '''
        Start the background polling task if not already running.
        '''
        if self._poll_task is None or self._poll_task.done():
            self._poll_task = asyncio.create_task(self._poll_jobs())

    async def _poll_jobs(self):
        '''
        Background task that polls job status and sends notifications.
        '''
        first = True
        while True:
            try:
                if first:
                    # Short delay on first poll to catch fast state transitions
                    await asyncio.sleep(0.5)
                    first = False
                else:
                    await asyncio.sleep(PSIJ_POLL_INTERVAL)

                # Check all jobs; _notify_state normalizes/dedupes/notifies.
                for job_id in list(self._jobs):
                    try:
                        self._notify_state(job_id)
                    except Exception as e:
                        log.debug("Error polling job %s: %s", job_id, e)

                # Check if all jobs are terminal - if so, stop polling
                if all(self._job_states.get(jid) in TERMINAL_STATES
                       for jid in self._jobs):
                    break

            except asyncio.CancelledError:
                break
            except Exception as e:
                log.debug("Polling error: %s", e)


class PSIJClient(PluginClient):
    """
    Client-side interface for the PSIJ plugin.
    """

    def submit_job(self, job_spec: Dict[str, Any], executor: str = 'local') -> Dict[str, Any]:
        """
        Submit a job.

        Args:
            job_spec (dict): The job specification.
            executor (str): The executor to use.

        Returns:
             dict: Job submission result (job_id, native_id).
        """
        self._require_session()

        url = self._url(ROUTE_SUBMIT.format(sid=self.sid))
        payload = {"job_spec": job_spec, "executor": executor}

        resp = self._http.post(url, json=payload)
        self._raise(resp, f"psij submit {job_spec.get('executable','?')!r} on {executor!r}")
        return resp.json()

    def get_job_status(self, job_id: str,
                       stdout_offset: int = 0,
                       stderr_offset: int = 0) -> Dict[str, Any]:
        """
        Get the status of a job.

        Args:
            job_id:        The job ID to query.
            stdout_offset: Byte offset for stdout (0 = full).
            stderr_offset: Byte offset for stderr (0 = full).

        Returns:
            Job status info including metadata and stdout/stderr.
        """
        self._require_session()

        url    = self._url(ROUTE_STATUS.format(sid=self.sid, job_id=job_id))
        params = {}
        if stdout_offset:
            params['stdout_offset'] = str(stdout_offset)
        if stderr_offset:
            params['stderr_offset'] = str(stderr_offset)

        resp = self._http.get(url, params=params)
        self._raise(resp, f"job status {job_id!r}")
        return resp.json()

    def list_jobs(self) -> Dict[str, Any]:
        """
        List all jobs in this session.

        Returns:
            dict with 'jobs' list.
        """
        self._require_session()

        resp = self._http.get(self._url(ROUTE_LIST_JOBS.format(sid=self.sid)))
        self._raise(resp)
        return resp.json()

    def cancel_job(self, job_id: str) -> Dict[str, Any]:
        """
        Cancel a job.

        Args:
            job_id: The job ID to cancel.

        Returns:
            Cancellation result.
        """
        self._require_session()

        url = self._url(ROUTE_CANCEL.format(sid=self.sid, job_id=job_id))

        resp = self._http.post(url)
        self._raise(resp, f"cancel job {job_id!r}")
        return resp.json()

    def submit_tunneled(self, job_spec: Dict[str, Any],
                        executor: str = 'local',
                        tunnel: str = 'none') -> Dict[str, Any]:
        """Submit a job that launches a child Endpoint service on a compute node.

        The ``job_spec.arguments`` list *must* contain ``-n <endpoint_name>`` or
        ``--name <endpoint_name>`` so the child endpoint can register under the
        correct name.

        Args:
            job_spec: PsiJ job specification dict.  ``arguments`` must
                      include ``-n <endpoint_name>``.
            executor: PsiJ executor name (default: ``"local"``).
                      ``"auto"``: that of the batch system the endpoint
                      detects (``"local"`` if none).
            tunnel:   SSH tunnel mode for the child's broker connection.
                      One of:

                      * ``'none'``    — child connects directly to the
                                        broker.  No SSH spawned anywhere.
                      * ``'forward'`` — child opens its own outbound
                                        ``ssh -L`` to the login host
                                        (compute → login).  Suitable
                                        where outbound SSH from compute
                                        is permitted and login → compute
                                        is blocked (Aurora, Perlmutter).
                      * ``'reverse'`` — login-side parent opens
                                        ``ssh -R`` to the compute host
                                        (login → compute).  Suitable
                                        where compute → login SSH is
                                        blocked but login → compute
                                        works (Odo).

                      Hard-rejects any other value (including ``True`` /
                      ``False``) — there is no boolean back-compat.

        Returns:
            dict with ``job_id``, ``native_id``, and ``endpoint_name``.

        Raises:
            ValueError:   If *tunnel* is not one of the three string values.
            RuntimeError: If the server returns an error response.
        """
        if tunnel not in ('none', 'forward', 'reverse'):
            raise ValueError(
                f"tunnel must be one of 'none' / 'forward' / 'reverse'; "
                f"got {tunnel!r}")

        self._require_session()

        url     = self._url(ROUTE_SUBMIT_TUNNELED.format(sid=self.sid))
        payload = {"job_spec": job_spec, "executor": executor, "tunnel": tunnel}

        resp = self._http.post(url, json=payload)
        self._raise(resp, f"psij submit_tunneled on {executor!r}")
        return resp.json()

    def tunnel_status(self, endpoint_name: str) -> Dict[str, Any]:
        """Return the current tunnel status for a named endpoint.

        This endpoint is session-less (no session required).

        Args:
            endpoint_name: The logical name of the child endpoint service.

        Returns:
            dict with fields:

            - ``endpoint_name`` — echoed back.
            - ``status`` — one of ``"pending"``, ``"active"``, ``"failed"``,
                ``"done"``, or ``"no_tunnel"``.
            - ``port`` — assigned tunnel port (int) once active, else null.
            - ``pid`` — SSH process PID, once spawned, else null.
        """
        resp = self._http.get(self._url(
            ROUTE_TUNNEL_STATUS.format(endpoint_name=endpoint_name)))
        self._raise(resp, f"tunnel_status {endpoint_name!r}")
        return resp.json()


class PluginPSIJ(Plugin):
    '''
    PSIJ plugin for ORBIT.

    This plugin provides an interface to submit and manage jobs via the
    `psij-python` library.
    '''

    plugin_name = "psij"
    default_roles = ('login', 'standalone')
    session_class = PSIJSession
    client_class = PSIJClient
    version = '0.0.1'

    ui_config = {
        "icon": "🚀",
        "title": "PsiJ Jobs",
        "description": "Submit and monitor HPC batch jobs via PsiJ.",
        "forms": [{
            "id": "submit",
            "title": "📝 Submit Job",
            "layout": "grid2",
            "fields": [
                {"name": "exec", "type": "text", "label": "Executable",
                 "default": "radical-orbit-endpoint-wrapper.sh", "css_class": "p-exec",
                 "column": 0},
                {"name": "args", "type": "text", "label": "Arguments (space-separated)",
                 "placeholder": "auto-filled with --url and --name",
                 "css_class": "p-args", "column": 0},
                {"name": "executor", "type": "select", "label": "Executor",
                 "options": ["local", "slurm", "pbs", "lsf"],
                 "css_class": "p-executor", "column": 0},
                {"name": "queue", "type": "text", "label": "Queue / Partition",
                 "placeholder": "optional", "required": False,
                 "css_class": "p-queue", "column": 1},
                {"name": "account", "type": "text", "label": "Account / Project",
                 "placeholder": "optional", "required": False,
                 "css_class": "p-account", "column": 1},
                {"name": "duration", "type": "text", "label": "Duration (seconds)",
                 "placeholder": "e.g. 600", "required": False,
                 "css_class": "p-duration", "column": 1},
                {"name": "node_count", "type": "number", "label": "Number of Nodes",
                 "placeholder": "e.g. 1", "required": False,
                 "css_class": "p-node-count", "column": 1},
                {"name": "custom", "type": "custom_attributes", "label": "🔧 Custom Attributes",
                 "required": False, "css_class": "p-custom-attr", "column": 1},
            ],
            "submit": {"label": "🚀 Submit Job", "style": "success"}
        }],
        "monitors": [{
            "id": "jobs",
            "title": "📊 Job Monitor",
            "type": "task_list",
            "css_class": "psij-output",
            "empty_text": "No jobs submitted yet."
        }],
        "notifications": {
            "topic": "job_status",
            "id_field": "job_id",
            "state_field": "state"
        }
    }

    @classmethod
    def is_enabled(cls, app: FastAPI) -> bool:
        """PsiJ loads on any host, including a broker embedded on a login
        node — batch system access matters, not the participant role."""
        return True

    def __init__(self, app: FastAPI, instance_name: str = "psij"):
        super().__init__(app, instance_name)

        # watcher tasks keyed by endpoint_name (plugin-level, survive session cleanup)
        self._watchers: dict = {}

        # Reverse-tunnel SSH processes keyed by endpoint_name (parent side
        # only — forward-mode tunnels live in the child process and are
        # invisible from here).
        self._tunnel_procs: dict = {}

        # job_id -> error message for jobs we cancelled because their
        # tunnel setup failed.  Read by ``get_job_status`` to override
        # the underlying CANCELLED state to FAILED with context.  An
        # entry is overwritten on next cancel for the same job_id; we
        # never pop on read (repeated reads return a stable result).
        self._failure_reasons: dict = {}

        # Ensure relay directory exists at startup
        tunnel.relay_dir()

        self._app.router.on_shutdown.append(self._cleanup_watchers)

        self.add_route_post(ROUTE_SUBMIT,          self.submit_job)
        self.add_route_post(ROUTE_SUBMIT_TUNNELED, self.submit_tunneled)
        self.add_route_get (ROUTE_TUNNEL_STATUS,   self.tunnel_status)
        self.add_route_get (ROUTE_STATUS,          self.get_job_status)
        self.add_route_get (ROUTE_LIST_JOBS,       self.list_jobs)
        self.add_route_post(ROUTE_CANCEL,          self.cancel_job)

    async def submit_job(self, request: Request) -> dict:
        sid = request.path_params['sid']
        data = await request.json()
        job_spec = data.get('job_spec', {})
        executor = data.get('executor', 'local')

        return await self._forward(sid, PSIJSession.submit_job,
                                 job_spec_dict=job_spec,
                                 executor_name=executor)

    async def get_job_status(self, request: Request) -> dict:
        sid    = request.path_params['sid']
        job_id = request.path_params['job_id']
        so     = int(request.query_params.get('stdout_offset', '0'))
        se     = int(request.query_params.get('stderr_offset', '0'))
        status = await self._forward(sid, PSIJSession.get_job_status,
                                     job_id=job_id,
                                     stdout_offset=so,
                                     stderr_offset=se)
        # If we cancelled this job because its tunnel setup failed,
        # override the underlying CANCELLED state with FAILED + the
        # actual reason.  Operator-initiated cancels (no entry in
        # ``_failure_reasons``) keep their natural CANCELLED state.
        err = self._failure_reasons.get(job_id)
        if err:
            status['state'] = 'FAILED'
            status['error'] = err
        return status

    async def list_jobs(self, request: Request) -> dict:
        sid = request.path_params['sid']
        return await self._forward(sid, PSIJSession.list_jobs)

    async def cancel_job(self, request: Request) -> dict:
        sid = request.path_params['sid']
        job_id = request.path_params['job_id']
        return await self._forward(sid, PSIJSession.cancel_job, job_id=job_id,
                                   stop_endpoint=self._stop_endpoint)

    def _endpoint_connected(self, name: str) -> bool:
        """True if *name* is a live participant: asked of the broker when
        psij is broker-hosted, else of the host runtime's topology."""
        caller = getattr(self._app.state, 'broker_caller', None)
        if caller is not None:
            return caller.connected(name)
        svc  = getattr(self._app.state, 'endpoint_service', None)
        topo = getattr(svc, 'topology', None)
        if not callable(topo):
            return False
        info = topo().get(name)
        return bool(info) and info.get('liveness') != 'lost'

    def _stop_endpoint(self, name: str) -> bool:
        """Ask the broker to disconnect (and so terminate) endpoint *name*.

        Only called for an endpoint this plugin launched (``submit_tunneled``,
        name not connected at submit time).  Broker-hosted psij schedules the
        broker's own disconnect; on an endpoint it sends the broker the
        ``disconnect`` control.  Returns False -- the caller then cancels the
        job right away -- when the host has no control path, *name* is the
        host itself, or *name* is not connected (a pending job, or the
        endpoint already gone)."""
        caller = getattr(self._app.state, 'broker_caller', None)
        svc    = getattr(self._app.state, 'endpoint_service', None)
        own    = getattr(self._app.state, 'endpoint_name', None)
        if name == own or not self._endpoint_connected(name):
            return False
        if caller is not None:
            caller.disconnect_threadsafe(name)
            return True
        disconnect = getattr(svc, 'disconnect_endpoint', None)
        if disconnect is None:
            return False
        return disconnect(name)

    # ─────────────────────────────────────────────────────────────────────────
    #  Endpoint-job submission with optional reverse SSH tunnel
    # ─────────────────────────────────────────────────────────────────────────

    async def submit_tunneled(self, request: Request) -> dict:
        """Submit a job that starts a new Endpoint service on a compute node.

        The job *must* pass ``-n``/``--name <endpoint_name>`` in its arguments so
        the child endpoint service can register under the correct name.

        Tunnel direction is selected by the ``tunnel`` field:

        * ``'none'``    — no SSH tunnel; child connects directly to the broker.
        * ``'forward'`` — child opens its own outbound ``ssh -L`` back to
                          this login node (compute → login).  We inject
                          ``--tunnel forward`` and ``--tunnel-via <login>``
                          into the child's argv.  The child writes the
                          rendezvous file itself; the parent watcher
                          only observes job state.
        * ``'reverse'`` — *parent* (this plugin) opens ``ssh -R`` to the
                          compute node once the job reaches RUNNING and
                          writes the rendezvous file with the remote
                          port allocated by the compute-side sshd.  We
                          inject only ``--tunnel reverse`` so the child
                          waits for the rendezvous file.

        Request body JSON fields:

        - ``job_spec``  (dict)  — PsiJ job specification.
        - ``executor``  (str)   — PsiJ executor name (default: ``"local"``).
        - ``tunnel``    (str)   — One of ``'none'``, ``'forward'``, ``'reverse'``
                                  (default: ``'none'``).  Boolean values
                                  are *not* accepted.

        Returns:
            JSON with ``job_id``, ``native_id``, and ``endpoint_name``.

        Raises:
            HTTPException: 400 if ``tunnel`` is not one of the three string
                values; 422 if ``-n``/``--name`` is missing from
                ``job_spec.arguments``; 409 if a tunnel watcher for the same
                endpoint name is already active.
        """
        sid  = request.path_params['sid']
        data = await request.json()

        job_spec = data.get('job_spec', {})
        executor = data.get('executor', 'local')
        mode     = data.get('tunnel', 'none')   # not ``tunnel`` — that's the module

        if mode not in ('none', 'forward', 'reverse'):
            raise HTTPException(
                status_code=400,
                detail=f"tunnel must be one of 'none' / 'forward' / 'reverse'; "
                       f"got {mode!r}")

        # --- resolve endpoint name from arguments ---
        args = list(job_spec.get('arguments') or [])
        endpoint_name = None
        for i, a in enumerate(args[:-1]):
            if a in ('-n', '--name'):
                endpoint_name = args[i + 1]
                break

        if not endpoint_name:
            raise HTTPException(
                status_code=422,
                detail="submit_tunneled requires -n/--name <endpoint_name> in job_spec.arguments")

        # --- guard against duplicate watchers ---
        existing = self._watchers.get(endpoint_name)
        if existing and not existing.done():
            raise HTTPException(
                status_code=409,
                detail=f"Tunnel watcher already active for endpoint '{endpoint_name}'")

        # --- clear stale rendezvous files + inject child-side flags ---
        if mode != 'none':
            tunnel.rendezvous_clear(endpoint_name)  # drop any prior-run files

            if '--tunnel' not in args:
                args.extend(['--tunnel', mode])
            if mode == 'forward' and '--tunnel-via' not in args:
                # Forward mode: child needs to know which login host to ssh to.
                args.extend(['--tunnel-via', socket.gethostname()])

            job_spec = dict(job_spec)
            job_spec['arguments'] = args

        # An endpoint already connected under this name is not ours: cancel
        # must never stop it (see ``_stop_endpoint``).
        owned = not self._endpoint_connected(endpoint_name)
        if not owned:
            log.warning("[psij] submit_tunneled: endpoint %s is already "
                        "connected -- cancelling this job will not stop it "
                        "through ORBIT", endpoint_name)
        resp = await self._forward(sid, PSIJSession.submit_job,
                                   job_spec_dict=job_spec,
                                   executor_name=executor,
                                   endpoint_name=endpoint_name,
                                   endpoint_owned=owned)

        if mode != 'none':
            native_id = resp.get('native_id')
            job_id    = resp.get('job_id')
            log.info("[psij] submit_tunneled mode=%s: endpoint=%s job_id=%s "
                     "native_id=%s -- watcher started",
                     mode, endpoint_name, job_id, native_id)
            if mode == 'forward':
                watch = self._watch_forward(endpoint_name, native_id)
            else:
                watch = self._watch_reverse(sid, endpoint_name,
                                            native_id, job_id)
            self._watchers[endpoint_name] = asyncio.create_task(watch)

        # Augment response with endpoint_name for caller convenience
        resp['endpoint_name'] = endpoint_name
        return resp

    async def tunnel_status(self, request: Request) -> dict:
        """Return the current tunnel status for a named endpoint.

        Path param: ``endpoint_name``

        Returns a JSON object with fields:

        - ``endpoint_name``  — echoed back.
        - ``status``     — one of ``"pending"``, ``"active"``, ``"failed"``,
                           ``"done"``, or ``"no_tunnel"``.
        - ``port``       — allocated tunnel port (int) once the child endpoint
                           has published it, else null.
        - ``pid``        — SSH process PID on the compute node (read from
                           the pid rendezvous file) once active, else null.
        """
        endpoint_name = request.path_params['endpoint_name']
        port = tunnel.rendezvous_read(endpoint_name, 'port')
        pid  = tunnel.rendezvous_read(endpoint_name, 'pid')

        task = self._watchers.get(endpoint_name)
        if task is None:
            status = 'no_tunnel'
        elif port is not None:
            # Relay file present → child endpoint successfully published its port.
            # The SSH process lives on the compute node and is not observable
            # from here, so ``active`` is terminal from the login's point of
            # view.
            status = 'active'
        elif task.done():
            # Watcher finished without a port file → the job terminated or
            # the child never published. Report as failed.
            status = 'failed'
        else:
            # Watcher still running, waiting for the child to publish.
            status = 'pending'

        return {'endpoint_name': endpoint_name,
                'status':    status,
                'port':      port,
                'pid':       pid}

    # ─────────────────────────────────────────────────────────────────────────
    #  Internal tunnel helpers
    # ─────────────────────────────────────────────────────────────────────────

    def _reverse_broker_target(self) -> tuple:
        """Resolve the ``(host, port)`` the reverse ``ssh -R`` forwards to.

        Same value the child would resolve from its broker URL, handed to
        OpenSSH's ``-R`` spec.
        """
        broker_url = getattr(self._app.state, 'broker_url', '') or ''
        parsed = urlparse(broker_url)
        host = parsed.hostname or 'localhost'
        port = parsed.port or (443 if parsed.scheme in ('https', 'wss') else 8000)
        return host, port

    async def _watch_forward(self, endpoint_name: str, native_id) -> None:
        """Observe a forward-mode tunneled job until its port file appears.

        Forward mode (compute → login): the child opens its own ``ssh -L``
        and writes the rendezvous port file, so this watcher only polls job
        state.  When the job goes terminal or vanishes before the file
        appears the failure already surfaces as the job's natural ``FAILED``
        state, so there is nothing to clean up here.
        """
        batch = batch_system.detect_batch_system()
        log.info("[psij] forward watcher for endpoint '%s' (native=%s, "
                 "backend=%s)", endpoint_name, native_id, batch.name)

        last_state     = None
        seen_known     = False
        unknown_streak = 0
        for attempt in range(300):       # up to ~10 min (2s × 300)
            await asyncio.sleep(2)

            if tunnel.rendezvous_read(endpoint_name) is not None:
                log.info("[psij] endpoint '%s' forward tunnel active",
                         endpoint_name)
                return

            state = await asyncio.to_thread(batch.job_state, native_id)

            if state == batch_system.STATE_UNKNOWN:
                unknown_streak += 1
            else:
                seen_known     = True
                unknown_streak = 0

            if state != last_state or attempt % 30 == 0:
                log.info("[psij] forward watcher endpoint=%s job=%s state=%r "
                         "(attempt %d/300)", endpoint_name, native_id,
                         state or '(unknown)', attempt)
                last_state = state

            if state in batch_system.TERMINAL_STATES:
                log.warning("[psij] job %s ended with state %s — forward tunnel "
                            "port file never appeared", native_id, state)
                return

            if seen_known and unknown_streak >= UNKNOWN_TOLERANCE:
                log.warning("[psij] job %s vanished from queue (state=UNKNOWN x "
                            "%d) — forward tunnel port file never appeared",
                            native_id, unknown_streak)
                return

        log.warning("[psij] forward watcher for endpoint '%s' timed out",
                    endpoint_name)

    async def _watch_reverse(self, sid: str, endpoint_name: str, native_id,
                             job_id: 'str | None') -> None:
        """Drive a reverse-mode tunnel and tear it down when the job ends.

        Reverse mode (login → compute): the child publishes its compute
        hostname in the ``.req`` rendezvous file; we spawn ``ssh -R`` from
        this side, which writes the port file the child then reads.  On any
        spawn failure — or the job going terminal / vanishing before the
        tunnel comes up — we record a reason via :meth:`_fail_tunnel` and
        cancel the now-useless allocation, so the client sees ``FAILED``
        (with our reason) via :meth:`get_job_status`.  A plain operator
        cancel keeps its natural ``CANCELLED`` state.
        """
        batch = batch_system.detect_batch_system()
        broker_host, broker_port = self._reverse_broker_target()
        log.info("[psij] reverse watcher for endpoint '%s' (job=%s native=%s "
                 "backend=%s)", endpoint_name, job_id, native_id, batch.name)

        ssh_proc       = None
        last_state     = None
        seen_known     = False
        unknown_streak = 0
        try:
            for attempt in range(300):       # up to ~10 min (2s × 300)
                await asyncio.sleep(2)

                # Success: the remote port has been published.
                if tunnel.rendezvous_read(endpoint_name) is not None:
                    log.info("[psij] endpoint '%s' reverse tunnel active",
                             endpoint_name)
                    await self._await_reverse_teardown(
                        endpoint_name, native_id, ssh_proc, batch)
                    return

                state = await asyncio.to_thread(batch.job_state, native_id)

                # Spawn ssh -R once the child publishes its hostname via .req.
                # The .req file — not job state — is the authoritative "child
                # is ready" signal: squeue reports UNKNOWN for a short job's
                # whole lifetime on some clusters, while .req can only exist
                # once the child is actually running on its compute node.
                if ssh_proc is None:
                    try:
                        req = tunnel.rendezvous_wait(endpoint_name)
                    except (ValueError, OSError) as exc:
                        await self._fail_tunnel(
                            sid, endpoint_name, job_id, native_id,
                            f"reverse SSH: .req file unreadable: {exc}")
                        return
                    if req is not None:
                        compute_host = req.get('hostname')
                        if not compute_host:
                            await self._fail_tunnel(
                                sid, endpoint_name, job_id, native_id,
                                "reverse SSH: .req file has no 'hostname' field")
                            return
                        log.info("[psij] reverse: child .req hostname=%s for "
                                 "job %s, spawning ssh -R to %s:%s", compute_host,
                                 native_id, broker_host, broker_port)
                        ssh_proc = await self._spawn_reverse_ssh(
                            sid, endpoint_name, native_id, job_id,
                            compute_host, broker_host, broker_port, batch)
                        if ssh_proc is None:
                            return   # spawn failed; _fail_tunnel already fired

                if state == batch_system.STATE_UNKNOWN:
                    unknown_streak += 1
                else:
                    seen_known     = True
                    unknown_streak = 0

                if state != last_state or attempt % 30 == 0:
                    log.info("[psij] reverse watcher endpoint=%s job=%s state=%r "
                             "(attempt %d/300)", endpoint_name, native_id,
                             state or '(unknown)', attempt)
                    last_state = state

                if state in batch_system.TERMINAL_STATES:
                    log.warning("[psij] job %s ended with state %s before "
                                "reverse tunnel came up", native_id, state)
                    if ssh_proc is not None:
                        await self._fail_tunnel(
                            sid, endpoint_name, job_id, native_id,
                            f"reverse SSH spawned but rendezvous file never "
                            f"appeared (job {state})", spawn_proc=ssh_proc)
                    elif state != batch_system.STATE_CANCELLED:
                        # A plain operator cancel (CANCELLED) is left as-is;
                        # any other terminal state means the child never got
                        # to write .req, which is a tunnel failure.
                        await self._fail_tunnel(
                            sid, endpoint_name, job_id, native_id,
                            f"child never wrote .req (job ended {state} before "
                            f"reverse tunnel could be set up)")
                    return

                if seen_known and unknown_streak >= UNKNOWN_TOLERANCE:
                    log.warning("[psij] job %s vanished from queue (state="
                                "UNKNOWN x %d) — reverse tunnel never came up",
                                native_id, unknown_streak)
                    if ssh_proc is not None:
                        await self._fail_tunnel(
                            sid, endpoint_name, job_id, native_id,
                            f"reverse SSH spawned but job vanished "
                            f"(UNKNOWN x {unknown_streak})", spawn_proc=ssh_proc)
                    return

            log.warning("[psij] reverse watcher for endpoint '%s' timed out",
                        endpoint_name)
            await self._fail_tunnel(
                sid, endpoint_name, job_id, native_id,
                "tunnel watcher timed out before rendezvous file appeared",
                spawn_proc=ssh_proc)
        finally:
            if ssh_proc is not None and ssh_proc.poll() is None:
                tunnel.cleanup_tunnel(ssh_proc, endpoint_name)
                self._tunnel_procs.pop(endpoint_name, None)

    async def _spawn_reverse_ssh(self, sid: str, endpoint_name: str, native_id,
                                 job_id: 'str | None', compute_host: str,
                                 broker_host: str, broker_port: int, batch):
        """Spawn ``ssh -R`` to *compute_host*, retrying briefly.

        Returns the SSH process on success.  On failure records the reason
        via :meth:`_fail_tunnel` (which cancels the job) and returns ``None``
        so the caller stops watching.  The retry tolerates the
        pam_slurm_adopt race where a compute node's sshd briefly refuses
        login-node logins just after the job registers.
        """
        last_exc = None
        for spawn_attempt in range(30):
            try:
                proc, port = await asyncio.to_thread(
                    tunnel.spawn_reverse_tunnel,
                    compute_host, broker_host, broker_port, endpoint_name)
            except Exception as exc:
                last_exc = exc
                if await asyncio.to_thread(batch.job_state, native_id) \
                        in batch_system.TERMINAL_STATES:
                    await self._fail_tunnel(
                        sid, endpoint_name, job_id, native_id,
                        f"reverse SSH spawn failed and job went terminal: {exc}")
                    return None
                if spawn_attempt == 0:
                    log.info("[psij] reverse: first ssh -R spawn rejected "
                             "(likely pam_slurm_adopt race), retrying: %s", exc)
                else:
                    log.debug("[psij] reverse: ssh -R spawn retry %d/30: %s",
                              spawn_attempt + 1, exc)
                await asyncio.sleep(1)
                continue
            self._tunnel_procs[endpoint_name] = proc
            log.info("[psij] reverse: ssh -R for endpoint '%s' active on remote "
                     "port %d", endpoint_name, port)
            return proc
        await self._fail_tunnel(
            sid, endpoint_name, job_id, native_id,
            f"reverse SSH spawn failed after 30 attempts: {last_exc}")
        return None

    async def _await_reverse_teardown(self, endpoint_name: str, native_id,
                                      ssh_proc, batch) -> None:
        """Poll a live reverse tunnel's job until it ends, then tear down ssh -R."""
        try:
            while True:
                await asyncio.sleep(5)
                state = await asyncio.to_thread(batch.job_state, native_id)
                if state in batch_system.TERMINAL_STATES \
                        or state == batch_system.STATE_UNKNOWN:
                    log.info("[psij] reverse: job %s reached %s — tearing down "
                             "ssh -R for endpoint %s", native_id, state,
                             endpoint_name)
                    return
                if ssh_proc is not None and ssh_proc.poll() is not None:
                    log.warning("[psij] reverse: ssh -R for endpoint %s exited "
                                "(rc=%s) while job %s still running",
                                endpoint_name, ssh_proc.returncode, native_id)
                    return
        finally:
            if ssh_proc is not None:
                tunnel.cleanup_tunnel(ssh_proc, endpoint_name)
            self._tunnel_procs.pop(endpoint_name, None)
            tunnel.rendezvous_clear(endpoint_name)

    async def _fail_tunnel(self, sid: str, endpoint_name: str,
                           job_id: 'str | None', native_id, reason: str,
                           spawn_proc=None) -> None:
        """Record a tunnel failure and cancel the now-useless job.

        The recorded reason surfaces via :meth:`get_job_status` as a
        synthesised ``state='FAILED'`` plus an ``error`` field.  The cancel
        goes through the owning session (via ``sid``) to release the
        allocation.
        """
        log.error("[psij] tunnel failed for endpoint '%s' (job %s): %s",
                  endpoint_name, job_id, reason)
        if job_id:
            self._failure_reasons[job_id] = reason
        if spawn_proc is not None:
            tunnel.cleanup_tunnel(spawn_proc, endpoint_name)
            self._tunnel_procs.pop(endpoint_name, None)
        # Clear rendezvous files on every failure path so a fast re-submit
        # can't pick up stale state.
        tunnel.rendezvous_clear(endpoint_name)
        if job_id is not None:
            try:
                # Fire-and-forget — the watcher has already failed-marked it.
                await self._forward(sid, PSIJSession.cancel_job,
                                    job_id=str(job_id))
            except Exception as exc:
                log.warning("[psij] cancel after tunnel failure raised: %s",
                            exc)

    async def _cleanup_watchers(self) -> None:
        """Cancel all watcher tasks + tear down any open reverse SSH
        processes on plugin shutdown."""
        for _, task in list(self._watchers.items()):
            task.cancel()
        self._watchers.clear()
        for endpoint_name, proc in list(self._tunnel_procs.items()):
            tunnel.cleanup_tunnel(proc, endpoint_name)
            tunnel.rendezvous_clear(endpoint_name)
        self._tunnel_procs.clear()



