'''
Rhapsody Plugin for ORBIT.

Exposes the RHAPSODY Session/Task API so that remote clients can submit
and monitor compute / AI tasks on endpoint nodes.
'''

import asyncio
import base64
import copy
import functools
import importlib
import importlib.util
import json
import logging
import math
import os
import re
import threading
import time
import uuid

from collections import OrderedDict

from fastapi import FastAPI, HTTPException, Request

from .plugin_session_base import PluginSession, _takes_session
from .plugin_base import Plugin, DEFAULT_SID
from .plugin_base import resolve_frame_cap as _resolve_frame_cap
from .client import PluginClient
from .protocol import FRAME_CAP

log = logging.getLogger("radical.orbit")

# ---------------------------------------------------------------------------
# Route templates — single-sourced so the ``add_route_*`` registration and the
# client-helper (and broker-hosted dispatcher) URL formatting cannot drift.
# Each template doubles as the ``add_route_*`` path (``{name}`` = path param)
# and as a ``.format(...)`` string for the helpers.  Every rhapsody route is
# formatted by a ``RhapsodyClient`` helper, so all of them are lifted here.
# ---------------------------------------------------------------------------
ROUTE_SUBMIT      = 'submit/{sid}'
ROUTE_WAIT        = 'wait/{sid}'
ROUTE_LIST_TASKS  = 'list_tasks/{sid}'
ROUTE_TASK        = 'task/{sid}/{uid}'
ROUTE_CANCEL      = 'cancel/{sid}/{uid}'
ROUTE_CANCEL_ALL  = 'cancel_all/{sid}'
ROUTE_DATA_START     = 'data_start/{sid}'
ROUTE_DATA_ENDPOINTS = 'data_endpoints/{sid}'
ROUTE_DATA_SHUTDOWN  = 'data_shutdown/{sid}/{name}'

# data backend names travel as a URL path segment (data_shutdown)
DATA_NAME_RE = re.compile(r'[A-Za-z0-9_.-]+')

TERMINAL_STATES     = {'DONE', 'FAILED', 'CANCELED', 'COMPLETED'}
NOTIFY_BATCH_SIZE   = 1024             # max tasks per bulk notification
NOTIFY_BATCH_WINDOW = 0.25             # seconds to accumulate before flush

# Both budgets below are halves of the transport frame cap.  The *effective*
# cap is resolved per plugin from the hosting runtime (see
# ``_resolve_frame_cap``) because it is tunable; these module constants are
# the protocol-default fallback, and the default for a session built without
# a plugin (direct construction, tests).
BUDGET_RATIO        = 2

# Byte budget for one submit batch (the client splits large submissions):
# half the protocol frame cap, the same margin the budgets below keep for
# the envelope and for a peer tuned to a smaller cap.
WS_PAYLOAD_LIMIT    = FRAME_CAP // BUDGET_RATIO

# Cumulative payload budget for one notification frame.  ``NOTIFY_BATCH_SIZE``
# alone cannot bound a batch: a single completion may carry an encoded
# ``return_value`` of up to the return-value limit, so a handful of them
# exceeds the frame cap, the transport drops the frame, and every waiter
# hangs.  Flushes therefore split on bytes as well as on count — the same
# size-aware batching the client applies to submission (WS_PAYLOAD_LIMIT).
NOTIFY_BATCH_BYTES  = FRAME_CAP // BUDGET_RATIO

# Size bound for one encoded ``return_value``.  The frame cap bounds the
# *whole* notification / response frame, so a single result may claim at most
# a fraction of it.  A larger result is reported as a task error instead of
# being encoded: an oversized frame is dropped by the transport, which would
# leave the client waiting forever, and truncating would hand back a corrupt
# object.
RETURN_VALUE_LIMIT  = FRAME_CAP // BUDGET_RATIO

# Size bound (UTF-8 bytes) for the stdout and for the stderr a terminal
# notification carries.  Unlike a return value, output can be shortened
# meaningfully: a longer stream keeps its tail behind a truncation marker,
# and the full text stays available via this session's ``get_task``.  Both
# streams together claim a quarter of the frame, so a payload at the
# return-value limit still fits one frame.
OUTPUT_RATIO        = 8
OUTPUT_NOTIFY_LIMIT = FRAME_CAP // OUTPUT_RATIO

# How long a finished task stays queryable (seconds), on the endpoint
# (get_task / wait_tasks / list_tasks) and in the client's completion
# accumulator.  Without a bound, a long-lived session keeps every task it
# ever ran.  A pending wait_tasks call keeps the results it has seen.
FINISHED_RETAIN_S   = 3600.0

# Endpoint-level override for the coalescing window above (seconds).  The
# default trades ~250 ms of completion latency for fewer WS frames; a
# latency-sensitive endpoint (co-located service, sequential task round
# trips) sets `0`: the flush runs on the next loop iteration.
ENV_NOTIFY_WINDOW   = 'RADICAL_ORBIT_RHAPSODY_NOTIFY_WINDOW'

# Endpoint-level telemetry switch: rhapsody session telemetry (when its
# ``[telemetry]`` extra is installed) is on unless this is set to one of
# ``0`` / ``false`` / ``no`` / ``off``.  Resolved once per process.
ENV_TELEMETRY       = 'RADICAL_ORBIT_RHAPSODY_TELEMETRY'

# Guard optional dependencies
try:
    import rhapsody as rh
except ImportError:
    rh = None

import cloudpickle as _cp
import msgpack
from . import _prof as rprof


BACKEND_KWARGS_ENV = 'RADICAL_ORBIT_RHAPSODY_BACKEND_KWARGS'
DEFAULT_BACKENDS   = ('dragon_native',)    # a session's backends when none named


def _check_backend_kwargs(value, what: str) -> dict[str, dict]:
    """Return *value* if it maps backend names to keyword dicts.

    Raises ``ValueError`` naming *what* (the request field or env var)
    otherwise.  ``None`` is an empty map.
    """
    if value is None:
        return {}
    if not isinstance(value, dict) or not all(
            isinstance(k, str) and isinstance(v, dict)
            for k, v in value.items()):
        raise ValueError(f"{what} must map backend names to dicts of "
                         f"constructor keyword arguments")
    for name, kwargs in value.items():
        if 'backend_name' in kwargs:     # get_backend's own first parameter
            raise ValueError(f"{what}: 'backend_name' is not a constructor "
                             f"keyword argument (backend {name!r})")
    return value


def _resolve_backend_kwargs_env() -> dict[str, dict]:
    """Read the operator's default backend kwargs from the environment.

    ``$RADICAL_ORBIT_RHAPSODY_BACKEND_KWARGS`` holds JSON of the request
    field's shape.  Read once per plugin; an invalid value logs an error
    and is ignored, like the other rhapsody env settings, so it cannot fail
    every later request.
    """
    raw = os.environ.get(BACKEND_KWARGS_ENV, '').strip()
    if not raw:
        return {}
    try:
        return _check_backend_kwargs(json.loads(raw), f"${BACKEND_KWARGS_ENV}")
    except ValueError as e:          # json.JSONDecodeError included
        log.error("[rhapsody] invalid $%s ignored: %s", BACKEND_KWARGS_ENV, e)
        return {}


@functools.cache
def _telemetry_available() -> bool:
    """Whether rhapsody's ``[telemetry]`` extra (opentelemetry-sdk) is
    installed.  Probed up front because rhapsody 0.4 fails only inside
    ``start_telemetry()``, after wiring a half-built manager into the
    session.  Cached, so the warning is logged once per process.
    """
    try:
        ok = importlib.util.find_spec('opentelemetry.sdk') is not None
    except ImportError:              # parent package missing
        ok = False
    if not ok:
        log.warning("rhapsody telemetry disabled: opentelemetry-sdk "
                    "(the rhapsody [telemetry] extra) is not installed")
    return ok


@functools.cache
def _resolve_telemetry() -> bool:
    """Whether ``$RADICAL_ORBIT_RHAPSODY_TELEMETRY`` leaves telemetry on.

    Unset means on.  An unrecognised value warns and keeps the default.
    Cached, so the switch is read (and any warning logged) once per process.
    """
    raw = os.environ.get(ENV_TELEMETRY, '').strip().lower()
    if raw in ('0', 'false', 'no', 'off'):
        return False
    if raw not in ('', '1', 'true', 'yes', 'on'):
        log.warning("[rhapsody] invalid %s=%r — telemetry stays on",
                    ENV_TELEMETRY, raw)
    return True


def _json_safe(v):
    """Coerce *v* to a JSON-serializable form.

    Backend-specific kwargs (e.g. dragon ``Policy`` objects passed via
    ``task_backend_specific_kwargs``) are not JSON-encodable; without
    this, any read of the cached task dict (list_tasks / wait_tasks /
    notification serialization) raises ``TypeError`` and the response
    or WS frame is dropped.  Falls back through ``to_dict`` / recursion
    / ``str``.
    """
    if isinstance(v, str):
        return v                    # always encodable; skip a full dumps
    try:
        json.dumps(v)
        return v
    except (TypeError, ValueError):
        if hasattr(v, 'to_dict'):
            try:                  return _json_safe(v.to_dict())
            except Exception:     pass
        if isinstance(v, dict):
            return {str(k): _json_safe(x) for k, x in v.items()}
        if isinstance(v, (list, tuple, set)):
            return [_json_safe(x) for x in v]
        return str(v)


def _payload_size(payload: dict) -> int:
    """Estimate the wire size (bytes) of one notification payload.

    A notification payload is flat (see ``_NOTIFICATION_KEYS``), so summing
    key and value lengths bounds the frame accurately enough — and, unlike
    ``len(str(payload))``, it does not copy a multi-MiB encoded return value
    just to measure it.  Strings count in UTF-8 bytes (an ASCII string, e.g.
    an encoded return value, without encoding it); non-string values are
    small scalars; 16 bytes each covers them with room to spare.
    """
    size = 2
    for k, v in payload.items():
        if isinstance(v, str):
            size += len(str(k)) + (len(v) if v.isascii()
                                   else len(v.encode('utf-8', 'replace')))
        else:
            size += len(str(k)) + 16
    return size


def _resolve_notify_window() -> float:
    """Resolve the notification coalescing window (seconds).

    Honours ``$RADICAL_ORBIT_RHAPSODY_NOTIFY_WINDOW`` so the endpoint
    operator can pick the latency / frame-count trade-off at service launch
    (``0`` flushes on the next loop iteration).  Read once per plugin, not
    per flush.  A non-numeric, negative or non-finite value warns and falls
    back to ``NOTIFY_BATCH_WINDOW`` — ``nan`` would otherwise pass every
    comparison and silently act as a zero window.
    """
    raw = os.environ.get(ENV_NOTIFY_WINDOW, '').strip()
    if not raw:
        return NOTIFY_BATCH_WINDOW
    try:
        window = float(raw)
        if window < 0 or not math.isfinite(window):
            raise ValueError('must be finite and non-negative')
    except ValueError:
        log.warning("[rhapsody] invalid %s=%r — using %ss",
                    ENV_NOTIFY_WINDOW, raw, NOTIFY_BATCH_WINDOW)
        return NOTIFY_BATCH_WINDOW
    return window


# ---------------------------------------------------------------------------
# Endpoint-side session
# ---------------------------------------------------------------------------

class _DataEntry:
    """One data backend of a session: the store, its kind, whether its
    start is still running, whether it was asked to stop, and the one stop
    every stopper shares."""

    __slots__ = ('backend', 'kind', 'starting', 'doomed', 'stop')

    def __init__(self, backend, kind: str, starting: bool = False):
        self.backend  = backend
        self.kind     = kind
        self.starting = starting             # only data_start may stop it
        self.doomed   = False                # never register it any more
        self.stop: asyncio.Future | None = None


def _requires_init(func):
    """Run a state-changing session method only on an initialized, open
    session (409 still initializing, 500 init failed, 410 closing).

    Requests in flight are drained by the base plugin before a close
    (``Plugin._drop_session``).
    """
    @functools.wraps(func)
    async def wrapper(self, *args, **kwargs):
        self._check_initialized()
        return await func(self, *args, **kwargs)
    return wrapper


class RhapsodySession(PluginSession):
    """
    Rhapsody session (service-side).

    Wraps a ``rhapsody.Session`` instance, forwarding task submission,
    monitoring, cancellation and statistics queries.
    """

    def __init__(self, sid: str, backend_names: list[str] | None = None,
                 allow_pickled_tasks: bool = True,
                 backend_kwargs: dict[str, dict] | None = None):
        """
        Initialize a RhapsodySession.

        Args:
            sid (str):  Unique session identifier.
            backend_names (list[str] | None):
                Backends to configure.  Defaults to ``['dragon_native']``.
            backend_kwargs (dict[str, dict] | None):
                Constructor keyword arguments per backend name, passed to
                ``rhapsody.get_backend`` (e.g. ``{'dragon_v3':
                {'batch_kwargs': {'workers_per_node': 8}}}``).
            allow_pickled_tasks (bool):
                Allow cloudpickle-encoded function tasks.  Defaults to ``True``.
        """
        super().__init__(sid)

        if rh is None:
            raise RuntimeError("rhapsody package is not installed")

        self.backend_names       = list(backend_names or DEFAULT_BACKENDS)
        self.backend_kwargs      = backend_kwargs or {}
        self.allow_pickled_tasks = allow_pickled_tasks
        self._rh_session         = None
        self._telemetry          = None
        self._tasks: dict[str, dict] = {}       # not yet terminal
        # terminal tasks, oldest first: uid -> (task, finished at)
        self._finished: OrderedDict[str, tuple] = OrderedDict()
        # last intermediate state notified per running task
        self._notified_states: dict[str, str] = {}
        self._notified_lock = threading.Lock()

        # Data backends started via ``data_start``, keyed by name.  Once
        # started they are also registered with the rhapsody session, so
        # session close shuts them down; this map is what the data routes
        # report on, and it holds a name reserved while its start runs.
        self._data: dict[str, _DataEntry] = {}
        # stores whose start failed and whose cleanup failed too: their name
        # is released, but the session close still tries to stop them
        self._leftovers: list[_DataEntry] = []
        self._torn_down = False                # teardown took the leftovers
        self._bg: set[asyncio.Future] = set()  # strong refs to shutdown tasks

        # Close coordination: ``_closing`` turns new requests and the
        # background init steps away (410); the teardown runs as one
        # shielded task.  The base plugin drains requests in flight before
        # it calls close().
        self._closing    = False
        self._close_task: asyncio.Future | None = None

        # Async init tracking
        self._init_ready = threading.Event()
        self._init_error: str | None = None

        # Notification batcher: accumulate completions and flush in bulk.
        # Batch size is the module constant; the coalescing window and the
        # two frame-cap-derived byte budgets default to the module constants
        # and are overridden per endpoint by PluginRhapsody._create_session
        # (which knows the host runtime's effective cap).  A single pending
        # flush task drains the buffer (see _queue_notification).
        self._notify_buf: list[dict] = []
        self._notify_bytes           = 0
        self._notify_lock            = threading.Lock()
        self._flush_scheduled        = False
        self._notify_window          = NOTIFY_BATCH_WINDOW
        self._notify_batch_bytes     = NOTIFY_BATCH_BYTES
        self._sid_bytes              = _payload_size({'sid': sid})
        self._return_value_limit     = RETURN_VALUE_LIMIT
        self._output_notify_limit    = OUTPUT_NOTIFY_LIMIT

        # Cache for deserialized cloudpickle payloads — avoids decoding the
        # same encoded string N times when a batch repeats identical blobs.
        self._pickle_cache: dict[str, object] = {}

        # Profiler — injected by PluginRhapsody._create_session (shared with
        # the endpoint runtime); ``None`` for sessions built directly in tests.
        self._prof: rprof.Profiler | None = None

    # task notifications carry the session id: they are broadcast to every
    # consumer of the plugin, and task uids are only unique per client
    _SCOPED_TOPICS = ('task_status', 'task_status_batch')

    def notify(self, topic: str, data: dict) -> None:
        """Send a notification; task notifications get this session's ``sid``.

        The payload is copied, so buffered task dicts are not modified.
        """
        if topic in self._SCOPED_TOPICS:
            data = {**data, 'sid': self.sid}
        super().notify(topic, data)

    async def _release_backends(self, backends: list) -> None:
        """Shut down backends no rhapsody session owns yet."""
        for b in backends:
            try:
                if hasattr(b, 'shutdown'):
                    await b.shutdown()
            except Exception as e:
                log.warning("[%s] backend shutdown failed: %s", self._sid, e)

    async def initialize(self) -> None:
        """Asynchronously initialize the session and its backends."""
        try:
            backends = []
            try:
                for name in self.backend_names:
                    b = rh.get_backend(name,
                                       **self.backend_kwargs.get(name, {}))
                    if hasattr(b, '__await__'):
                        b = await b
                    backends.append(b)

                if self._closing:
                    # closed while the backends were created
                    raise RuntimeError("session closed during initialization")
            except (Exception, asyncio.CancelledError) as e:
                # a backend failed to build (e.g. a bad kwarg), the session
                # closed, or init was cancelled: release the ones started.
                # Unblock waiters first: a cancel during the shielded
                # release would skip the outer handler.
                self._init_error = ("session initialization cancelled"
                                    if isinstance(e, asyncio.CancelledError)
                                    else str(e))
                self._init_ready.set()
                await asyncio.shield(self._release_backends(backends))
                raise

            # Offload the blocking ``rh.Session`` construction to a worker
            # thread (the established ``_prepare_batch`` offload pattern) so it
            # keeps the work loop responsive to other requests during init.
            # A failed build releases the backends; a cancel leaves them to
            # the still running thread's session (as before).
            try:
                rh_session = await asyncio.to_thread(
                    rh.Session, backends=backends, uid=self._sid)
            except Exception:
                await asyncio.shield(self._release_backends(backends))
                raise

            if self._closing:
                # closed while the session was being built: the teardown
                # found nothing to close, so this one is ours to close
                await rh_session.close()
                raise RuntimeError("session closed during initialization")
            self._rh_session = rh_session

            # Telemetry is optional: older rhapsody lacks start_telemetry,
            # it needs the [telemetry] extra, the operator can switch it off,
            # and a failure to start it must not fail the session.
            self._telemetry = None
            start_telemetry = getattr(self._rh_session, 'start_telemetry', None)
            if start_telemetry is not None and _resolve_telemetry() \
                    and _telemetry_available():
                try:
                    self._telemetry = await start_telemetry(
                        resource_poll_interval=0.1,
                        checkpoint_path="telemetry-output")
                except Exception as e:
                    log.warning("[%s] telemetry start failed: %r; not "
                                "reporting telemetry for this session",
                                self._sid, e)
                    await self._unwind_telemetry(self._rh_session,
                                                 failed_start=True)
                except BaseException:
                    # cancelled mid-start: unwind and unblock waiters
                    await self._unwind_telemetry(self._rh_session,
                                                 failed_start=True)
                    self._init_error = "session initialization cancelled"
                    self._init_ready.set()
                    raise
            if self._closing:
                # closed while telemetry started: the teardown has closed
                # the session already but could not see this manager
                await self._unwind_telemetry(rh_session, failed_start=True)
                self._telemetry = None
                raise RuntimeError("session closed during initialization")

            # Register state-change callbacks for intermediate notifications
            for b in backends:
                if hasattr(b, 'register_callback'):
                    orig = getattr(b, '_callback_func', None)

                    def _on_state(task, state, _orig=orig):
                        self._on_task_state_change(task, state)
                        if _orig:
                            _orig(task, state)

                    b.register_callback(_on_state)

            self._init_ready.set()
            log.info("[%s] Session initialization complete", self._sid)

        except Exception as e:
            self._init_error = str(e)
            self._init_ready.set()  # unblock waiters
            log.error("[%s] Session initialization failed: %s",
                      self._sid, e)
            raise

    async def _unwind_telemetry(self, rh_session,
                                failed_start: bool = False) -> None:
        """Stop rhapsody's telemetry manager best effort and detach it.

        Workaround: rhapsody (<= 0.4) ``Session.close()`` stops telemetry
        before shutting the backends down, so a raising ``stop()`` leaks
        the backends -- and a failed ``start_telemetry()`` leaves a
        half-started manager whose ``stop()`` does raise.  Used after a
        failed start and before every rhapsody close; drop this once
        rhapsody isolates telemetry failures itself.

        A stop failure is expected after a failed start (logged at debug)
        and unexpected otherwise (logged as a warning).
        """
        tm = getattr(rh_session, '_telemetry', None)
        if tm is not None:
            try:
                await tm.stop()
            except Exception as e:
                if failed_start:
                    log.debug("[%s] stopping half-started telemetry: %r",
                              self._sid, e)
                else:
                    log.warning("[%s] telemetry stop failed: %r",
                                self._sid, e)
            rh_session._telemetry = None
        sm = getattr(rh_session, '_state_manager', None)
        if hasattr(sm, '_telemetry_observer'):
            sm._telemetry_observer = None

    def _on_task_state_change(self, task, state):
        """Fire notification on intermediate state changes (e.g. RUNNING).

        Called from backend threads — uses lock for _notified_states access.
        """
        uid = self._get_attr(task, 'uid')
        uid_str = str(uid) if uid else '?'
        state_str = str(state)

        # Only fire for non-terminal states; terminal states are handled by
        # _watch_batch (which carries the full completion payload).  Not
        # recorded either: _release drops the entry of a finished task.
        if state_str.upper() in TERMINAL_STATES:
            return

        with self._notified_lock:
            # A late callback for a task already released would re-add an
            # entry nothing removes (checked under the lock _release takes).
            # Identity check, so a resubmitted uid still notifies; it only
            # works when the backend passes the task object it was given (a
            # backend that hands out copies makes it a no-op).
            done = self._finished.get(uid_str)
            if done is not None and done[0] is task:
                return
            # Skip if we already notified this state
            if self._notified_states.get(uid_str) == state_str:
                return
            self._notified_states[uid_str] = state_str

        self.notify("task_status", {
            "uid":   uid_str,
            "state": state_str,
        })

    def is_busy(self) -> bool:
        """Probed at the idle deadline: busy while a task is not terminal
        (a long task emits no events between RUNNING and its end)."""
        return any(str(self._get_attr(t, 'state', '')).upper()
                   not in TERMINAL_STATES
                   for t in reversed(list(self._tasks.values())))

    def _check_initialized(self) -> None:
        """Check that the session is active and fully initialized.

        Raises:
            HTTPException 409: Session is still initializing.
            HTTPException 410: Session is closing.
            HTTPException 500: Session initialization failed.
            RuntimeError:      Session is closed.
        """
        self._check_active()
        if self._closing:
            # 410 like an expired session; 409 means "still initializing"
            raise HTTPException(status_code=410, detail="session is closing")
        if not self._init_ready.is_set():
            raise HTTPException(status_code=409,
                                detail="session is still initializing")
        if self._init_error:
            raise HTTPException(
                status_code=500,
                detail=f"session init failed: {self._init_error}")
        if self._rh_session is None:
            raise HTTPException(status_code=410, detail="session is closing")

    def _deserialize_task(self, td: dict) -> dict:
        """Deserialize pickled or import-path function fields in a task dict.

        Handles two formats:
        - cloudpickle:  ``"function": "cloudpickle::<base64>"`` with
          ``"_pickled_fields": ["function", "args", ...]``
        - import path:  ``"function": "module.path:func_name"``

        Returns the (possibly modified) task dict.
        """
        # --- cloudpickle-encoded fields ---
        pickled_fields = td.pop('_pickled_fields', None)
        if pickled_fields:
            if not self.allow_pickled_tasks:
                raise HTTPException(
                    status_code=400,
                    detail="pickled function tasks are disabled")
            for field in pickled_fields:
                val = td.get(field)
                if isinstance(val, str) and val.startswith('cloudpickle::'):
                    encoded = val[len('cloudpickle::'):]
                    cached = self._pickle_cache.get(encoded)
                    if cached is not None:
                        td[field] = cached
                    else:
                        obj = _cp.loads(base64.b64decode(encoded))
                        # only functions repeat; per-task arguments would
                        # grow the cache with every task
                        if field == 'function':
                            self._pickle_cache[encoded] = obj
                        td[field] = obj
            return td

        # --- import-path string (e.g. "mymodule.sub:func_name") ---
        fn = td.get('function')
        if isinstance(fn, str) and ':' in fn and \
                not fn.startswith('cloudpickle::'):
            mod_path, _, attr_name = fn.partition(':')
            try:
                mod = importlib.import_module(mod_path)
                td['function'] = getattr(mod, attr_name)
            except (ImportError, AttributeError) as e:
                raise HTTPException(
                    status_code=400,
                    detail=f"cannot resolve function '{fn}': {e}") from e

        return td

    def _prepare_batch(self, task_dicts: list[dict]) -> list:
        """Deserialize and create task objects (runs in a worker thread).

        CPU-bound work (cloudpickle, from_dict) is offloaded here so the
        work loop stays responsive for WebSocket keepalive.
        """
        deserialized = [self._deserialize_task(td) for td in task_dicts]
        return [rh.BaseTask.from_dict(td) for td in deserialized]

    @_requires_init
    async def submit_tasks(self, task_dicts: list[dict]) -> list[dict]:
        """
        Submit a list of tasks.

        Each dict is converted to a ``ComputeTask`` or ``AITask`` via
        ``BaseTask.from_dict()``.  Function fields encoded as cloudpickle
        blobs or import-path strings are deserialized first.

        Large submissions are processed one chunk at a time: the CPU-bound
        deserialization is offloaded to a worker thread, then the chunk is
        handed to the backend.  Both the ``to_thread`` offload and the
        ``await`` on the backend keep the work loop responsive.

        Returns:
            list[dict]: Minimal ack dicts ``{uid, state}``.
        """
        batch_n = len(task_dicts)
        bid     = task_dicts[0].get('uid', '?') if task_dicts else '?'
        if self._prof:
            self._prof.prof('rh_submit', uid=bid, msg=str(batch_n))

        _CHUNK    = 4096
        results   = []
        all_tasks = []   # collect for batch watcher

        for i in range(0, len(task_dicts), _CHUNK):
            chunk = task_dicts[i:i + _CHUNK]
            tasks = await asyncio.to_thread(self._prepare_batch, chunk)
            if self._rh_session is None:     # torn down after a drain timeout
                raise HTTPException(status_code=410,
                                    detail="session is closing")
            await self._rh_session.submit_tasks(tasks)
            for t in tasks:
                uid_str = str(t.uid)
                self._tasks[uid_str] = t
                results.append({"uid": uid_str,
                                "state": str(t.get("state"))})
            all_tasks.extend(tasks)

        # Watch the whole batch: one done-callback per task
        if self._plugin and all_tasks:
            self._watch_batch(all_tasks)

        if self._prof:
            self._prof.prof('rh_submit_done', uid=bid, msg=str(batch_n))
        return results

    def _queue_notification(self, payload: dict) -> None:
        """Add a task notification to the batch buffer and ensure a
        flush is scheduled.

        Thread-safe — called from watcher coroutines.  A buffer full by count
        or by bytes flushes immediately; otherwise a single delayed flush is
        scheduled (and only one is ever pending at a time).  A zero window
        (latency-sensitive endpoint) schedules it without delay, so the
        completions of one loop pass share a frame.
        """
        size = _payload_size(payload)
        with self._notify_lock:
            self._notify_buf.append(payload)
            self._notify_bytes += size
            window   = self._notify_window
            now      = len(self._notify_buf) >= NOTIFY_BATCH_SIZE \
                       or self._notify_bytes >= self._frame_budget()
            schedule = not now and not self._flush_scheduled
            if schedule:
                self._flush_scheduled = True

        if now:
            self._flush_notifications()
        elif schedule:
            self._schedule_flush(delay=window)

    def _schedule_flush(self, delay: float = 0) -> None:
        """Schedule a notification flush on the event loop."""
        if not self._plugin:
            with self._notify_lock:          # nothing to schedule on
                self._flush_scheduled = False
            return

        async def _do_flush():
            if delay > 0:
                await asyncio.sleep(delay)
            self._flush_notifications()

        try:
            loop = asyncio.get_running_loop()
            loop.create_task(_do_flush())
        except RuntimeError:
            if delay <= 0:                   # off a loop: flush here
                self._flush_notifications()
            elif hasattr(self._plugin, '_main_loop') and \
                    self._plugin._main_loop:
                asyncio.run_coroutine_threadsafe(
                    _do_flush(), self._plugin._main_loop)
            else:
                with self._notify_lock:
                    self._flush_scheduled = False

    def _flush_notifications(self) -> None:
        """Flush the notification buffer as one or more bulk messages.

        The drained buffer is split so that no single frame exceeds this
        session's notification byte budget — completions carrying encoded
        return values would otherwise pack a frame past the transport cap,
        and the dropped frame would strand every waiter on those tasks.
        """
        with self._notify_lock:
            self._flush_scheduled = False
            if not self._notify_buf:
                return
            batch = list(self._notify_buf)
            self._notify_buf.clear()
            self._notify_bytes = 0

        for frame in self._split_frames(batch):
            if len(frame) == 1:
                self.notify("task_status", frame[0])
            else:
                self.notify("task_status_batch", {"tasks": frame})

    def _frame_budget(self) -> int:
        """Bytes available for task payloads per frame: ``notify`` adds the
        session id to each frame after the split."""
        # never below half the budget: a tiny cap plus a long sid must not
        # disable coalescing
        return max(self._notify_batch_bytes - self._sid_bytes,
                   self._notify_batch_bytes // 2)

    def _split_frames(self, batch: list[dict]) -> list[list[dict]]:
        """Split notifications into frames under ``_frame_budget()``.

        A single payload larger than the budget still ships alone — it is
        bounded by ``_return_value_limit`` (half the frame) plus
        ``_output_notify_limit`` per output stream (an eighth each), which
        leaves a quarter of the frame for the remaining fields.
        """
        frames: list[list[dict]] = []
        frame:  list[dict]       = []
        nbytes                   = 0
        budget = self._frame_budget()

        for payload in batch:
            size = _payload_size(payload)
            if frame and nbytes + size > budget:
                frames.append(frame)
                frame  = []
                nbytes = 0
            frame.append(payload)
            nbytes += size

        if frame:
            frames.append(frame)
        return frames

    def _task_future(self, uid_str: str, task) -> "asyncio.Future":
        """Return the rhapsody wait-future for a single task.

        Reaches into rhapsody's private ``_state_manager`` — the sole
        coupling to an undocumented backend internal, isolated here so the
        dependency is a single greppable line that a dependency upgrade can
        find.
        """
        mgr = self._rh_session._state_manager
        fut = mgr.get_wait_future(uid_str, task)
        if fut.done() and (fut.cancelled() or fut.exception() is not None
                           or fut.result() is not task):
            # A stale future of an earlier run of this uid: rhapsody never
            # pops a future it created already resolved (a task that
            # finished before its watch attached), and hands it out again
            # on resubmit — the new run would never be notified terminal.
            # Drop it and ask again (private ``_task_futures``, like the
            # line above; remove with the companion rhapsody fix).  A
            # failed run cannot be told apart by its exception, so it is
            # renewed too: for a task already terminal that is harmless.
            mgr._task_futures.pop(uid_str, None)
            fut = mgr.get_wait_future(uid_str, task)
        return fut

    def _watch_batch(self, tasks) -> None:
        """Watch a batch of tasks, notifying as each completes.

        One done-callback per task future: a task is notified (and
        released) as soon as it finishes, and nothing here keeps it alive
        afterwards — rhapsody resolves the future with the task itself, so
        a watcher holding finished futures would pin the whole batch until
        its last task ends.  Notifications are queued per task; the
        notification buffer (``_queue_notification``) batches them, so
        completions of one loop pass share a frame while slow tasks don't
        block others.
        """
        # one entry per uid (a duplicate uid shares rhapsody's future)
        uid_to_task = {self._uid_str(t): t for t in tasks}
        del tasks

        if not self._rh_session:
            for uid_str in uid_to_task:
                self._queue_notification({
                    "uid": uid_str, "state": "FAILED",
                    "error": "Session closed"})
            return

        for uid_str, t in uid_to_task.items():
            self._task_future(uid_str, t).add_done_callback(
                functools.partial(self._task_done, uid_str, t))

    def _uid_str(self, t) -> str:
        uid = self._get_attr(t, 'uid')
        return str(uid) if uid else '?'

    def _task_done(self, uid_str: str, t, fut=None) -> None:
        """Notify one finished task (a future done-callback)."""
        # rhapsody never pops a future it created already resolved (a task
        # that finished before its watch attached), and the future pins the
        # task through its result: drop it here (private ``_task_futures``,
        # as in _task_future; remove with the companion rhapsody fix).
        mgr = getattr(self._rh_session, '_state_manager', None)
        futs = getattr(mgr, '_task_futures', None)
        if isinstance(futs, dict) and futs.get(uid_str) is fut:
            futs.pop(uid_str)

        state     = self._get_attr(t, 'state')
        state_str = str(state) if state else 'UNKNOWN'

        if state_str.upper() in TERMINAL_STATES:
            self._queue_notification(self._notification_payload(t))
            self._release(uid_str, t)
        else:
            self._queue_notification({
                "uid": uid_str, "state": state_str,
                "error": f"unexpected state: {state_str}"})

    def _release(self, uid: str, task) -> None:
        """Move *task*, notified as terminal, to the finished map, and drop
        finished tasks older than ``FINISHED_RETAIN_S``.  A uid that was
        resubmitted meanwhile keeps its new, running task."""
        with self._notified_lock:
            if self._tasks.get(uid) is task:
                del self._tasks[uid]
                self._finished[uid] = (task, time.monotonic())
                self._finished.move_to_end(uid)
            self._notified_states.pop(uid, None)
        self._expire()

    def _expire(self) -> None:
        """Drop finished tasks older than ``FINISHED_RETAIN_S``, oldest
        first.  Runs on every request that reads them too, so an idle
        session keeps the window as well."""
        cutoff = time.monotonic() - FINISHED_RETAIN_S
        while self._finished:
            oldest = next(iter(self._finished.values()))
            if oldest[1] > cutoff:
                break
            self._finished.popitem(last=False)

    def _lookup(self, uid: str):
        """A task by uid: running, or finished within the retention.  The
        caller runs ``_expire()`` once per request."""
        task = self._tasks.get(uid)
        if task is None and uid in self._finished:
            task = self._finished[uid][0]
        return task

    def _not_found(self, uid: str) -> HTTPException:
        return HTTPException(
            status_code=404,
            detail=f"task {uid} not found (finished tasks are kept for "
                   f"{FINISHED_RETAIN_S:g} s)")

    async def wait_tasks(self, uids: list[str],
                         timeout: float | None = None) -> list[dict]:
        """
        Return current task states (non-blocking snapshot).

        This method no longer blocks until tasks complete.  Clients
        should rely on SSE ``task_status`` notifications for real-time
        completion events, and call this endpoint only to fetch the
        current state snapshot.

        Args:
            uids (list[str]):  Task UIDs to query.
            timeout (float | None):  Ignored (kept for API compat).

        Returns:
            list[dict]: Current task state dicts.
        """
        self._check_initialized()

        self._expire()
        tasks = [t for t in map(self._lookup, uids) if t is not None]
        if not tasks:
            raise HTTPException(status_code=404,
                                detail="none of the requested tasks found")

        return [self._sanitize_task(t) for t in tasks]

    def _get_attr(self, obj, attr, default=None):
        """Helper to get attribute from object or dict."""
        val = getattr(obj, attr, None)
        if val is None and isinstance(obj, dict):
            val = obj.get(attr)
        return val if val is not None else default

    def _sanitize_task(self, t) -> dict:
        """Sanitize a Rhapsody task dict so it's JSON serializable."""
        if hasattr(t, 'to_dict'):
            d = t.to_dict()
        else:
            d = dict(t)

        # Ensure 'uid' is present and a string
        uid = self._get_attr(t, 'uid')
        if uid:
            d['uid'] = str(uid)

        # Ensure 'state' is present and a string
        state = self._get_attr(t, 'state')
        if state:
            d['state'] = str(state)

        d.pop('future', None)
        if 'exception' in d and d['exception'] is not None:
            d['exception'] = str(d['exception'])

        # Stringify callable function fields
        fn = d.get('function')
        if callable(fn):
            d['function'] = f"{fn.__module__}.{fn.__qualname__}"

        # Decode bytes stdout/stderr; join lists (multi-rank)
        for key in ('stdout', 'stderr'):
            val = d.get(key)
            if isinstance(val, bytes):
                d[key] = val.decode('utf-8', errors='replace')
            elif isinstance(val, list):
                d[key] = '\n'.join(
                    v.decode('utf-8', errors='replace')
                    if isinstance(v, bytes) else str(v) for v in val)

        # Ensure return_value is JSON-serializable (see _encode_return_value:
        # rich results keep full fidelity, they are not stringified).  A
        # JSON-safe result keeps its wire form but is size-checked all the
        # same — a 10 MiB plain list overruns the frame just as a pickle does.
        rv = d.get('return_value')
        if rv is not None:
            try:
                as_json = json.dumps(rv)
            except (TypeError, ValueError):
                self._encode_return_value(d, rv)
            else:
                if len(as_json) > self._return_value_limit:
                    self._oversized_return_value(d, len(as_json))

        return {k: _json_safe(v) for k, v in d.items()}

    def _encode_return_value(self, d: dict, rv) -> None:
        """Encode a non-JSON-safe ``return_value`` in place.

        ``bytes`` keep the established plain-base64 form; any other object
        (numpy array, dataclass, model weights, ...) is cloudpickled with the
        very same ``cloudpickle::<base64>`` convention that carries function
        arguments the other way — so a function task keeps full fidelity in
        both directions instead of coming back as its ``str()``.  The
        ``_return_value_encoding`` field names the encoding for the client
        (:meth:`RhapsodyClient._decode_return_value`).

        Two failure modes are reported rather than silently degraded: an
        unpicklable result falls back to ``str(rv)`` (all the wire can
        carry), and a result whose encoding exceeds this session's
        return-value limit is dropped in favour of an ``error`` — the
        oversized frame would otherwise be discarded by the transport.
        """
        if isinstance(rv, bytes):
            encoding = 'base64'
            encoded  = base64.b64encode(rv).decode('ascii')
        else:
            try:
                encoding = 'cloudpickle'
                encoded  = 'cloudpickle::' \
                         + base64.b64encode(_cp.dumps(rv)).decode('ascii')
            except Exception as e:
                log.warning("[%s] return_value is not picklable (%s) — "
                            "falling back to str()", self._sid, e)
                d['return_value'] = str(rv)
                return

        if len(encoded) > self._return_value_limit:
            self._oversized_return_value(d, len(encoded))
            return

        d['return_value']           = encoded
        d['_return_value_encoding'] = encoding

    def _oversized_return_value(self, d: dict, size: int) -> None:
        """Replace an over-budget ``return_value`` with a task error.

        Applies to both wire forms (encoded and plain JSON): a frame past
        the transport cap is dropped, so the client would wait forever —
        and truncating would hand back a corrupt result.  The task is
        reported ``FAILED`` with the error as its exception: left ``DONE``,
        a client would read the dropped result as a successful ``None``.
        """
        msg = (f"return_value too large: {size} wire bytes exceed the "
               f"{self._return_value_limit} byte limit — stage the result "
               f"to a file instead")
        log.error("[%s] %s", self._sid, msg)
        d['return_value'] = None
        d.pop('_return_value_encoding', None)
        if not d.get('error'):
            d['error'] = msg
        if not d.get('exception'):
            d['exception'] = msg
        d['state'] = 'FAILED'

    _NOTIFICATION_KEYS = {'uid', 'state', 'exit_code', 'stdout', 'stderr',
                          'return_value', '_return_value_encoding',
                          'error', 'exception', 'traceback'}

    # Every key a terminal notification may carry: the selected task fields
    # plus the flags ``_notification_payload`` adds (forwarded verbatim by
    # the task dispatcher).
    NOTIFICATION_FORWARD_KEYS = frozenset(
        _NOTIFICATION_KEYS | {'stdout_truncated', 'stderr_truncated'})

    def _notification_payload(self, t) -> dict:
        """Build a minimal notification dict for a completed task.

        Only essential fields are included to keep WebSocket/SSE
        payloads small.  ``stdout`` / ``stderr`` are kept to their last
        ``_output_notify_limit`` bytes each (see ``_fit_output``); a cut
        stream is flagged ``stdout_truncated`` / ``stderr_truncated``.  On
        a direct rhapsody session the full task dict is available via
        ``GET /task/{sid}/{uid}``.
        """
        full    = self._sanitize_task(t)
        payload = {k: v for k, v in full.items()
                   if k in self._NOTIFICATION_KEYS}
        for key, val in payload.items():
            if isinstance(val, str) and key not in ('stdout', 'stderr') \
                    and not val.isascii():
                # lone surrogates (surrogateescape-decoded text in any
                # field) make msgpack refuse the whole batch frame; the
                # output streams get the same in _fit_output, bounded
                payload[key] = val.encode('utf-8', 'replace').decode('utf-8')
        for key in ('stdout', 'stderr'):
            if isinstance(payload.get(key), str):
                payload[key], cut = self._fit_output(payload[key])
                if cut:
                    payload[f'{key}_truncated'] = True
        return payload

    def _fit_output(self, text: str) -> tuple[str, bool]:
        """Fit ``text`` into ``_output_notify_limit`` UTF-8 bytes.

        Returns ``(text, truncated)``.  The result is always valid UTF-8
        (lone surrogates become ``?``), else msgpack refuses the frame.  A
        longer stream keeps its tail (the end of a log is where errors are),
        cut on a character boundary behind a marker naming the dropped
        character count; below 256 bytes of limit there is no room for the
        marker and the bare tail is returned.  Encoding is bounded by the
        limit: the last ``limit`` characters always cover the kept bytes.
        """
        limit = self._output_notify_limit
        if limit <= 0:
            return '', bool(text)
        if text.isascii():
            if len(text) <= limit:
                return text, False
            raw = text[-limit:].encode('ascii')
        elif len(text) <= limit:
            raw = text.encode('utf-8', errors='replace')
            if len(raw) <= limit:
                return raw.decode('utf-8'), False
        else:
            raw = text[-limit:].encode('utf-8', errors='replace')

        keep  = limit - 128 if limit >= 256 else limit  # 128: marker room
        start = len(raw) - keep
        while start < len(raw) and (raw[start] & 0xC0) == 0x80:
            start += 1                            # skip continuation bytes
        tail  = raw[start:].decode('utf-8')
        if limit < 256:
            return tail, True
        return (f"[... {len(text) - len(tail)} characters truncated ...]\n"
                + tail), True

    async def list_tasks(self) -> dict:
        """Return all tasks in this session with current state."""
        self._check_initialized()
        self._expire()
        tasks = [self._sanitize_task(task)
                 for uid, (task, _) in self._finished.items()
                 if uid not in self._tasks]          # a reused uid: once
        tasks += [self._sanitize_task(task) for task in self._tasks.values()]
        return {"tasks": tasks}

    async def get_task(self, uid: str) -> dict:
        """
        Return info for a single cached task.
        """
        self._check_initialized()

        self._expire()
        task = self._lookup(uid)
        if not task:
            raise self._not_found(uid)
        return self._sanitize_task(task)

    @_requires_init
    async def cancel_task(self, uid: str) -> dict:
        """
        Cancel a running task.
        """
        return await self._cancel_one(uid)

    async def _cancel_one(self, uid: str) -> dict:
        if self._rh_session is None:
            # cancel_all's gathered cancels can resume after a teardown that
            # followed a drain timeout
            raise HTTPException(status_code=410, detail="session is closing")
        self._expire()
        task = self._lookup(uid)
        if not task:
            raise self._not_found(uid)

        backend_name = task.get("backend")
        if uid in self._tasks and backend_name and \
                backend_name in self._rh_session.backends:
            backend = self._rh_session.backends[backend_name]
            await backend.cancel_task(uid)

        return {"uid": uid, "status": "canceled"}

    @_requires_init
    async def cancel_all_tasks(self) -> dict:
        """
        Cancel all non-terminal tasks in this session.

        Best-effort: Dragon V3 marks tasks as CANCELED but cannot truly
        abort running work.  Per-task errors are swallowed.  Cancels are
        issued concurrently via ``asyncio.gather``.
        """
        uids = []
        for uid, task in list(self._tasks.items()):
            state = str(self._get_attr(task, 'state', '')).upper()
            if state not in TERMINAL_STATES:
                uids.append(uid)

        if not uids:
            return {"canceled": 0}

        async def _try_cancel(uid):
            try:
                await self._cancel_one(uid)   # one tracked op for the batch
                return True
            except Exception:
                return False

        results = await asyncio.gather(*[_try_cancel(u) for u in uids])
        return {"canceled": sum(1 for r in results if r)}

    # -- data backends -------------------------------------------------------

    @_requires_init
    async def data_start(self, kind: str, name: str | None = None,
                         kwargs: dict | None = None) -> dict:
        """
        Start a rhapsody data backend (``redis``, ``dragon``, ...) inside this
        session, so the store runs next to the session's tasks.

        ``name`` defaults to ``<kind>_data`` and must not collide with any
        backend of the session, execution backends included.

        Returns the backend's name, kind and serialized endpoints.
        """
        get_data_backend = getattr(rh, 'get_data_backend', None)
        if get_data_backend is None:
            raise HTTPException(status_code=501,
                                detail="installed rhapsody has no data backends")

        name = name or f'{kind}_data'
        if not DATA_NAME_RE.fullmatch(name):
            raise HTTPException(status_code=400,
                                detail=f"invalid data backend name {name!r}")
        if name in self._data or name in self._rh_session.backends:
            raise HTTPException(status_code=409,
                                detail=f"backend {name!r} exists")

        try:
            backend = get_data_backend(kind, name=name, **(kwargs or {}))
        except (ValueError, ImportError, TypeError) as e:
            raise HTTPException(status_code=400, detail=str(e)) from e

        # reserve the name before the (slow) start so a concurrent request
        # with the same name gets 409, not a second store
        entry = _DataEntry(backend, kind, starting=True)
        self._data[name] = entry
        try:
            await backend.start()
        except BaseException:
            # includes cancellation by the endpoint's call timeout; a failing
            # cleanup must not mask the original error
            self._start_done(entry)
            await self._stop_quietly(name, entry)
            if self._data.get(name) is entry:
                # its cleanup failed: release the name (or it stays reserved
                # for good); the session close tries once more, unless it
                # already ran (after a drain timeout)
                del self._data[name]
                if not self._torn_down:
                    self._leftovers.append(entry)
                else:
                    log.warning("[%s] data backend %s may still run: its "
                                "cleanup failed after session close",
                                self._sid, name)
            raise
        self._start_done(entry)

        # data_shutdown (even a failed one) or session close may have run
        # while start awaited: then this store must not be registered
        if self._closing or entry.doomed or self._data.get(name) is not entry:
            await self._stop_quietly(name, entry)
            raise HTTPException(status_code=409,
                                detail=f"data backend {name!r} was shut "
                                        "down during start")

        try:
            self._rh_session.add_backend(backend)
        except Exception:
            # a store nobody can reach or close must not keep running;
            # rhapsody may have registered it before failing
            await self._stop_quietly(name, entry)
            raise
        return self._data_info(name)

    def _stop(self, name: str, entry: _DataEntry) -> asyncio.Future:
        """The one stop of a data backend; later callers share it.

        Marks the store doomed (an in-flight start gives up on it, also if
        this stop fails) and detaches it from the rhapsody session, so
        from here our own close stops it.  A store whose start is still
        running is not shut down here -- that shutdown would race the
        start; ``data_start`` runs it once start returns, and the returned
        future settles then.  The entry (and with it the name) goes away
        once the store is down; after a failure it stays for a retry or
        the session close.
        """
        entry.doomed = True
        if entry.stop is None:
            rhs = self._rh_session
            if rhs is not None and rhs.backends.get(name) is entry.backend:
                del rhs.backends[name]
            entry.stop = asyncio.get_running_loop().create_future()
            entry.stop.add_done_callback(
                lambda f: self._stopped(name, entry, f))
            if not entry.starting:
                self._shutdown_into(entry)
        return entry.stop

    def _start_done(self, entry: _DataEntry) -> None:
        """The start returned (or failed): run a stop requested meanwhile."""
        entry.starting = False
        if entry.stop is not None and not entry.stop.done():
            self._shutdown_into(entry)

    def _shutdown_into(self, entry: _DataEntry) -> None:
        """Shut the store down and settle ``entry.stop`` with the outcome."""
        stop = entry.stop
        bg   = self._bg

        def _settle(t):
            if stop.done():
                return
            if t.cancelled():
                stop.cancel()
            elif t.exception() is not None:
                stop.set_exception(t.exception())
            else:
                stop.set_result(None)
        task = asyncio.ensure_future(entry.backend.shutdown())
        bg.add(task)                        # the loop keeps tasks weakly
        task.add_done_callback(bg.discard)
        task.add_done_callback(_settle)

    def _stopped(self, name: str, entry: _DataEntry, fut) -> None:
        """Book-keeping for a finished shutdown, also when every caller was
        cancelled (the shutdown is shielded and runs on)."""
        if fut.cancelled() or fut.exception() is not None:
            log.warning("[%s] data backend %s shutdown failed: %s", self._sid,
                        name, 'cancelled' if fut.cancelled() else fut.exception())
            entry.stop = None               # a retry starts a new shutdown
            return
        if self._data.get(name) is entry:
            del self._data[name]

    async def _stop_quietly(self, name: str, entry: _DataEntry) -> None:
        """Shielded stop for cleanup paths: a failure is logged by
        ``_stopped``, never raised over the error that caused the cleanup."""
        stop = self._stop(name, entry)
        try:
            await asyncio.shield(stop)
        except asyncio.CancelledError:
            if not stop.cancelled():
                raise                       # we were cancelled, not the stop
        except Exception:
            pass

    def _data_info(self, name: str) -> dict:
        entry = self._data[name]
        state = entry.backend.state.name
        eps   = [e.serialize() for e in entry.backend.endpoints] \
                if state == 'READY' else []
        return {"name": name, "kind": entry.kind, "state": state,
                "endpoints": eps}

    async def data_endpoints(self) -> dict:
        """Report all data backends of this session with their endpoints."""
        self._check_initialized()
        return {"backends": {n: self._data_info(n) for n in list(self._data)}}

    @_requires_init
    async def data_shutdown(self, name: str) -> dict:
        """Shut down one data backend of this session."""
        entry = self._data.get(name)
        if entry is None:
            raise HTTPException(status_code=404,
                                detail=f"data backend {name} not found")
        # shared with any other stopper; a cancelled caller does not stop it
        await asyncio.shield(self._stop(name, entry))
        return {"name": name, "status": "shutdown"}

    async def close(self) -> dict:
        """
        Shutdown RHAPSODY session and clean up.

        Idempotent.  The teardown runs as one task that a cancelled caller
        does not interrupt, so it always stops every data backend and ends
        with the base class close.
        """
        if self._close_task is not None and self._close_task.done():
            return {}                       # torn down; errors reported once
        if self._close_task is None:
            self._closing    = True         # turn new requests away
            self._close_task = asyncio.ensure_future(self._teardown())
            # retrieved even if every caller was cancelled
            self._close_task.add_done_callback(
                lambda t: t.cancelled() or t.exception())
        await asyncio.shield(self._close_task)
        return {}

    async def _teardown(self) -> None:
        data, self._data = self._data, {}
        leftovers, self._leftovers = self._leftovers, []
        self._torn_down = True
        rh_session, self._rh_session = self._rh_session, None
        # a successful rhapsody close stopped the backends it owned; the
        # rest is stopped below (all of them if that close failed)
        owned = set()
        try:
            if rh_session:
                # Telemetry is best effort: never let it block teardown.
                if self._telemetry is not None \
                        and log.isEnabledFor(logging.INFO):
                    try:
                        log.info(json.dumps(self._telemetry.summary(),
                                            indent=4))
                    except Exception as e:
                        log.warning("[%s] telemetry summary failed: %r",
                                    self._sid, e)
                self._telemetry = None
                await self._unwind_telemetry(rh_session)
                held = set(rh_session.backends)
                await rh_session.close()
                owned = held
        finally:
            self._tasks = {}
            self._finished.clear()
            with self._notified_lock:
                self._notified_states.clear()
            starting = [(n, e) for n, e in data.items()
                        if n not in owned and e.starting]
            for name, entry in starting:
                log.warning("[%s] data backend %s still starting at close: "
                            "stopped when its start returns", self._sid, name)
                self._stop(name, entry)     # data_start stops it on return
            await asyncio.gather(
                *(self._stop_quietly(name, entry)
                  for name, entry in data.items()
                  if name not in owned and not entry.starting),
                *(self._stop_quietly(e.backend.name, e) for e in leftovers))
            await super().close()


# ---------------------------------------------------------------------------
# Application-side client
# ---------------------------------------------------------------------------

class RhapsodyClient(PluginClient):
    """
    Client-side interface for the Rhapsody plugin.
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        # Session-wide accumulator for terminal task notifications, guarded
        # by a single Condition.  Populated by a persistent SSE callback
        # registered after session init, so no notification is ever lost;
        # waiters block on the same Condition and wake on each completion.
        self._cond = threading.Condition()
        self._completed: dict[str, dict] = {}
        # arrival time per completion, oldest first: completions older than
        # FINISHED_RETAIN_S are dropped (a pending wait keeps its own copy)
        self._arrived: OrderedDict[str, float] = OrderedDict()
        # UIDs submitted via this client and not completed yet — lets
        # wait_tasks() reject UIDs that were never submitted (or whose
        # completion was dropped) instead of blocking on them forever.
        self._submitted: set[str] = set()
        self._warned_no_sid = False

        # This client's own runtime callbacks (``_on_task_done``, the
        # session_status waiter), ``[topic, callback, sid]`` each, scoped to
        # the sid: the runtime drops other sessions' events before its
        # callback queue.  Guarded by ``_cond``; a session switch moves them
        # with the sid.  Callbacks registered through
        # ``register_notification_callback`` stay unscoped.
        self._own: list[list] = []
        # topics held across a session switch (``_hold_own``), None while
        # none is in progress; guarded by ``_cond``
        self._switch_held: list | None = None
        self._scoping: bool | None = None       # see _can_scope

    # -- this client's own, session-scoped runtime callbacks -----------------

    def _can_scope(self) -> bool:
        """Whether the broker client scopes callbacks to a session
        (``register_callback(session=)``, ``rescope_callback``) — checked
        once.  One offering only the base contract gets the unscoped
        registrations of before; the sid filter in ``_on_task_done`` and
        the waiter still holds."""
        if self._scoping is None:
            bc = self._bc
            self._scoping = bool(
                callable(getattr(bc, 'rescope_callback', None))
                and _takes_session(bc.register_callback)
                and _takes_session(bc.unregister_callback))
        return self._scoping

    def _scope_kw(self, sid) -> dict:
        return {'session': sid} if self._can_scope() else {}

    def _own_key(self, topic, fn) -> dict:
        return {'endpoint_id': self._endpoint_id,
                'plugin_name': self._plugin_name,
                'topic': topic, 'callback': fn}

    def _register_own(self, fn, topic, sid) -> None:
        """Register *fn* for *topic* with the runtime, scoped to *sid*
        (``None``: unscoped until the sid is known)."""
        with self._cond:
            sid = sid if self._can_scope() else None
            held = self._switch_held
            if held is not None and sid is not None and topic not in held:
                # registered during a switch: its move needs the hold too
                self._bc.hold_subscription(self._endpoint_id,
                                           self._plugin_name, topic)
                held.append(topic)
            self._bc.register_callback(**self._own_key(topic, fn),
                                       **self._scope_kw(sid))
            self._own.append([topic, fn, sid])

    def _unregister_own(self, fn=None) -> None:
        """Unregister this client's callback *fn* (all of them: ``None``)."""
        with self._cond:
            drop = [r for r in self._own if fn is None or r[1] == fn]
            self._own = [r for r in self._own if r not in drop]
        for topic, cb, sid in drop:
            try:
                self._bc.unregister_callback(**self._own_key(topic, cb),
                                             **self._scope_kw(sid))
            except Exception as e:
                log.warning("[rhapsody] cannot unregister %s: %r", topic, e)

    def _rescope_own(self, sid) -> None:
        """Move this client's callbacks to *sid*, each in one runtime step
        (re-registered if the runtime had nothing to move).  Caller holds
        ``_cond``, so the move and the sid switch are one step for this
        client.  Lock order: ``_cond`` -> the runtime's ``_cb_lock``.

        All or nothing: if a move fails, the ones done are moved back (a
        fresh registration is dropped again) before the error propagates,
        so no callback is left scoped to the wrong sid.  Without scoping
        support in the broker client there is nothing to move.
        """
        if not self._can_scope():
            return
        done = []                               # (rec, moved)
        try:
            for rec in self._own:
                topic, fn, old = rec
                if old == sid:
                    continue
                key   = self._own_key(topic, fn)
                moved = self._bc.rescope_callback(**key, session=old,
                                                  new_session=sid)
                if not moved:
                    self._bc.register_callback(**key, session=sid)
                done.append((rec, moved))
        except BaseException:
            for rec, moved in reversed(done):
                key = self._own_key(rec[0], rec[1])
                try:
                    if moved:
                        self._bc.rescope_callback(**key, session=sid,
                                                  new_session=rec[2])
                    else:
                        self._bc.unregister_callback(**key, session=sid)
                except Exception as e:
                    log.warning("[rhapsody] cannot restore the scope of "
                                "%s: %r", rec[0], e)
            raise
        for rec, _ in done:
            rec[2] = sid

    def _hold_own(self) -> list:
        """Hold the plain broker patterns of this client's scoped callbacks
        (``hold_subscription``) and return their topics, for a session
        switch: where the broker filters by session, events of the new
        session (an existing one may already send) are not dropped at the
        broker before the callbacks move.  Snapshot and holds are one
        ``_cond`` section, and a scoped callback registered before the
        release (``_register_own``) holds its topic too, so no record moves
        unheld.  Nothing for a broker client without it."""
        if not (self._can_scope()
                and callable(getattr(self._bc, 'hold_subscription', None))):
            return []
        held: list = []
        with self._cond:
            try:
                for topic in dict.fromkeys(r[0] for r in self._own
                                           if r[2] is not None):
                    self._bc.hold_subscription(self._endpoint_id,
                                               self._plugin_name, topic)
                    held.append(topic)
            except BaseException:
                self._release_own(held)         # never left held
                raise
            self._switch_held = held
        return held

    def _release_own(self, topics) -> None:
        with self._cond:
            if topics is self._switch_held:
                self._switch_held = None        # the switch is over
        for topic in topics:
            try:
                self._bc.release_subscription(self._endpoint_id,
                                              self._plugin_name, topic)
            except Exception as e:
                log.warning("[rhapsody] cannot release %s: %r", topic, e)

    def _on_task_done(self, endpoint, plugin, topic, data):
        """Persistent SSE callback: accumulate terminal task states.

        Handles both single ``task_status`` and bulk
        ``task_status_batch`` notifications.  Notifications of other
        sessions (a different ``sid``) are ignored: they are broadcast to
        every consumer of the plugin and their uids can collide with ours.
        A notification without ``sid`` (older endpoint) is accepted.
        """
        sid = data.get('sid')
        if sid is None and not self._warned_no_sid:
            self._warned_no_sid = True
            log.warning("[rhapsody] task notifications without a session id "
                        "(older endpoint, or the pool task dispatcher): results "
                        "of other sessions with the same task uids cannot be "
                        "told apart")

        if topic == 'task_status_batch':
            tasks = data.get('tasks', [])
        else:
            tasks = [data]

        with self._cond:
            if sid is not None and sid != self.sid:
                return
            changed = False
            for t in tasks:
                self._decode_return_value(t)

                uid   = t.get('uid')
                state = str(t.get('state', '')).upper()
                if uid and state in TERMINAL_STATES:
                    # stored without the envelope's sid: a completion looks
                    # the same whether it came alone or in a batch frame
                    self._completed[uid] = t if 'sid' not in t else \
                        {k: v for k, v in t.items() if k != 'sid'}
                    self._arrived[uid] = time.monotonic()
                    self._arrived.move_to_end(uid)
                    self._submitted.discard(uid)
                    changed = True

            if changed:
                self._expire_completed()
                self._cond.notify_all()

    def _expire_completed(self) -> None:
        """Drop completions older than ``FINISHED_RETAIN_S``, oldest first
        (a pending wait has its own copy).  Called with ``_cond`` held."""
        cutoff = time.monotonic() - FINISHED_RETAIN_S
        while self._arrived:
            uid, arrived = next(iter(self._arrived.items()))
            if arrived >= cutoff:
                break
            del self._arrived[uid]
            self._completed.pop(uid, None)

    @staticmethod
    def _decode_return_value(t: dict) -> None:
        """Reverse :meth:`RhapsodySession._encode_return_value` in place.

        ``base64`` yields the original ``bytes``, ``cloudpickle`` the original
        Python object; the marker is dropped once decoded so the task dict
        looks exactly like a locally executed one.  A value the client cannot
        decode (e.g. the result's class is not importable here) is left on the
        wire form with a warning — better a visible blob than an exception
        that would take down the notification dispatch for every other task.
        """
        if not isinstance(t, dict):
            return

        enc = t.get('_return_value_encoding')
        raw = t.get('return_value')
        if enc not in ('base64', 'cloudpickle') or not isinstance(raw, str):
            return

        try:
            if enc == 'base64':
                t['return_value'] = base64.b64decode(raw)
            else:
                if raw.startswith('cloudpickle::'):
                    raw = raw[len('cloudpickle::'):]
                t['return_value'] = _cp.loads(base64.b64decode(raw))
        except Exception as e:
            log.warning("cannot decode %s return_value of %s: %s",
                        enc, t.get('uid'), e)
            return

        del t['_return_value_encoding']

    def register_session(self, backends: list[str] | None = None,
                         init_timeout: float = 120,
                         sid: str | None = None,
                         ttl: float | None = None,
                         lifetime: str | None = None,
                         backend_kwargs: dict[str, dict] | None = None):
        """
        Register a session, optionally specifying backend names.

        The endpoint initializes the session asynchronously.  This method
        blocks until a ``session_status`` SSE notification confirms
        that the session is ready (or until *init_timeout* seconds).

        Falls back to polling when no event subscription is available.

        Args:
            backends: List of backend names (e.g. ``['dragon_v3']``).
                      Defaults to ``['dragon_native']`` on the server side.
            init_timeout: Seconds to wait for session init (default 120).
            sid:      Reconnect to (or create) this session id; any client
                      holding a sid can reconnect to it.
            ttl:      Idle timeout in seconds, fixed at creation (``0``:
                      never expires); default: the plugin's (900 s).  Set it
                      for sessions reconnected to after long idle phases.
            lifetime: Legacy policy name (``'ephemeral'`` / ``'persistent'``);
                      prefer *ttl*.
            backend_kwargs: Constructor keyword arguments per backend
                      name, e.g. ``{'dragon_v3': {'batch_kwargs':
                      {'workers_per_node': 8}}}``; each named backend must
                      be one the session starts.  Replaces the endpoint's
                      ``$RADICAL_ORBIT_RHAPSODY_BACKEND_KWARGS`` entry for
                      that backend.  Applies only when a new session is
                      created (ignored with a warning for ``'default'`` and
                      reconnects).
        """
        has_sse = (self._bc is not None and
                   self._endpoint_id is not None and
                   self._plugin_name is not None)

        # Ensure the SSE listener is connected BEFORE we send the POST,
        # so we never miss a fast init notification.  session_status is
        # broadcast to every client of the plugin, and our sid is only known
        # once the POST returns: record outcomes by sid, pick ours after.
        changed  = threading.Event()
        outcomes = {}      # sid (None: older endpoint) -> (status, error)

        if has_sse:
            self._bc.wait_for_listener(timeout=30)

            def _on_session_status(endpoint, plugin, topic, data):
                st = data.get('status')
                if st in ('ready', 'failed'):
                    outcomes[data.get('sid')] = (
                        st, data.get('error', 'unknown init error'))
                    changed.set()

            # unscoped until the POST returns our sid, then moved to it
            self._register_own(_on_session_status, "session_status", None)
        try:
            payload = self._session_payload(sid, lifetime, ttl)
            if backend_kwargs:
                payload = dict(payload or {}, backend_kwargs=backend_kwargs)
            self._register_and_wait(backends, init_timeout, has_sse,
                                    outcomes, changed, payload)
        finally:
            # also when the POST fails: never leave the callback behind
            if has_sse:
                self._unregister_own(_on_session_status)
        self._start_task_listener()

    def _register_and_wait(self, backends, init_timeout, has_sse,
                           outcomes, changed, payload=None):
        """POST register_session, then wait until our session is ready."""
        payload = dict(payload or {})
        if backends:
            payload['backends'] = backends
        # the plain patterns are held until the callbacks have moved
        held = self._hold_own() if has_sse else []
        try:
            resp = self._http.post(self._url('register_session'),
                                   json=payload)
            self._raise(resp)

            data   = resp.json()
            status = data.get('status')

            # Switch to the new session and reset the session-wide
            # accumulators in one step, so a late notification of the old
            # session cannot pass the sid check and land after the reset.  A
            # reconnect to the same sid keeps them.  The client's own
            # callbacks move to the new sid in the same step.
            with self._cond:
                if data['sid'] != self._sid:
                    self._completed.clear()
                    self._arrived.clear()
                    self._submitted.clear()      # waits on old uids raise
                    self._cond.notify_all()
                self._sid = data['sid']
                if has_sse:
                    self._rescope_own(self._sid)
        finally:
            self._release_own(held)

        if status == 'ready':
            return  # fast path: init was synchronous
        try:
            self._wait_ready(data, init_timeout, has_sse, outcomes, changed)
        except Exception:
            # a session this call created must not linger (ttl=0 sessions
            # never expire); a reconnected one is not ours to drop
            if 'sid' not in payload:
                try:
                    self.unregister_session()
                except Exception as e:
                    log.warning("[rhapsody] cannot unregister session %s "
                                "after its failed init: %s", self._sid, e)
            raise

    def _wait_ready(self, data, init_timeout, has_sse, outcomes, changed):
        """Wait until the session the POST returned (*data*) is ready."""
        status = data.get('status')
        if status == 'failed':
            # reconnect to a session whose init already failed: its
            # session_status event went out before we listened
            raise RuntimeError(
                f"Session init failed on endpoint: "
                f"{data.get('error', 'unknown init error')}")

        if not has_sse:
            self._poll_session_ready(init_timeout)
            return

        # Wait for async init to complete via SSE notification
        deadline = time.monotonic() + init_timeout
        mine     = None
        while mine is None:
            mine = outcomes.get(self._sid) or outcomes.get(None)
            remaining = deadline - time.monotonic()
            if mine is not None or remaining <= 0:
                break
            changed.wait(timeout=remaining)
            changed.clear()            # outcomes is re-checked next loop
        if mine is None:
            raise RuntimeError(
                f"Session init timed out after {init_timeout}s")
        if mine[0] == 'failed':
            raise RuntimeError(
                f"Session init failed on endpoint: {mine[1]}")

    def _start_task_listener(self):
        """Register persistent SSE callback that accumulates completions."""
        has_sse = (self._bc is not None and
                   self._endpoint_id is not None and
                   self._plugin_name is not None)
        if not has_sse:
            return
        with self._cond:
            have = {r[0] for r in self._own if r[1] == self._on_task_done}
            for topic in ("task_status", "task_status_batch"):
                if topic not in have:           # once per client
                    self._register_own(self._on_task_done, topic, self._sid)

    def close(self) -> None:
        """Close the session, then unregister this client's own runtime
        callbacks."""
        try:
            super().close()
        finally:
            if self._bc is not None:
                self._unregister_own()

    def _poll_session_ready(self, timeout: float = 120) -> None:
        """Fallback: poll until the session is ready (no SSE available)."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                resp = self._http.get(
                    self._url(ROUTE_LIST_TASKS.format(sid=self.sid)))
                status = resp.status_code
            except Exception:
                status = None                # transient: retry
            if status == 500 and self._init_failed(resp):
                raise RuntimeError(
                    f"Session init failed on endpoint: "
                    f"{resp.json().get('detail')}")
            if status == 410:
                # closing or expired.  Other statuses end the poll as
                # before (404 included: it is not conclusive this early);
                # the next real call reports them
                raise RuntimeError(f"session {self.sid} is gone (closing "
                                   "or expired)")
            if status is not None and status not in (409, 503):
                return  # session is ready (or already errored)
            time.sleep(1.0)
        raise RuntimeError(
            f"Session init timed out after {timeout}s (poll)")

    @staticmethod
    def _init_failed(resp) -> bool:
        """Whether a 500 is ``_check_initialized``'s failed-init answer."""
        try:
            detail = str(resp.json().get('detail') or '')
        except Exception:
            return False
        return detail.startswith('session init failed')

    @staticmethod
    def _serialize_task(td: dict) -> None:
        """Prepare a task dict for JSON transport (in-place).

        - Encodes callable ``function``, ``args``, ``kwargs`` via
          cloudpickle + base64.
        - Encodes ``metadata`` the same way when it is not JSON-safe
          (e.g. asyncflow dependency descriptors carry raw callables).
        - Strips non-serializable internal fields (``future``,
          ``_future``, ``backend``).
        """
        pickled_fields = td.get('_pickled_fields', [])

        # Serialize callable function
        fn = td.get('function')
        if callable(fn):
            encoded = base64.b64encode(_cp.dumps(fn)).decode('ascii')
            td['function'] = 'cloudpickle::' + encoded
            if 'function' not in pickled_fields:
                pickled_fields.append('function')

        # Serialize args/kwargs/metadata if not JSON-safe
        for field in ('args', 'kwargs', 'metadata'):
            val = td.get(field)
            if val is None:
                continue
            if isinstance(val, str) and val.startswith('cloudpickle::'):
                continue
            try:
                json.dumps(val)
            except (TypeError, ValueError):
                encoded = base64.b64encode(_cp.dumps(val)).decode('ascii')
                td[field] = 'cloudpickle::' + encoded
                if field not in pickled_fields:
                    pickled_fields.append(field)

        if pickled_fields:
            td['_pickled_fields'] = pickled_fields

        # Strip non-serializable internal fields
        td.pop('future', None)
        td.pop('_future', None)
        td.pop('backend', None)

        # Strip None-valued type-discriminator fields so that
        # BaseTask.from_dict() routes to the correct task class
        # (it checks key existence, not truthiness).
        for key in ('prompt', 'executable', 'function'):
            if key in td and td[key] is None:
                del td[key]


    def submit_tasks(self, task_dicts: list[dict]) -> list[dict]:
        """
        Submit tasks to the endpoint.

        Large submissions are split so each payload stays within the
        WebSocket frame limit (:data:`WS_PAYLOAD_LIMIT`); the batches are
        submitted sequentially.

        UIDs are assigned client-side (if absent) so the caller can
        start waiting for SSE notifications immediately.

        Args:
            task_dicts: List of task specification dicts.

        Returns:
            list[dict]: Submitted task info (uid, state).
        """
        self._require_session()

        # --- serialize callables and clean up internal fields ---
        for td in task_dicts:
            self._serialize_task(td)

        # --- assign UIDs client-side so we know them before submit ---
        for td in task_dicts:
            if 'uid' not in td:
                td['uid'] = f"task.{uuid.uuid4().hex[:8]}"

        # Remember what we submitted so wait_tasks() can validate UIDs.
        # A resubmitted uid forgets its previous result, so a wait on it
        # waits for the new run.
        with self._cond:
            for td in task_dicts:
                uid = str(td['uid'])
                self._submitted.add(uid)
                self._completed.pop(uid, None)
                self._arrived.pop(uid, None)

        # --- split into frame-size-bounded batches ---
        url = self._url(ROUTE_SUBMIT.format(sid=self.sid))
        batches: list[list[dict]] = []
        batch: list[dict]         = []
        batch_bytes                = 0

        for td in task_dicts:
            td_size = len(msgpack.packb(td, use_bin_type=True))
            if batch and batch_bytes + td_size > WS_PAYLOAD_LIMIT:
                batches.append(batch)
                batch       = []
                batch_bytes = 0
            batch.append(td)
            batch_bytes += td_size
        if batch:
            batches.append(batch)

        # --- submit batches sequentially ---
        # A failing batch raises with ``accepted_uids``: the uids of the
        # batches acked before it (sent in sequence, so exactly those).
        results: list[dict] = []
        accepted: list[str] = []
        try:
            for b in batches:
                resp = self._http.post(
                    url,
                    data=msgpack.packb({"tasks": b}, use_bin_type=True),
                    headers={"Content-Type": "application/msgpack"})
                self._raise(resp, f"submit {len(b)} task(s)")
                results.extend(resp.json())
                accepted.extend(str(td['uid']) for td in b)
        except Exception as e:
            e.accepted_uids = list(accepted)
            raise
        return results

    def wait_tasks(self, uids: list[str],
                   timeout: float | None = None) -> list[dict]:
        """
        Wait for tasks to reach terminal state via SSE notifications.

        Purely client-side: the persistent ``_on_task_done`` callback
        (registered at session init) accumulates completions into
        ``self._completed``.  This method checks the accumulator and
        blocks only until every requested UID appears there.

        Falls back to periodic polling when no event subscription is
        available (e.g. direct construction in tests).

        Args:
            uids: Task UIDs to wait for.
            timeout: Seconds to wait (None = forever).

        Returns:
            list[dict]: Completed task dicts.
        """
        self._require_session()

        # ------------------------------------------------------------------
        # Normalize input and fail fast.  Accept task UIDs (str) or task
        # objects/dicts (extract their 'uid'); reject anything else with a
        # TypeError, and reject UIDs never submitted via this session with a
        # ValueError.  Either way is better than blocking forever on a value
        # the wait can never satisfy.
        # ------------------------------------------------------------------
        norm: list[str] = []
        for item in uids:
            if isinstance(item, str):
                norm.append(item)
                continue
            uid = getattr(item, 'uid', None)
            if uid is None:
                try:
                    uid = item['uid']
                except (TypeError, KeyError, IndexError):
                    uid = None
            if uid is None:
                raise TypeError(
                    "wait_tasks: each item must be a task UID (str) or a "
                    "task object/dict with a 'uid'; got "
                    f"{type(item).__name__}")
            norm.append(str(uid))
        uids = norm

        # ------------------------------------------------------------------
        # Check if SSE notifications are available
        # ------------------------------------------------------------------
        has_sse = (self._bc is not None and
                   self._endpoint_id is not None and
                   self._plugin_name is not None)

        # ------------------------------------------------------------------
        # SSE-based wait (preferred path); the poll fallback shares the uid
        # check (first pass only), then polls
        # ------------------------------------------------------------------
        # The persistent `_on_task_done` callback fills `_completed` and
        # notifies the Condition on every completion.  Each requested result
        # is copied into `got` as it appears — the first copy in the same
        # critical section as the uid check — so expiry may drop anything
        # from `_completed` without a pending wait losing its result.
        deadline = (time.time() + timeout) if timeout is not None else None
        got: dict[str, dict] = {}
        with self._cond:
            sid = self._sid
            self._expire_completed()
            while True:
                for u in uids:
                    if u not in got and u in self._completed:
                        got[u] = self._completed[u]
                if len(got) == len(set(uids)):
                    break
                if self._sid != sid:            # also clears _submitted
                    raise RuntimeError(
                        f"wait_tasks: session changed from {sid} to "
                        f"{self._sid}; its tasks are not tracked any more")
                unknown = [u for u in uids
                           if u not in got and u not in self._submitted]
                if unknown:
                    raise ValueError(
                        "wait_tasks: unknown task UID(s), not submitted via "
                        "this session or completed more than "
                        f"{FINISHED_RETAIN_S:g} s ago: {unknown}")
                if not has_sse:
                    break
                remaining = None
                if deadline is not None:
                    remaining = deadline - time.time()
                    if remaining <= 0:
                        break
                self._cond.wait(remaining)

        if not has_sse:
            return self._wait_tasks_poll(uids, timeout, got, sid)

        return [got.get(uid, {"uid": uid, "state": "UNKNOWN"})
                for uid in uids]

    def _wait_tasks_poll(self, uids: list[str],
                         timeout: float | None = None,
                         got: dict | None = None,
                         sid: str | None = None) -> list[dict]:
        """Fallback wait via periodic polling (no SSE available).

        Like the SSE path, a terminal result is kept for this wait (and in
        the completion accumulator) as soon as a poll returns it, starting
        from *got* (results the accumulator already had), and polls ask
        only for the uids still outstanding — so a result the endpoint
        releases meanwhile is not lost.  An outstanding uid the endpoint
        does not know (released, or never there) raises ``ValueError``
        instead of a short answer.  The wait belongs to session *sid*
        (default: the current one); a switch to another session fails it.

        Decodes encoded return values just like the SSE path, so a caller
        sees the same objects no matter which transport served the wait.
        """
        sid      = sid or self._sid
        url      = self._url(ROUTE_WAIT.format(sid=sid))
        deadline = (time.time() + timeout) if timeout else None
        got   = dict(got or {})                 # terminal, kept for the wait
        last: dict[str, dict] = {}              # latest non-terminal answer

        while True:
            todo = [u for u in dict.fromkeys(uids) if u not in got]
            if not todo:
                return [got[u] for u in uids]
            payload: dict = {"uids": todo}
            if timeout is not None:
                payload["timeout"] = timeout
            resp = self._http.post(url, json=payload)
            if resp.is_error and resp.status_code == 404 and \
                    'none of the requested' in resp.text:
                found = []                      # not an unknown session
            else:
                self._raise(resp, f"wait {len(todo)} task(s)")
                found = resp.json()

            for t in found:
                self._decode_return_value(t)
                uid = str(t.get('uid'))
                if str(t.get('state', '')).upper() in TERMINAL_STATES:
                    got[uid] = t
                    with self._cond:            # as _on_task_done does
                        if self._sid != sid:    # not into another session
                            raise RuntimeError(
                                f"wait_tasks: session changed from {sid} "
                                f"to {self._sid}; its tasks are not "
                                "tracked any more")
                        self._completed[uid] = t
                        self._arrived[uid]   = time.monotonic()
                        self._arrived.move_to_end(uid)
                        self._submitted.discard(uid)
                        self._expire_completed()
                else:
                    last[uid] = t

            seen    = {str(t.get('uid')) for t in found}
            missing = [u for u in todo if u not in seen]
            if missing:
                raise ValueError(
                    "wait_tasks: task UID(s) not found on the endpoint "
                    "(finished tasks are kept for "
                    f"{FINISHED_RETAIN_S:g} s): {missing}")

            if all(u in got for u in uids) or \
                    (deadline and time.time() >= deadline):
                return [got.get(u) or last[u] for u in uids]

            time.sleep(1.0)

    def list_tasks(self) -> dict:
        """List all tasks in this session."""
        self._require_session()

        resp = self._http.get(self._url(ROUTE_LIST_TASKS.format(sid=self.sid)))
        self._raise(resp)
        return resp.json()

    def get_task(self, uid: str) -> dict:
        """
        Retrieve info for a single task.
        """
        self._require_session()

        url = self._url(ROUTE_TASK.format(sid=self.sid, uid=uid))
        resp = self._http.get(url)
        self._raise(resp)
        return resp.json()

    def cancel_task(self, uid: str) -> dict:
        """
        Cancel a task.
        """
        self._require_session()

        url = self._url(ROUTE_CANCEL.format(sid=self.sid, uid=uid))
        resp = self._http.post(url)
        self._raise(resp)
        return resp.json()

    def cancel_all_tasks(self) -> dict:
        """
        Cancel all non-terminal tasks in this session.
        """
        self._require_session()

        url = self._url(ROUTE_CANCEL_ALL.format(sid=self.sid))
        resp = self._http.post(url)
        self._raise(resp)
        return resp.json()

    def data_start(self, kind: str, name: str | None = None,
                   **kwargs) -> dict:
        """
        Start a data backend of type ``kind`` in the remote session.

        ``kwargs`` go to the remote data backend's constructor and must be
        JSON-serializable.  Returns ``{name, kind, state, endpoints}`` with
        the endpoints serialized as seen from the endpoint's side.
        """
        self._require_session()

        url  = self._url(ROUTE_DATA_START.format(sid=self.sid))
        resp = self._http.post(url, json={"kind": kind, "name": name,
                                          "kwargs": kwargs})
        self._raise(resp)
        return resp.json()

    def data_endpoints(self) -> dict:
        """Return ``{"backends": {name: {kind, state, endpoints}}}``."""
        self._require_session()

        url  = self._url(ROUTE_DATA_ENDPOINTS.format(sid=self.sid))
        resp = self._http.get(url)
        self._raise(resp)
        return resp.json()

    def data_shutdown(self, name: str) -> dict:
        """Shut down the remote data backend ``name``."""
        self._require_session()

        url  = self._url(ROUTE_DATA_SHUTDOWN.format(sid=self.sid, name=name))
        resp = self._http.post(url)
        self._raise(resp)
        return resp.json()


# ---------------------------------------------------------------------------
# Server-side plugin
# ---------------------------------------------------------------------------

class PluginRhapsody(Plugin):
    '''
    Rhapsody plugin for ORBIT.

    Exposes the RHAPSODY Session / Task API via REST endpoints:

    - POST  /rhapsody/register_session      – create session
    - POST  /rhapsody/submit/{sid}           – submit tasks
    - POST  /rhapsody/wait/{sid}             – query task states
    - GET   /rhapsody/list_tasks/{sid}       – list all tasks
    - GET   /rhapsody/task/{sid}/{uid}       – get single task
    - POST  /rhapsody/cancel/{sid}/{uid}     – cancel single task
    - POST  /rhapsody/cancel_all/{sid}       – cancel all tasks
    - POST  /rhapsody/data_start/{sid}       – start a data backend
    - GET   /rhapsody/data_endpoints/{sid}   – list data backends
    - POST  /rhapsody/data_shutdown/{sid}/{name} – stop a data backend

    Notification topics: ``session_status``, ``task_status``,
    ``task_status_batch``.
    '''

    plugin_name = "rhapsody"
    default_roles = ('compute', 'standalone')
    session_class = RhapsodySession
    client_class = RhapsodyClient
    version = '0.0.1'

    ui_config = {
        "icon": "🎼",
        "title": "Rhapsody Tasks",
        "description": "Submit compute tasks, wait for results, view stdout/stderr.",
        "forms": [{
            "id": "submit",
            "title": "📝 Submit Task",
            "layout": "single",
            "fields": [
                {"name": "exec", "type": "text", "label": "Executable",
                 "default": "/bin/echo", "css_class": "rh-exec"},
                {"name": "args", "type": "text", "label": "Arguments (space-separated)",
                 "default": "hello from rhapsody", "css_class": "rh-args"},
                {"name": "backends", "type": "select", "label": "Backend",
                 "options": ["dragon_native", "dragon_v3", "concurrent"],
                 "css_class": "rh-backends"},
                {"name": "timeout", "type": "number", "label": "Timeout (s)",
                 "default": "", "css_class": "rh-timeout"},
                {"name": "ranks",   "type": "number", "label": "MPI Ranks",
                 "default": "", "css_class": "rh-ranks"},
                {"name": "type",    "type": "select", "label": "Task Type",
                 "options": ["", "mpi"],
                 "css_class": "rh-type"},
                {"name": "cwd",     "type": "text",   "label": "Working Dir",
                 "default": "", "css_class": "rh-cwd"},
            ],
            "submit": {"label": "▶ Submit Task", "style": "success"}
        }],
        "monitors": [{
            "id": "tasks",
            "title": "📊 Task Monitor",
            "type": "task_list",
            "css_class": "rh-output",
            "empty_text": "No tasks submitted yet."
        }],
        "notifications": {
            "topic": "task_status",
            "id_field": "uid",
            "state_field": "state"
        }
    }

    @classmethod
    def is_enabled(cls, app: FastAPI) -> bool:
        """Rhapsody loads on compute nodes (inside an allocation) and on
        standalone hosts (no batch system at all).  Both can host Dragon
        workers; brokers and login nodes deliberately don't load Rhapsody.
        """
        from .utils import host_role
        return host_role(app)['role'] in ('compute', 'standalone')

    def __init__(self, app: FastAPI, instance_name: str = "rhapsody"):
        super().__init__(app, instance_name)

        # Endpoint-wide notification coalescing window — resolved once here
        # (not per flush) and handed to every session this plugin creates.
        self._notify_window = _resolve_notify_window()

        # Operator default for backend constructor kwargs, resolved once.
        self._env_backend_kwargs = _resolve_backend_kwargs_env()

        # Endpoint-wide frame budgets — likewise resolved once, from the
        # hosting runtime's *effective* frame cap rather than the protocol
        # default, so a runtime tuned below FRAME_CAP shrinks both budgets
        # instead of letting the transport drop the frames they permit.
        self._frame_cap           = _resolve_frame_cap(app)
        self._notify_batch_bytes  = self._frame_cap // BUDGET_RATIO
        self._return_value_limit  = self._frame_cap // BUDGET_RATIO
        self._output_notify_limit = self._frame_cap // OUTPUT_RATIO

        self.add_route_post(ROUTE_SUBMIT,     self.submit_tasks)
        self.add_route_post(ROUTE_WAIT,       self.wait_tasks)
        self.add_route_get (ROUTE_LIST_TASKS, self.list_tasks)
        self.add_route_get (ROUTE_TASK,       self.get_task)
        self.add_route_post(ROUTE_CANCEL,     self.cancel_task)
        self.add_route_post(ROUTE_CANCEL_ALL, self.cancel_all_tasks)

        self.add_route_post(ROUTE_DATA_START,     self.data_start)
        self.add_route_get (ROUTE_DATA_ENDPOINTS, self.data_endpoints)
        self.add_route_post(ROUTE_DATA_SHUTDOWN,  self.data_shutdown)

    async def register_session(self, request: Request) -> dict:
        """Register a new Rhapsody session.

        Accepts an optional JSON body with ``{"backends": ["name", ...]}``
        plus the base session-policy fields ``sid`` / ``lifetime`` / ``ttl``
        (see :meth:`Plugin.register_session`).

        Session initialization happens asynchronously in the background.
        The SID is returned immediately.  The client should wait for a
        ``session_status`` SSE notification (``status: "ready"``) before
        submitting tasks, or handle HTTP 409 on early requests.
        """
        try:
            data = await request.json()
        except Exception:
            data = {}
        if not isinstance(data, dict):
            data = {}

        # Validate `backends` synchronously: a non-list (e.g. a bare string)
        # would otherwise be iterated char-by-char and fail only in the
        # background session init, long after the 200 was returned.
        backends = data.get('backends')
        if backends is not None and (
                not isinstance(backends, list) or
                not all(isinstance(b, str) for b in backends)):
            raise HTTPException(
                status_code=400,
                detail="'backends' must be a list of backend names")
        requested = data.get('backend_kwargs')

        owner              = self._request_owner(request)
        sid, lifetime, ttl = await self._normalize_session_policy(data)

        self._ensure_cleanup_task()

        # Reserved persistent 'default' — created on demand (see the
        # `_ensure_default_session` override), reporting its real status.
        if sid == DEFAULT_SID:
            self._warn_unused_kwargs(sid, requested)
            session = await self._ensure_default_session()
            self._touch(sid)
            return {"sid": sid, "status": self._session_status(session)}

        if sid is None:
            sid = f"session.{uuid.uuid4().hex[:8]}"
            while sid in self._sessions:
                sid = f"session.{uuid.uuid4().hex[:8]}"

        # Reconnect to an existing session (any client) — do not rebuild it.
        # Report the session's real status: its init may have long completed,
        # and the reconnecting client would otherwise wait for a
        # `session_status` notification emitted before it attached.
        if sid in self._sessions:
            self._warn_unused_kwargs(sid, requested)
            self._touch(sid)
            log.info("[%s] Reconnected session %s", self.instance_name, sid)
            return {"sid": sid,
                    "status": self._session_status(self._sessions[sid])}

        # A new session: `backend_kwargs` must be well-formed and name
        # backends it starts (a key for any other is most likely a typo).
        try:
            requested = _check_backend_kwargs(requested, "'backend_kwargs'")
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e)) from e
        backend_names = self._backend_names(backends)
        unknown = set(requested) - set(backend_names or DEFAULT_BACKENDS)
        if unknown:
            raise HTTPException(
                status_code=400,
                detail=f"'backend_kwargs' names backends the session does "
                       f"not start: {sorted(unknown)}")
        backend_kwargs = self._backend_kwargs(requested)

        # Build (with the injected profiler) and record, then kick the
        # background init so the HTTP response — and the WebSocket slot — is
        # released immediately, before Dragon is up.
        session = self._create_session(sid, backend_names=backend_names,
                                       backend_kwargs=backend_kwargs)
        self._record_session(sid, session, lifetime, ttl, owner)
        log.info("[%s] Registered session %s", self.instance_name, sid)
        asyncio.create_task(self._init_session(sid, session))

        return {"sid": sid, "status": "initializing"}

    @staticmethod
    def _backend_names(backends: list[str] | None) -> list[str] | None:
        """Resolve the backend list for a new session.

        When the client names no backend, honour
        ``$RADICAL_ORBIT_RHAPSODY_BACKEND`` so the endpoint operator can pick
        the right backend at service launch (e.g. ``concurrent`` on a laptop
        without Dragon).  Returns ``None`` when neither is set so the session
        falls back to its own default (``dragon_native``).
        """
        if backends:
            return backends
        env_backend = os.environ.get('RADICAL_ORBIT_RHAPSODY_BACKEND')
        return [env_backend] if env_backend else None

    def _backend_kwargs(self, requested: dict[str, dict] | None
                        ) -> dict[str, dict]:
        """Resolve the backend constructor kwargs for a new session.

        Starts from the operator's default
        (``$RADICAL_ORBIT_RHAPSODY_BACKEND_KWARGS``); a backend named in
        *requested* replaces the default entry of that backend as a whole.
        The env value is a default, not a limit.  Deep-copied, so a backend
        that edits its kwargs cannot change another session's.
        """
        return copy.deepcopy({**self._env_backend_kwargs, **(requested or {})})

    def _warn_unused_kwargs(self, sid: str, requested) -> None:
        """Warn that `backend_kwargs` do not apply to an existing session."""
        if requested:
            log.warning("[%s] backend_kwargs ignored for session %s: they"
                        " apply only when a new session is created",
                        self.instance_name, sid)

    def _create_session(self, sid: str, **kwargs) -> RhapsodySession:
        """Build a session and inject the endpoint's shared profiler,
        notification window and frame budgets.

        Extends the base factory (which injects ``_plugin``) so every
        rhapsody session profiles against the one endpoint-runtime profiler
        instead of digging it out of app state on first use, coalesces
        notifications over the endpoint-configured window, and sizes its
        return values / notification frames against the host runtime's
        effective frame cap.
        """
        session = super()._create_session(sid, **kwargs)
        svc = getattr(self._app.state, 'endpoint_service', None)
        session._prof = getattr(svc, '_prof', None) or \
                        rprof.Profiler('rhapsody', ns='radical.orbit')
        session._notify_window       = self._notify_window
        session._notify_batch_bytes  = self._notify_batch_bytes
        session._return_value_limit  = self._return_value_limit
        session._output_notify_limit = self._output_notify_limit
        return session

    @staticmethod
    def _session_status(session) -> str:
        """Report a session's real initialization state.

        ``initializing`` while the background init is still running,
        ``failed`` once init errored, ``ready`` otherwise.
        """
        if not session._init_ready.is_set():
            return "initializing"
        if session._init_error:
            return "failed"
        return "ready"

    async def _ensure_default_session(self):
        """Return the persistent ``default`` session, creating it on demand.

        Rhapsody sessions need their background initialization kicked, so
        the base on-demand path does not suffice: the session is built
        through rhapsody's direct-build path (endpoint-startup backend
        defaults — no client body is available here) and its init task is
        started, exactly like a fresh create.  Creation is guarded by the
        base default lock so two concurrent first requests cannot
        double-create it.
        """
        session = self._sessions.get(DEFAULT_SID)
        if session is not None:
            return session
        async with self._default_lock:
            session = self._sessions.get(DEFAULT_SID)
            if session is None:
                session = self._create_session(
                    DEFAULT_SID, backend_names=self._backend_names(None),
                    backend_kwargs=self._backend_kwargs(None))
                self._record_session(DEFAULT_SID, session, 'persistent', None)
                log.info("[%s] Created persistent 'default' session",
                         self.instance_name)
                asyncio.create_task(self._init_session(DEFAULT_SID, session))
            return session

    async def _init_session(self, sid: str, session) -> None:
        """Background task: initialize a session and notify via SSE."""
        if session._init_ready.is_set():
            return  # already initialized (e.g. by test setup)

        try:
            if hasattr(session, 'initialize'):
                await session.initialize()

            self._dispatch_notify("session_status", {
                "sid":    sid,
                "status": "ready",
            }, session=sid)

        except Exception as e:
            log.error("[%s] Session %s init failed: %s",
                      self.instance_name, sid, e)
            self._dispatch_notify("session_status", {
                "sid":    sid,
                "status": "failed",
                "error":  str(e),
            }, session=sid)
        except asyncio.CancelledError:
            # unblock waiters and tell a client waiting on SSE, instead of
            # their timeouts (initialize sets these only on some paths)
            if not session._init_ready.is_set():
                session._init_error = "session initialization cancelled"
                session._init_ready.set()
            self._dispatch_notify("session_status", {
                "sid":    sid,
                "status": "failed",
                "error":  "session initialization cancelled",
            }, session=sid)
            raise

    # -- route handlers -----------------------------------------------------

    async def submit_tasks(self, request: Request) -> dict:
        sid        = request.path_params['sid']
        data       = await request.json()
        task_dicts = data.get('tasks', [])
        return await self._forward(sid, RhapsodySession.submit_tasks,
                                   task_dicts=task_dicts)

    async def wait_tasks(self, request: Request) -> dict:
        sid = request.path_params['sid']
        data = await request.json()
        uids = data.get('uids', [])
        timeout = data.get('timeout')
        return await self._forward(sid, RhapsodySession.wait_tasks,
                                   uids=uids, timeout=timeout)

    async def list_tasks(self, request: Request) -> dict:
        sid = request.path_params['sid']
        return await self._forward(sid, RhapsodySession.list_tasks)

    async def get_task(self, request: Request) -> dict:
        sid = request.path_params['sid']
        uid = request.path_params['uid']
        return await self._forward(sid, RhapsodySession.get_task, uid=uid)

    async def cancel_task(self, request: Request) -> dict:
        sid = request.path_params['sid']
        uid = request.path_params['uid']
        return await self._forward(sid, RhapsodySession.cancel_task, uid=uid)

    async def cancel_all_tasks(self, request: Request) -> dict:
        sid = request.path_params['sid']
        return await self._forward(sid, RhapsodySession.cancel_all_tasks)

    async def data_start(self, request: Request) -> dict:
        sid  = request.path_params['sid']
        data = await request.json()
        if not isinstance(data, dict) or not isinstance(data.get('kind'), str):
            raise HTTPException(status_code=400,
                                detail="body needs a string 'kind'")
        if not isinstance(data.get('name'), (str, type(None))):
            raise HTTPException(status_code=400,
                                detail="'name' must be a string")
        kwargs = data.get('kwargs') or {}
        if not isinstance(kwargs, dict):
            raise HTTPException(status_code=400,
                                detail="'kwargs' must be an object")
        return await self._forward(sid, RhapsodySession.data_start,
                                   kind=data['kind'], name=data.get('name'),
                                   kwargs=kwargs)

    async def data_endpoints(self, request: Request) -> dict:
        sid = request.path_params['sid']
        return await self._forward(sid, RhapsodySession.data_endpoints)

    async def data_shutdown(self, request: Request) -> dict:
        sid  = request.path_params['sid']
        name = request.path_params['name']
        return await self._forward(sid, RhapsodySession.data_shutdown,
                                   name=name)
