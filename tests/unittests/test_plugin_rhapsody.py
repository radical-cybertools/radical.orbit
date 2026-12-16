'''
Unit tests for the Rhapsody Endpoint plugin.

All RHAPSODY imports are mocked so the tests do not require the rhapsody
package to be installed.
'''

import threading
from collections import Counter
import time
import json
import asyncio

import pytest
from unittest.mock import patch, MagicMock, AsyncMock

from fastapi import FastAPI, HTTPException
from starlette.testclient import TestClient
from starlette.requests import Request

# ---------------------------------------------------------------------------
# Mock rhapsody *before* importing the plugin so the guarded import succeeds
# ---------------------------------------------------------------------------

_mock_rh = MagicMock()

# BaseTask.from_dict returns a task-like dict/mock
def _fake_from_dict(d):
    t = MagicMock()
    t.uid = d.get('uid', 'task.000001')
    t.state = d.get('state', 'SUBMITTED')
    t.get = lambda k, default=None: d.get(k, default)
    t.__getitem__ = lambda self_, k: d[k]
    t.__contains__ = lambda self_, k: k in d
    t.__iter__ = lambda self_: iter(d)
    t.items = lambda: d.items()
    t.keys = lambda: d.keys()

    # Allow dict(t) to work
    def _dict_conv():
        return dict(d, uid=t.uid, state=t.state)
    # Make dict(t) produce the expected mapping
    t.__iter__ = lambda self_: iter(d)
    t.__len__ = lambda self_: len(d)

    # Provide to_dict() that returns a JSON-serializable dict
    def _to_dict():
        ret = {
            'uid': t.uid,
            'state': str(t.state) if t.state else 'SUBMITTED',
            'executable': d.get('executable', ''),
            'arguments': d.get('arguments', []),
        }
        for k in ('task_backend_specific_kwargs', 'backend',
                   'function', 'return_value', 'stdout', 'stderr'):
            if k in d:
                ret[k] = d[k]
        return ret
    t.to_dict = _to_dict

    return t

_mock_rh.BaseTask.from_dict = _fake_from_dict
_mock_rh.Session = MagicMock
_mock_rh.get_backend = MagicMock(return_value=MagicMock())


@pytest.fixture(autouse=True)
def _patch_rhapsody():
    '''Patch `rhapsody` into sys.modules and into plugin_rhapsody.rh.'''
    import sys
    sys.modules['rhapsody'] = _mock_rh

    with patch('radical.orbit.plugin_rhapsody.rh', _mock_rh):
        yield

    # clean up
    sys.modules.pop('rhapsody', None)


# Now import after the mock is in place
from radical.orbit.plugin_base import DEFAULT_SID  # noqa: E402
from radical.orbit.plugin_rhapsody import (  # noqa: E402
    PluginRhapsody,
    RhapsodySession,
    RhapsodyClient,
    _DataEntry,
)

# Capture the unpatched initialize coroutine BEFORE the autouse stub
# fixture is applied, so the start-telemetry regression test below can
# exercise the real method.
_REAL_INITIALIZE = RhapsodySession.initialize


# Stub RhapsodySession.initialize for every test in this module.
# The background `_init_session` task runs concurrently inside the same
# TestClient.post that registers the session, so the test's own
# `_init_ready.set()` always loses the race with `await initialize()`
# — and initialize() now awaits start_telemetry / awaitable backends
# that the sync MagicMock cannot satisfy.  These tests assign their own
# mock `_rh_session` afterwards, so the real initialize is unwanted.
@pytest.fixture(autouse=True)
def _stub_session_initialize():
    with patch.object(RhapsodySession, 'initialize', new_callable=AsyncMock):
        yield


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_plugin():
    app = FastAPI()
    plugin = PluginRhapsody(app)
    client = TestClient(app)
    return app, plugin, client


def _register(client, plugin):
    resp = client.post(f"{plugin.namespace}/register_session")
    assert resp.status_code == 200
    sid = resp.json()['sid']
    # Mark session as initialized — tests mock _rh_session directly
    plugin._sessions[sid]._init_ready.set()
    return sid


# ---------------------------------------------------------------------------
# Plugin initialisation
# ---------------------------------------------------------------------------

def test_plugin_rhapsody_init():
    app, plugin, client = _make_plugin()

    assert plugin.plugin_name == 'rhapsody'
    assert plugin.instance_name == 'rhapsody'

    route_pats = [p.pattern for _, p, _, _ in app.state.direct_routes]
    ns = plugin.namespace.lstrip('/')
    assert any(f'{ns}/submit/' in p for p in route_pats)
    assert any(f'{ns}/wait/' in p for p in route_pats)
    assert any(f'{ns}/task/' in p for p in route_pats)
    assert any(f'{ns}/cancel/' in p for p in route_pats)
    assert any(f'{ns}/cancel_all/' in p for p in route_pats)


def test_plugin_rhapsody_class_attributes():
    assert PluginRhapsody.session_class is RhapsodySession
    assert PluginRhapsody.client_class is RhapsodyClient
    assert PluginRhapsody.version == '0.0.1'


# ---------------------------------------------------------------------------
# Session lifecycle
# ---------------------------------------------------------------------------

def test_register_session():
    _, plugin, client = _make_plugin()
    sid = _register(client, plugin)

    assert sid in plugin._sessions
    assert sid.startswith("session.")


def test_register_multiple_sessions():
    _, plugin, client = _make_plugin()
    sids = [_register(client, plugin) for _ in range(3)]

    assert len(set(sids)) == 3
    assert len(plugin._sessions) == 3


def test_register_session_policy_passthrough():
    '''The rhapsody override forwards the base sid/lifetime/ttl policy:
    explicit-sid create, reconnect, and 409 on an incoherent pair.'''
    _, plugin, client = _make_plugin()

    # Explicit sid + ttl lifetime create
    resp = client.post(f"{plugin.namespace}/register_session",
                       json={"sid": "s1", "lifetime": "ttl", "ttl": 30})
    assert resp.status_code == 200
    assert resp.json()['sid'] == "s1"
    assert (plugin._records["s1"].lifetime,
            plugin._records["s1"].ttl,
            plugin._records["s1"].owner) == ('ttl', 30.0, None)
    plugin._sessions["s1"]._init_ready.set()

    # Reconnect with the same policy — no rebuild, same sid
    obj  = plugin._sessions["s1"]
    resp = client.post(f"{plugin.namespace}/register_session",
                       json={"sid": "s1", "lifetime": "ttl", "ttl": 30})
    assert resp.status_code == 200
    assert resp.json()['sid'] == "s1"
    assert plugin._sessions["s1"] is obj

    # Incoherent pair maps to 409
    resp = client.post(f"{plugin.namespace}/register_session",
                       json={"lifetime": "ttl"})
    assert resp.status_code == 409


def test_register_session_reconnect_real_status():
    '''Reconnect reports the session's real init status — 'ready' once
    init completed, 'failed' once it errored — not 'initializing'.'''
    _, plugin, client = _make_plugin()

    resp = client.post(f"{plugin.namespace}/register_session",
                       json={"sid": "s1"})
    assert resp.status_code == 200
    assert resp.json()['status'] == 'initializing'

    # Reconnect to a ready session reports 'ready'
    session = plugin._sessions["s1"]
    session._init_ready.set()
    resp = client.post(f"{plugin.namespace}/register_session",
                       json={"sid": "s1"})
    assert resp.status_code == 200
    assert resp.json() == {'sid': 's1', 'status': 'ready'}

    # ... and 'failed' once init errored
    session._init_error = 'boom'
    resp = client.post(f"{plugin.namespace}/register_session",
                       json={"sid": "s1"})
    assert resp.json()['status'] == 'failed'


def test_register_session_backends_must_be_list():
    '''A non-list `backends` (e.g. a bare string) is rejected synchronously
    with 400 — it would otherwise fail only in the background init.'''
    _, plugin, client = _make_plugin()
    resp = client.post(f"{plugin.namespace}/register_session",
                       json={"backends": "dragon_v3"})
    assert resp.status_code == 400


_WPN = {"dragon_v3": {"batch_kwargs": {"workers_per_node": 8}}}
_NATIVE = {"dragon_native": {"workers_per_node": 8}}


def test_default_backend_is_dragon_native():
    assert RhapsodySession('sess.dflt').backend_names == ['dragon_native']


def test_register_session_backend_kwargs_reach_session(monkeypatch):
    '''`backend_kwargs` from the request land on the session.'''
    monkeypatch.delenv('RADICAL_ORBIT_RHAPSODY_BACKEND_KWARGS', raising=False)
    _, plugin, client = _make_plugin()
    resp = client.post(f"{plugin.namespace}/register_session",
                       json={"backends": ["dragon_v3"],
                             "backend_kwargs": _WPN})
    assert resp.status_code == 200
    assert plugin._sessions[resp.json()['sid']].backend_kwargs == _WPN


def test_register_session_backend_kwargs_default_backend(monkeypatch):
    '''Without `backends`, kwargs for the default backend are accepted.'''
    monkeypatch.delenv('RADICAL_ORBIT_RHAPSODY_BACKEND', raising=False)
    monkeypatch.delenv('RADICAL_ORBIT_RHAPSODY_BACKEND_KWARGS', raising=False)
    _, plugin, client = _make_plugin()
    resp = client.post(f"{plugin.namespace}/register_session",
                       json={"backend_kwargs": _NATIVE})
    assert resp.status_code == 200
    assert plugin._sessions[resp.json()['sid']].backend_kwargs == _NATIVE


def test_register_session_backend_kwargs_env_default(monkeypatch):
    '''The env default applies; a request entry replaces it per backend.'''
    monkeypatch.delenv('RADICAL_ORBIT_RHAPSODY_BACKEND', raising=False)
    monkeypatch.setenv('RADICAL_ORBIT_RHAPSODY_BACKEND_KWARGS', json.dumps(
        {"dragon_v3": {"batch_kwargs": {"workers_per_node": 4}},
         "concurrent": {"max_workers": 2}}))
    _, plugin, client = _make_plugin()

    resp = client.post(f"{plugin.namespace}/register_session")
    sess = plugin._sessions[resp.json()['sid']]
    assert sess.backend_kwargs["dragon_v3"] == \
        {"batch_kwargs": {"workers_per_node": 4}}

    resp = client.post(f"{plugin.namespace}/register_session",
                       json={"backends": ["dragon_v3"],
                             "backend_kwargs": _WPN})
    sess = plugin._sessions[resp.json()['sid']]
    assert sess.backend_kwargs == {**_WPN, "concurrent": {"max_workers": 2}}


@pytest.mark.parametrize('value', [
    "workers_per_node=8",
    ["dragon_v3"],
    {"dragon_v3": 8},
    {"concurrent": {"max_workers": 2}},       # backend not started
])
def test_register_session_backend_kwargs_rejected(monkeypatch, value):
    monkeypatch.delenv('RADICAL_ORBIT_RHAPSODY_BACKEND_KWARGS', raising=False)
    _, plugin, client = _make_plugin()
    resp = client.post(f"{plugin.namespace}/register_session",
                       json={"backends": ["dragon_v3"],
                             "backend_kwargs": value})
    assert resp.status_code == 400
    assert 'backend_kwargs' in resp.json()['detail']
    assert not plugin._sessions


@pytest.mark.parametrize('raw', ['{not json', '[1, 2]', '{"dragon_v3": 8}'])
def test_register_session_backend_kwargs_bad_env(monkeypatch, caplog, raw):
    '''An invalid env default logs an error at plugin init and is ignored.'''
    monkeypatch.setenv('RADICAL_ORBIT_RHAPSODY_BACKEND_KWARGS', raw)
    with caplog.at_level('ERROR', logger='radical.orbit'):
        _, plugin, client = _make_plugin()
    assert 'RADICAL_ORBIT_RHAPSODY_BACKEND_KWARGS' in caplog.text
    resp = client.post(f"{plugin.namespace}/register_session")
    assert resp.status_code == 200
    assert plugin._sessions[resp.json()['sid']].backend_kwargs == {}


def test_register_session_backends_must_be_strings():
    _, plugin, client = _make_plugin()
    resp = client.post(f"{plugin.namespace}/register_session",
                       json={"backends": [["dragon_v3"]]})
    assert resp.status_code == 400


def test_reconnect_ignores_backend_kwargs(monkeypatch, caplog):
    '''A reconnect is not checked against the request's backends; its
    kwargs are ignored with a warning and the session is unchanged.'''
    monkeypatch.delenv('RADICAL_ORBIT_RHAPSODY_BACKEND_KWARGS', raising=False)
    _, plugin, client = _make_plugin()
    resp = client.post(f"{plugin.namespace}/register_session",
                       json={"backends": ["concurrent"]})
    sid = resp.json()['sid']
    with caplog.at_level('WARNING', logger='radical.orbit'):
        resp = client.post(f"{plugin.namespace}/register_session",
                           json={"sid": sid, "backend_kwargs":
                                 {"concurrent": {"max_workers": 2}}})
    assert resp.status_code == 200
    assert plugin._sessions[sid].backend_kwargs == {}
    assert 'backend_kwargs ignored' in caplog.text


def test_register_session_backend_kwargs_reserved_key(monkeypatch):
    monkeypatch.delenv('RADICAL_ORBIT_RHAPSODY_BACKEND_KWARGS', raising=False)
    _, plugin, client = _make_plugin()
    resp = client.post(f"{plugin.namespace}/register_session",
                       json={"backend_kwargs":
                             {"dragon_v3": {"backend_name": "x"}}})
    assert resp.status_code == 400
    assert 'backend_name' in resp.json()['detail']


def test_reconnect_ignores_malformed_backend_kwargs(monkeypatch):
    monkeypatch.delenv('RADICAL_ORBIT_RHAPSODY_BACKEND_KWARGS', raising=False)
    _, plugin, client = _make_plugin()
    sid = client.post(f"{plugin.namespace}/register_session").json()['sid']
    resp = client.post(f"{plugin.namespace}/register_session",
                       json={"sid": sid, "backend_kwargs": {"dragon_v3": 8}})
    assert resp.status_code == 200


@pytest.mark.asyncio
async def test_initialize_releases_backends_on_later_failure(monkeypatch):
    '''A backend that fails to build releases those already started.'''
    from radical.orbit import plugin_rhapsody as prh

    first = MagicMock(spec=['shutdown'])
    first.shutdown = AsyncMock()
    get_backend = MagicMock(side_effect=[first, TypeError("bad kwarg")])
    monkeypatch.setattr(prh.rh, 'get_backend', get_backend)

    sess = RhapsodySession('sess.partial', backend_names=['a', 'b'])
    with pytest.raises(TypeError):
        await _REAL_INITIALIZE(sess)

    first.shutdown.assert_awaited_once()
    assert 'bad kwarg' in sess._init_error


@pytest.mark.asyncio
async def test_initialize_releases_backends_on_cancel(monkeypatch):
    '''Init cancelled while awaiting a later backend releases the first.'''
    from radical.orbit import plugin_rhapsody as prh

    first = MagicMock(spec=['shutdown'])
    first.shutdown = AsyncMock()
    started = asyncio.Event()

    async def _slow():
        started.set()
        await asyncio.sleep(10)

    monkeypatch.setattr(prh.rh, 'get_backend',
                        MagicMock(side_effect=[first, _slow()]))
    sess = RhapsodySession('sess.cancel', backend_names=['a', 'b'])
    task = asyncio.create_task(_REAL_INITIALIZE(sess))
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    first.shutdown.assert_awaited_once()
    assert sess._init_ready.is_set()
    assert sess._init_error == "session initialization cancelled"


@pytest.mark.asyncio
async def test_initialize_releases_backends_when_session_fails(monkeypatch):
    '''A failing rh.Session construction releases the started backends.'''
    from radical.orbit import plugin_rhapsody as prh

    first = MagicMock(spec=['shutdown'])
    first.shutdown = AsyncMock()
    monkeypatch.setattr(prh.rh, 'get_backend', MagicMock(return_value=first))
    monkeypatch.setattr(prh.rh, 'Session',
                        MagicMock(side_effect=TypeError("bad session")))
    sess = RhapsodySession('sess.rhfail', backend_names=['a'])
    with pytest.raises(TypeError):
        await _REAL_INITIALIZE(sess)
    first.shutdown.assert_awaited_once()
    assert 'bad session' in sess._init_error


@pytest.mark.asyncio
async def test_cancelled_init_notifies_failed():
    '''A cancelled init sends session_status failed before re-raising.'''
    _, plugin, _ = _make_plugin()
    session = MagicMock()
    session._init_ready.is_set.return_value = False
    session.initialize = AsyncMock(side_effect=asyncio.CancelledError)
    sent = []
    plugin._dispatch_notify = lambda topic, data, session=None: \
        sent.append((topic, data))
    with pytest.raises(asyncio.CancelledError):
        await plugin._init_session('s1', session)
    assert sent == [("session_status", {
        "sid": "s1", "status": "failed",
        "error": "session initialization cancelled"})]
    session._init_ready.set.assert_called_once()


def test_backend_kwargs_not_shared_between_sessions(monkeypatch):
    monkeypatch.delenv('RADICAL_ORBIT_RHAPSODY_BACKEND', raising=False)
    monkeypatch.setenv('RADICAL_ORBIT_RHAPSODY_BACKEND_KWARGS',
                       json.dumps(_WPN))
    _, plugin, client = _make_plugin()
    a = client.post(f"{plugin.namespace}/register_session").json()['sid']
    b = client.post(f"{plugin.namespace}/register_session").json()['sid']
    plugin._sessions[a].backend_kwargs['dragon_v3']['batch_kwargs'].clear()
    assert plugin._sessions[b].backend_kwargs == _WPN


@pytest.mark.asyncio
async def test_default_session_uses_env_backend_kwargs(monkeypatch):
    monkeypatch.delenv('RADICAL_ORBIT_RHAPSODY_BACKEND', raising=False)
    monkeypatch.setenv('RADICAL_ORBIT_RHAPSODY_BACKEND_KWARGS',
                       json.dumps(_WPN))
    _, plugin, _ = _make_plugin()
    with patch.object(PluginRhapsody, '_init_session', new_callable=AsyncMock):
        session = await plugin._ensure_default_session()
    assert session.backend_kwargs == _WPN


@pytest.mark.asyncio
async def test_initialize_passes_backend_kwargs(monkeypatch):
    '''initialize() hands each backend its own kwargs (none: no kwargs).'''
    from radical.orbit import plugin_rhapsody as prh

    get_backend = MagicMock(return_value=MagicMock(spec=[]))
    monkeypatch.setattr(prh.rh, 'get_backend', get_backend)
    monkeypatch.setattr(prh.rh, 'Session',
                        MagicMock(return_value=MagicMock(spec=[])))
    monkeypatch.setattr(prh, '_telemetry_available', lambda: False)

    sess = RhapsodySession('sess.kw', backend_names=['dragon_v3', 'other'],
                           backend_kwargs=_WPN)
    await _REAL_INITIALIZE(sess)

    assert sess._init_error is None
    assert get_backend.call_args_list == [
        (('dragon_v3',), {"batch_kwargs": {"workers_per_node": 8}}),
        (('other',), {}),
    ]


def test_register_session_sid_collision_mints_unique(monkeypatch):
    '''Minting a fresh sid loops until it does not collide with a live one.'''
    import radical.orbit.plugin_rhapsody as rmod
    _, plugin, client = _make_plugin()

    # Pre-occupy the id the first mint would produce so the loop must retry.
    plugin._sessions['session.aaaaaaaa'] = object()

    class _FakeUUID:
        def __init__(self, h):
            self.hex = h

    seq = iter([_FakeUUID('aaaaaaaa' + '0' * 24),
                _FakeUUID('bbbbbbbb' + '0' * 24)])
    monkeypatch.setattr(rmod.uuid, 'uuid4', lambda: next(seq))

    with patch.object(RhapsodySession, 'initialize', new_callable=AsyncMock):
        resp = client.post(f"{plugin.namespace}/register_session")
    assert resp.status_code == 200
    assert resp.json()['sid'] == 'session.bbbbbbbb'   # skipped the collision


@pytest.mark.asyncio
async def test_register_default_session():
    '''register_session(sid='default') creates the persistent default
    session, kicks its background init, and reports the real status.'''
    _, plugin, _ = _make_plugin()

    with patch.object(PluginRhapsody, '_init_session',
                      new_callable=AsyncMock) as init_mock:
        request = MagicMock(spec=Request)
        request.json = AsyncMock(return_value={"sid": DEFAULT_SID})
        resp = await plugin.register_session(request)
        await asyncio.sleep(0)   # let the init task run

    assert resp['sid']    == DEFAULT_SID
    assert resp['status'] == 'initializing'
    assert plugin._records[DEFAULT_SID].lifetime == 'persistent'
    init_mock.assert_called_once_with(
        DEFAULT_SID, plugin._sessions[DEFAULT_SID])

    # Re-register once ready reports the real status; no rebuild, no re-init
    session = plugin._sessions[DEFAULT_SID]
    session._init_ready.set()
    with patch.object(PluginRhapsody, '_init_session',
                      new_callable=AsyncMock) as init_mock:
        resp = await plugin.register_session(request)
    assert resp == {'sid': DEFAULT_SID, 'status': 'ready'}
    assert plugin._sessions[DEFAULT_SID] is session
    init_mock.assert_not_called()


@pytest.mark.asyncio
async def test_default_session_via_forward():
    '''An unregistered `_forward` to 'default' auto-creates the rhapsody
    default session (persistent) and kicks its background init.'''
    _, plugin, _ = _make_plugin()

    assert DEFAULT_SID not in plugin._sessions
    with patch.object(PluginRhapsody, '_init_session',
                      new_callable=AsyncMock) as init_mock:
        # The call itself 409s — init has not completed yet — but the
        # session must exist afterwards with its init task started.
        with pytest.raises(HTTPException) as exc_info:
            await plugin._forward(DEFAULT_SID, RhapsodySession.list_tasks)
        await asyncio.sleep(0)   # let the init task run

    assert exc_info.value.status_code == 409
    assert DEFAULT_SID in plugin._sessions
    assert plugin._records[DEFAULT_SID].lifetime == 'persistent'
    init_mock.assert_called_once_with(
        DEFAULT_SID, plugin._sessions[DEFAULT_SID])


def _default_request():
    request = MagicMock(spec=Request)
    request.json    = AsyncMock(return_value={"sid": DEFAULT_SID})
    request.headers = {}
    return request


@pytest.mark.asyncio
async def test_closing_default_answers_410_then_is_recreated():
    '''register('default') on a closing 'default' answers 410; after the
    close it is recreated through rhapsody's override, with its init.'''
    _, plugin, _ = _make_plugin()
    with patch.object(PluginRhapsody, '_init_session', new_callable=AsyncMock):
        await plugin.register_session(_default_request())
    old     = plugin._sessions[DEFAULT_SID]
    release = asyncio.Event()

    async def _held(request):
        await release.wait()

    req   = asyncio.ensure_future(plugin._accessing(_held)(
        MagicMock(path_params={'sid': DEFAULT_SID}, headers={})))
    await asyncio.sleep(0)
    close = asyncio.ensure_future(plugin._drop_session(DEFAULT_SID))
    await asyncio.sleep(0)
    with pytest.raises(HTTPException) as exc:
        await plugin.register_session(_default_request())
    assert exc.value.status_code == 410 and "closing" in exc.value.detail
    release.set()
    await req
    await close
    assert DEFAULT_SID not in plugin._sessions
    with patch.object(PluginRhapsody, '_init_session',
                      new_callable=AsyncMock) as init_mock:
        resp = await plugin.register_session(_default_request())
        await asyncio.sleep(0)
    new = plugin._sessions[DEFAULT_SID]
    assert resp['sid'] == DEFAULT_SID and new is not old
    init_mock.assert_called_once_with(DEFAULT_SID, new)


@pytest.mark.asyncio
async def test_no_default_recreated_during_shutdown():
    '''Routes stay live during shutdown: once 'default' was closed, a
    register or _forward on it answers 410 and starts no init.'''
    _, plugin, _ = _make_plugin()
    with patch.object(PluginRhapsody, '_init_session', new_callable=AsyncMock):
        await plugin.register_session(_default_request())
        other = MagicMock(spec=Request)
        other.json    = AsyncMock(return_value={})
        other.headers = {}
        sid  = (await plugin.register_session(other))['sid']
    hold = asyncio.Event()

    async def _slow_close():
        await hold.wait()

    plugin._sessions[sid].close = _slow_close       # keeps shutdown running
    down = asyncio.ensure_future(plugin.shutdown())
    for _ in range(1000):
        if DEFAULT_SID not in plugin._sessions:
            break
        await asyncio.sleep(0)
    assert DEFAULT_SID not in plugin._sessions and not down.done()
    with patch.object(PluginRhapsody, '_init_session',
                      new_callable=AsyncMock) as init_mock:
        with pytest.raises(HTTPException) as exc:
            await plugin.register_session(_default_request())
        assert exc.value.status_code == 410
        with pytest.raises(HTTPException) as exc:
            await plugin._forward(DEFAULT_SID, RhapsodySession.list_tasks)
        assert exc.value.status_code == 410
        await asyncio.sleep(0)
    init_mock.assert_not_called()
    assert DEFAULT_SID not in plugin._sessions
    hold.set()
    await down
    assert not plugin._sessions


def test_unregister_session():
    _, plugin, client = _make_plugin()
    sid = _register(client, plugin)

    # Ensure session.close can be awaited
    session = plugin._sessions[sid]
    session._rh_session = MagicMock()
    session._rh_session.close = AsyncMock()

    resp = client.post(f"{plugin.namespace}/unregister_session/{sid}")
    assert resp.status_code == 200
    assert sid not in plugin._sessions


def test_unregister_unknown_session():
    _, plugin, client = _make_plugin()

    with pytest.raises(HTTPException) as exc_info:
        # Use the internal handler directly for cleaner 404 detection
        asyncio.run(
            plugin.unregister_session(
                MagicMock(spec=Request, path_params={"sid": "bogus"})
            )
        )
    assert exc_info.value.status_code == 404


def test_list_sessions():
    _, plugin, client = _make_plugin()
    sid1 = _register(client, plugin)
    sid2 = _register(client, plugin)

    resp = client.get(f"{plugin.namespace}/list_sessions")
    assert resp.status_code == 200
    assert set(resp.json()['sessions']) == {sid1, sid2}


def test_version_endpoint():
    _, plugin, client = _make_plugin()

    resp = client.get(f"{plugin.namespace}/version")
    assert resp.status_code == 200
    assert resp.json()['version'] == '0.0.1'


# ---------------------------------------------------------------------------
# Submit tasks
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_submit_tasks():
    _, plugin, client = _make_plugin()
    sid = _register(client, plugin)

    # Wire up a mock rhapsody.Session on the session object
    session = plugin._sessions[sid]
    session._rh_session = MagicMock()
    session._rh_session.submit_tasks = AsyncMock()

    payload = {
        "tasks": [
            {"executable": "/bin/echo", "arguments": ["hello"],
             "uid": "task.000001"}
        ]
    }
    resp = client.post(f"{plugin.namespace}/submit/{sid}", json=payload)
    assert resp.status_code == 200
    data = resp.json()
    assert isinstance(data, list)
    assert data[0]['uid'] == 'task.000001'


# ---------------------------------------------------------------------------
# Wait tasks
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_wait_tasks():
    _, plugin, client = _make_plugin()
    sid = _register(client, plugin)

    session = plugin._sessions[sid]
    session._rh_session = MagicMock()
    session._rh_session.submit_tasks = AsyncMock()
    session._rh_session.wait_tasks = AsyncMock()

    # First submit
    payload = {
        "tasks": [
            {"executable": "/bin/echo", "arguments": ["hi"],
             "uid": "task.000002"}
        ]
    }
    client.post(f"{plugin.namespace}/submit/{sid}", json=payload)

    # Then wait
    wait_payload = {"uids": ["task.000002"]}
    resp = client.post(f"{plugin.namespace}/wait/{sid}", json=wait_payload)
    assert resp.status_code == 200


# ---------------------------------------------------------------------------
# Get task
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_get_task():
    _, plugin, client = _make_plugin()
    sid = _register(client, plugin)

    session = plugin._sessions[sid]
    session._rh_session = MagicMock()
    session._rh_session.submit_tasks = AsyncMock()

    payload = {
        "tasks": [
            {"executable": "/bin/echo", "arguments": ["yo"],
             "uid": "task.000003"}
        ]
    }
    client.post(f"{plugin.namespace}/submit/{sid}", json=payload)

    resp = client.get(f"{plugin.namespace}/task/{sid}/task.000003")
    assert resp.status_code == 200


def test_get_task_unknown():
    _, plugin, client = _make_plugin()
    sid = _register(client, plugin)

    # Mock session internals so it has a proper _rh_session
    session = plugin._sessions[sid]
    session._rh_session = MagicMock()

    resp = client.get(f"{plugin.namespace}/task/{sid}/no_such_task")
    assert resp.status_code == 404  # HTTPException re-raised with original status


# ---------------------------------------------------------------------------
# Cancel task
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_cancel_task():
    _, plugin, client = _make_plugin()
    sid = _register(client, plugin)

    session = plugin._sessions[sid]
    session._rh_session = MagicMock()
    session._rh_session.submit_tasks = AsyncMock()
    mock_backend = MagicMock()
    mock_backend.cancel_task = AsyncMock()
    session._rh_session.backends = {'dragon_v3': mock_backend}

    # submit first
    payload = {
        "tasks": [
            {"executable": "/bin/echo", "arguments": ["x"],
             "uid": "task.000004", "backend": "dragon_v3"}
        ]
    }
    client.post(f"{plugin.namespace}/submit/{sid}", json=payload)

    # cancel
    resp = client.post(f"{plugin.namespace}/cancel/{sid}/task.000004")
    assert resp.status_code == 200
    assert resp.json()['status'] == 'canceled'


# ---------------------------------------------------------------------------
# Phase 0 — passthrough verification
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_submit_with_backend_specific_kwargs():
    """task_backend_specific_kwargs must survive the plugin round-trip."""
    _, plugin, client = _make_plugin()
    sid = _register(client, plugin)

    session = plugin._sessions[sid]
    session._rh_session = MagicMock()
    session._rh_session.submit_tasks = AsyncMock()

    # Intercept from_dict calls to capture the raw dicts
    captured = []
    orig_from_dict = _mock_rh.BaseTask.from_dict
    _mock_rh.BaseTask.from_dict = lambda d: (captured.append(d), orig_from_dict(d))[1]

    kwargs = {"timeout": 30, "ranks": 4, "type": "mpi"}
    payload = {
        "tasks": [{
            "executable": "/bin/echo", "arguments": ["hi"],
            "uid": "task.kw001",
            "task_backend_specific_kwargs": kwargs,
        }]
    }
    resp = client.post(f"{plugin.namespace}/submit/{sid}", json=payload)
    assert resp.status_code == 200

    _mock_rh.BaseTask.from_dict = orig_from_dict
    assert len(captured) == 1
    assert captured[0]["task_backend_specific_kwargs"] == kwargs


@pytest.mark.asyncio
async def test_submit_with_per_task_backend():
    """Per-task 'backend' field must reach BaseTask.from_dict."""
    _, plugin, client = _make_plugin()
    sid = _register(client, plugin)

    session = plugin._sessions[sid]
    session._rh_session = MagicMock()
    session._rh_session.submit_tasks = AsyncMock()

    captured = []
    orig_from_dict = _mock_rh.BaseTask.from_dict
    _mock_rh.BaseTask.from_dict = lambda d: (captured.append(d), orig_from_dict(d))[1]

    payload = {
        "tasks": [{
            "executable": "/bin/echo", "arguments": [],
            "uid": "task.be001",
            "backend": "dragon_v3",
        }]
    }
    resp = client.post(f"{plugin.namespace}/submit/{sid}", json=payload)
    assert resp.status_code == 200

    _mock_rh.BaseTask.from_dict = orig_from_dict
    assert len(captured) == 1
    assert captured[0]["backend"] == "dragon_v3"


# ---------------------------------------------------------------------------
# Phase 1a — _sanitize_task hardening
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_sanitize_callable_function():
    """Callable in 'function' field must be stringified."""
    session = RhapsodySession("test.san1")
    session._rh_session = MagicMock()

    def my_func(x):
        return x + 1

    task = MagicMock()
    task.uid = "task.fn001"
    task.state = "DONE"
    task.to_dict = lambda: {"uid": "task.fn001", "state": "DONE",
                            "function": my_func}

    d = session._sanitize_task(task)
    assert isinstance(d["function"], str)
    assert "my_func" in d["function"]


@pytest.mark.asyncio
async def test_sanitize_non_serializable_return_value():
    """Non-JSON-serializable return_value must be cloudpickled, not str()'d."""
    session = RhapsodySession("test.san2")
    session._rh_session = MagicMock()

    class DragonRef:
        def __repr__(self):
            return "DataReference(0xdead)"

    task = MagicMock()
    task.uid = "task.rv001"
    task.state = "DONE"
    task.to_dict = lambda: {"uid": "task.rv001", "state": "DONE",
                            "return_value": DragonRef()}

    d = session._sanitize_task(task)
    assert d["_return_value_encoding"] == "cloudpickle"
    assert d["return_value"].startswith("cloudpickle::")
    json.dumps(d)                                    # still wire-safe


@pytest.mark.asyncio
async def test_sanitize_bytes_stdout():
    """bytes stdout/stderr must be decoded to str."""
    session = RhapsodySession("test.san3")
    session._rh_session = MagicMock()

    task = MagicMock()
    task.uid = "task.bs001"
    task.state = "DONE"
    task.to_dict = lambda: {"uid": "task.bs001", "state": "DONE",
                            "stdout": b"hello\n", "stderr": b"warn\n"}

    d = session._sanitize_task(task)
    assert d["stdout"] == "hello\n"
    assert d["stderr"] == "warn\n"


@pytest.mark.asyncio
async def test_sanitize_list_stdout():
    """list stdout/stderr (multi-rank) must be joined."""
    session = RhapsodySession("test.san4")
    session._rh_session = MagicMock()

    task = MagicMock()
    task.uid = "task.ls001"
    task.state = "DONE"
    task.to_dict = lambda: {"uid": "task.ls001", "state": "DONE",
                            "stdout": ["rank0 out", "rank1 out"],
                            "stderr": ["rank0 err"]}

    d = session._sanitize_task(task)
    assert d["stdout"] == "rank0 out\nrank1 out"
    assert d["stderr"] == "rank0 err"


def test_sanitize_list_of_bytes_stdout():
    """multi-rank bytes output is decoded, not joined as b'...' reprs."""
    session = RhapsodySession("test.san4b")
    session._rh_session = MagicMock()

    task = MagicMock()
    task.uid = "task.lb001"
    task.state = "DONE"
    task.to_dict = lambda: {"uid": "task.lb001", "state": "DONE",
                            "stdout": [b"rank0 out", b"rank1 \xff"]}

    d = session._sanitize_task(task)
    assert d["stdout"] == "rank0 out\nrank1 \ufffd"


@pytest.mark.asyncio
async def test_sanitize_preserves_normal_values():
    """Normal JSON-serializable values must pass through unchanged."""
    session = RhapsodySession("test.san5")
    session._rh_session = MagicMock()

    task = MagicMock()
    task.uid = "task.ok001"
    task.state = "DONE"
    task.to_dict = lambda: {"uid": "task.ok001", "state": "DONE",
                            "return_value": {"count": 42},
                            "stdout": "normal output",
                            "function": None}

    d = session._sanitize_task(task)
    assert d["return_value"] == {"count": 42}
    assert d["stdout"] == "normal output"
    assert d["function"] is None
    assert "_return_value_encoding" not in d       # unchanged wire form


# ---------------------------------------------------------------------------
# Return-value fidelity — encode (endpoint) / decode (client) round trip
# ---------------------------------------------------------------------------

def _done_task(uid, return_value):
    """Build a completed task whose to_dict() carries *return_value*."""
    task = MagicMock()
    task.uid = uid
    task.state = "DONE"
    task.to_dict = lambda: {"uid": uid, "state": "DONE",
                            "return_value": return_value}
    return task


@pytest.mark.asyncio
async def test_return_value_roundtrip_numpy():
    """A numpy result survives encode -> notification -> client decode."""
    np = pytest.importorskip("numpy")

    session = RhapsodySession("test.rv.np")
    session._rh_session = MagicMock()

    arr = np.arange(6, dtype=np.float64).reshape(2, 3)
    payload = session._notification_payload(_done_task("task.np001", arr))

    # what actually goes on the wire
    json.dumps(payload)
    assert payload["_return_value_encoding"] == "cloudpickle"

    client = _make_rhapsody_client()
    client._on_task_done(None, None, "task_status", payload)

    got = client._completed["task.np001"]["return_value"]
    assert isinstance(got, np.ndarray)
    assert np.array_equal(got, arr)
    assert "_return_value_encoding" not in client._completed["task.np001"]


@pytest.mark.asyncio
async def test_return_value_roundtrip_custom_class():
    """A rich Python object comes back as the object, not as its str()."""

    class Weights:
        def __init__(self, layers):
            self.layers = layers

        def __repr__(self):
            return "<Weights>"

    session = RhapsodySession("test.rv.obj")
    session._rh_session = MagicMock()

    payload = session._notification_payload(
        _done_task("task.obj001", Weights([1, 2, 3])))

    client = _make_rhapsody_client()
    client._on_task_done(None, None, "task_status_batch",
                         {"tasks": [payload]})

    got = client._completed["task.obj001"]["return_value"]
    assert got.layers == [1, 2, 3]


@pytest.mark.asyncio
async def test_return_value_bytes_stay_base64():
    """bytes results keep the established plain-base64 convention."""
    session = RhapsodySession("test.rv.bytes")
    session._rh_session = MagicMock()

    payload = session._notification_payload(
        _done_task("task.by001", b"\x00\xff"))
    assert payload["_return_value_encoding"] == "base64"
    assert not payload["return_value"].startswith("cloudpickle::")

    client = _make_rhapsody_client()
    client._on_task_done(None, None, "task_status", payload)
    assert client._completed["task.by001"]["return_value"] == b"\x00\xff"


@pytest.mark.asyncio
async def test_return_value_json_safe_not_encoded():
    """JSON-safe results are passed through verbatim (backward compatible)."""
    session = RhapsodySession("test.rv.json")
    session._rh_session = MagicMock()

    payload = session._notification_payload(
        _done_task("task.js001", {"loss": 0.5, "epochs": [1, 2]}))
    assert payload["return_value"] == {"loss": 0.5, "epochs": [1, 2]}
    assert "_return_value_encoding" not in payload

    client = _make_rhapsody_client()
    client._on_task_done(None, None, "task_status", payload)
    assert client._completed["task.js001"]["return_value"] == {
        "loss": 0.5, "epochs": [1, 2]}


@pytest.mark.asyncio
async def test_return_value_oversized_reports_error(caplog):
    """An oversized result errors loudly instead of being truncated."""
    session = RhapsodySession("test.rv.big")
    session._rh_session = MagicMock()
    session._return_value_limit = 64

    with caplog.at_level('ERROR'):
        payload = session._notification_payload(
            _done_task("task.big001", set(range(1000))))

    assert payload["return_value"] is None
    assert "_return_value_encoding" not in payload
    assert "too large" in payload["error"]
    assert "too large" in caplog.text
    # a dropped result fails the task: DONE would read as a successful None
    assert payload["state"] == "FAILED"
    assert "too large" in payload["exception"]


@pytest.mark.asyncio
async def test_json_safe_return_value_oversized_reports_error(caplog):
    """A JSON-safe result is size-checked too — a huge plain list would
    otherwise overrun the frame exactly like a huge pickle."""
    session = RhapsodySession("test.rv.bigjson")
    session._rh_session = MagicMock()
    session._return_value_limit = 64

    with caplog.at_level('ERROR'):
        payload = session._notification_payload(
            _done_task("task.big002", list(range(1000))))

    assert payload["return_value"] is None
    assert "_return_value_encoding" not in payload
    assert "too large" in payload["error"]
    assert "too large" in caplog.text
    assert payload["state"] == "FAILED"
    assert "too large" in payload["exception"]


def _output_task(uid, stdout, stderr):
    task = MagicMock()
    task.uid = uid
    task.state = "DONE"
    task.to_dict = lambda: {"uid": uid, "state": "DONE", "exit_code": 0,
                            "stdout": stdout, "stderr": stderr}
    return task


def test_notification_carries_output_to_sse_wait():
    """stdout/stderr reach the terminal notification, so the client's SSE
    wait path returns them like the poll path and ``get_task`` do."""
    session = RhapsodySession("test.out")
    session._rh_session = MagicMock()

    payload = session._notification_payload(
        _output_task("task.out001", b"hello\n", ["r0 err", "r1 err"]))
    assert payload["stdout"] == "hello\n"
    assert payload["stderr"] == "r0 err\nr1 err"

    client = _make_rhapsody_client()
    client._on_task_done(None, None, "task_status", payload)
    assert client._completed["task.out001"]["stdout"] == "hello\n"
    assert client._completed["task.out001"]["stderr"] == "r0 err\nr1 err"


def test_notification_output_is_valid_utf8():
    """A lone surrogate (e.g. surrogateescape-decoded output) must not
    reach the frame: msgpack refuses it and the whole batch is lost."""
    import msgpack
    session = RhapsodySession("test.out.sur")
    session._rh_session = MagicMock()

    payload = session._notification_payload(
        _output_task("task.sur", "ok \udcff", "\udcfe" * 2000))
    msgpack.packb(payload)
    assert payload["stdout"] == "ok ?"
    assert "stdout_truncated" not in payload

    # any string field, not only the output streams
    task = MagicMock()
    task.uid = "task.sur2"
    task.state = "FAILED"
    task.to_dict = lambda: {"uid": "task.sur2", "state": "FAILED",
                            "exception": "no such file b\udcff.dat",
                            "error": "\udcfe"}
    payload = session._notification_payload(task)
    msgpack.packb(payload)
    assert payload["exception"] == "no such file b?.dat"


def test_payload_size_counts_utf8_bytes():
    """Multi-byte output must count in bytes, else frame splitting packs a
    batch several times past the frame cap."""
    from radical.orbit.plugin_rhapsody import _payload_size
    assert _payload_size({"stdout": "\u4e2d" * 100}) \
        >= _payload_size({"stdout": "x" * 300})


def test_notification_output_keeps_tail_under_limit():
    """A stream over the limit keeps its tail behind a marker that names
    the dropped size; the result stays within the limit in UTF-8 bytes."""
    session = RhapsodySession("test.out.big")
    session._rh_session = MagicMock()
    session._output_notify_limit = 256

    out = "x" * 1000 + "THE END"
    err = "\u00e4" * 1000                     # 2 bytes each: cut mid-char
    payload = session._notification_payload(
        _output_task("task.out002", out, err))

    assert payload["stdout"].startswith("[... ")
    assert payload["stdout"].endswith("THE END")
    dropped = len(out) - (256 - 128)
    assert f"{dropped} characters truncated" in payload["stdout"]
    for key in ("stdout", "stderr"):
        assert len(payload[key].encode("utf-8")) <= 256
        assert payload[f"{key}_truncated"] is True

    # the cut lands on a character boundary and the count is exact
    err_tail = payload["stderr"].split("...]\n", 1)[1]
    assert set(err_tail) == {"\u00e4"}
    assert (f"{1000 - len(err_tail)} characters truncated"
            in payload["stderr"])

    # a stream that fits carries no flag
    small = session._notification_payload(_output_task("t.s", "ok", ""))
    assert small["stdout"] == "ok"
    assert "stdout_truncated" not in small

    # a limit too small for the marker yields the bare tail
    session._output_notify_limit = 16
    tiny = session._notification_payload(_output_task("t.t", out, ""))
    assert tiny["stdout"] == out[-16:]
    assert tiny["stdout_truncated"] is True

    # a zero limit drops the stream without encoding it
    session._output_notify_limit = 0
    zero = session._notification_payload(_output_task("t.z", out, ""))
    assert zero["stdout"] == ""
    assert zero["stdout_truncated"] is True
    assert "stderr_truncated" not in zero

    # get_task's view stays complete
    assert session._sanitize_task(
        _output_task("task.out002", out, err))["stdout"] == out


@pytest.mark.asyncio
async def test_literal_cloudpickle_string_return_untouched():
    """A result that *is* the string 'cloudpickle::x' is JSON-safe: it gets
    no marker, and the client must not mistake it for an encoded blob."""
    session = RhapsodySession("test.rv.lit")
    session._rh_session = MagicMock()

    payload = session._notification_payload(
        _done_task("task.lit001", "cloudpickle::x"))
    assert payload["return_value"] == "cloudpickle::x"
    assert "_return_value_encoding" not in payload

    client = _make_rhapsody_client()
    client._on_task_done(None, None, "task_status", payload)
    assert client._completed["task.lit001"]["return_value"] \
        == "cloudpickle::x"


def test_get_task_and_list_tasks_return_wire_form():
    """get_task()/list_tasks() must NOT decode.

    Their dicts are proxied verbatim as JSON (see
    ``plugin_task_dispatcher._route_get_task``), so a decoded object would
    break the proxy.  Pinned so the asymmetry with wait_tasks() is not
    'fixed' by accident.
    """
    wire = {"uid": "t.wire", "state": "DONE",
            "return_value": "cloudpickle::QUFB",
            "_return_value_encoding": "cloudpickle"}

    client = _make_rhapsody_client(dict(wire))
    assert client.get_task("t.wire") == wire

    client = _make_rhapsody_client({"tasks": [dict(wire)]})
    got = client.list_tasks()
    assert got["tasks"][0] == wire
    json.dumps(got)                                  # still proxyable


def test_notification_callbacks_fire_in_registration_order():
    """Cross-repo contract behind the client-side decode.

    rhapsody's ``OrbitExecutionBackend`` registers its own ``task_status``
    callback *after* ``RhapsodyClient._on_task_done`` and reads the very
    same dict object, relying on the decode having already happened.  That
    only holds because the runtime hands one payload to every callback and
    runs them in registration order on a single dispatcher thread.
    """
    import threading as _threading

    from radical.orbit import protocol
    from radical.orbit.runtime import EndpointRuntime

    # A bare registry — no transport, no dispatcher thread needed.
    rt = EndpointRuntime.__new__(EndpointRuntime)
    rt._callbacks = {}
    rt._cb_lock   = _threading.Lock()
    rt._broker_routes   = False
    rt._wire_count     = Counter()
    rt._held           = Counter()
    rt._subs_live      = True
    rt._conn_gen       = 0
    rt._name      = 'test-consumer'
    rt._emit      = MagicMock()

    queued: list = []
    rt._cb = MagicMock()
    rt._cb.submit = lambda fn, *args: queued.append((fn, args))

    order: list = []
    seen:  list = []

    def _client_cb(endpoint, plugin, topic, data):        # RhapsodyClient
        order.append('client')
        data['return_value'] = 'decoded'

    def _backend_cb(endpoint, plugin, topic, data):       # rhapsody backend
        order.append('backend')
        seen.append(data['return_value'])

    for cb in (_client_cb, _backend_cb):
        rt.register_callback(endpoint_id='ep', plugin_name='rhapsody',
                             topic='task_status', callback=cb)

    rt._on_event(protocol.Event(src='ep', plugin='rhapsody',
                                topic='task_status',
                                data={'uid': 't.1',
                                      'return_value': 'wire'}))

    # single-threaded FIFO dispatcher — run the queue in submission order
    for fn, args in queued:
        fn(*args)

    assert order == ['client', 'backend']
    assert seen  == ['decoded']      # same dict object reached the backend


@pytest.mark.asyncio
async def test_return_value_unpicklable_falls_back_to_str():
    """An unpicklable result degrades to str() rather than losing the task."""
    import threading as _threading

    session = RhapsodySession("test.rv.nopickle")
    session._rh_session = MagicMock()

    payload = session._notification_payload(
        _done_task("task.np002", _threading.Lock()))

    assert isinstance(payload["return_value"], str)
    assert "_return_value_encoding" not in payload


def test_decode_return_value_undecodable_keeps_wire_form(caplog):
    """A result the client cannot decode is kept, not raised on."""
    t = {"uid": "task.bad", "state": "DONE",
         "return_value": "cloudpickle::not-base64!!",
         "_return_value_encoding": "cloudpickle"}

    with caplog.at_level('WARNING'):
        RhapsodyClient._decode_return_value(t)

    assert t["return_value"] == "cloudpickle::not-base64!!"
    assert t["_return_value_encoding"] == "cloudpickle"
    assert "cannot decode" in caplog.text


def test_wait_tasks_poll_decodes_return_value():
    """The no-SSE poll fallback decodes exactly like the SSE path."""
    np = pytest.importorskip("numpy")

    session = RhapsodySession("test.rv.poll")
    session._rh_session = MagicMock()

    arr  = np.array([1, 2, 3])
    wire = session._sanitize_task(_done_task("t.poll", arr))

    client = _make_rhapsody_client([wire])
    client._submitted.add("t.poll")
    result = client.wait_tasks(["t.poll"])

    assert np.array_equal(result[0]["return_value"], arr)


# ---------------------------------------------------------------------------
# Phase 2 — function task serialization
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_function_task_cloudpickle_roundtrip():
    """cloudpickle-encoded function must be deserialized before from_dict."""
    import cloudpickle
    import base64

    _, plugin, client = _make_plugin()
    sid = _register(client, plugin)

    session = plugin._sessions[sid]
    session._rh_session = MagicMock()
    session._rh_session.submit_tasks = AsyncMock()

    # Simulate what the Endpoint backend (endpoint.py) would do
    def adder(a, b):
        return a + b

    fn_pickled = 'cloudpickle::' + base64.b64encode(
        cloudpickle.dumps(adder)).decode('ascii')
    args_pickled = 'cloudpickle::' + base64.b64encode(
        cloudpickle.dumps((3, 4))).decode('ascii')

    captured = []
    orig_from_dict = _mock_rh.BaseTask.from_dict
    _mock_rh.BaseTask.from_dict = lambda d: (captured.append(d),
                                              orig_from_dict(d))[1]

    payload = {
        "tasks": [{
            "uid": "task.cp001",
            "function": fn_pickled,
            "args": args_pickled,
            "_pickled_fields": ["function", "args"],
        }]
    }
    resp = client.post(f"{plugin.namespace}/submit/{sid}", json=payload)
    assert resp.status_code == 200

    _mock_rh.BaseTask.from_dict = orig_from_dict
    assert len(captured) == 1
    td = captured[0]
    assert callable(td["function"])
    assert td["function"](3, 4) == 7
    assert td["args"] == (3, 4)
    assert "_pickled_fields" not in td


def test_serialize_task_pickles_unsafe_metadata():
    """A callable nested in ``metadata`` (e.g. asyncflow dependency
    descriptors) must be cloudpickled so the msgpack submit payload stays
    packable; JSON-safe metadata must pass through untouched."""
    import base64
    import cloudpickle
    import msgpack

    from radical.orbit.plugin_rhapsody import RhapsodyClient

    def dep_fn():
        return 42

    td = {
        "uid": "task.md001",
        "function": dep_fn,
        "metadata": {"dependencies": [{"args": (), "function": dep_fn}]},
    }
    RhapsodyClient._serialize_task(td)

    assert set(td["_pickled_fields"]) == {"function", "metadata"}
    assert td["metadata"].startswith("cloudpickle::")
    msgpack.packb({"tasks": [td]}, use_bin_type=True)   # must not raise

    # the endpoint-side decode restores the original structure
    meta = cloudpickle.loads(
        base64.b64decode(td["metadata"][len("cloudpickle::"):]))
    assert meta["dependencies"][0]["function"]() == 42

    # JSON-safe metadata is left alone
    td2 = {"uid": "task.md002", "executable": "/bin/true",
           "metadata": {"note": "plain", "n": 3}}
    RhapsodyClient._serialize_task(td2)
    assert td2["metadata"] == {"note": "plain", "n": 3}
    assert "_pickled_fields" not in td2


@pytest.mark.asyncio
async def test_function_task_import_path():
    """Import-path string 'module:func' must be resolved to a callable."""
    _, plugin, client = _make_plugin()
    sid = _register(client, plugin)

    session = plugin._sessions[sid]
    session._rh_session = MagicMock()
    session._rh_session.submit_tasks = AsyncMock()

    captured = []
    orig_from_dict = _mock_rh.BaseTask.from_dict
    _mock_rh.BaseTask.from_dict = lambda d: (captured.append(d),
                                              orig_from_dict(d))[1]

    payload = {
        "tasks": [{
            "uid": "task.ip001",
            "function": "os.path:join",
            "args": ["/tmp", "test"],
        }]
    }
    resp = client.post(f"{plugin.namespace}/submit/{sid}", json=payload)
    assert resp.status_code == 200

    _mock_rh.BaseTask.from_dict = orig_from_dict
    assert len(captured) == 1
    td = captured[0]
    import os.path
    assert td["function"] is os.path.join


@pytest.mark.asyncio
async def test_function_task_pickled_disabled():
    """Pickled tasks must be rejected when allow_pickled_tasks=False."""
    import cloudpickle
    import base64

    _, plugin, client = _make_plugin()
    sid = _register(client, plugin)

    session = plugin._sessions[sid]
    session._rh_session = MagicMock()
    session._rh_session.submit_tasks = AsyncMock()
    session.allow_pickled_tasks = False

    fn_pickled = 'cloudpickle::' + base64.b64encode(
        cloudpickle.dumps(lambda x: x)).decode('ascii')

    payload = {
        "tasks": [{
            "uid": "task.dis001",
            "function": fn_pickled,
            "_pickled_fields": ["function"],
        }]
    }
    resp = client.post(f"{plugin.namespace}/submit/{sid}", json=payload)
    assert resp.status_code == 400


@pytest.mark.asyncio
async def test_function_task_bad_import_path():
    """Invalid import path must return 400."""
    _, plugin, client = _make_plugin()
    sid = _register(client, plugin)

    session = plugin._sessions[sid]
    session._rh_session = MagicMock()
    session._rh_session.submit_tasks = AsyncMock()

    payload = {
        "tasks": [{
            "uid": "task.bad001",
            "function": "no_such_module:no_func",
        }]
    }
    resp = client.post(f"{plugin.namespace}/submit/{sid}", json=payload)
    assert resp.status_code == 400


# ---------------------------------------------------------------------------
# RhapsodySession direct tests
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_session_close():
    session = RhapsodySession("test.001")
    mock_rh_session = MagicMock()
    mock_rh_session.close = AsyncMock()
    session._rh_session = mock_rh_session
    session._telemetry = MagicMock()
    session._telemetry.summary.return_value = {"telemetry": "ok"}

    expected = json.dumps(session._telemetry.summary.return_value, indent=4)

    with patch('radical.orbit.plugin_rhapsody.log') as mock_log:
        result = await session.close()

    assert result == {}
    assert session._active is False
    assert session._telemetry is None
    mock_rh_session.close.assert_called_once()
    mock_log.info.assert_called_once_with(expected)


@pytest.mark.asyncio
async def test_session_close_cleans_up_when_rh_close_raises():
    '''If rhapsody's own close() raises, the session state is still
    cleared and the base-class close still runs; the error propagates.'''
    session = RhapsodySession("test.003")
    mock_rh_session = MagicMock()
    mock_rh_session.close = AsyncMock(side_effect=RuntimeError("stop"))
    session._rh_session = mock_rh_session
    session._tasks = {'t1': {}}

    with pytest.raises(RuntimeError, match="stop"):
        await session.close()

    assert session._rh_session is None
    assert session._tasks == {}
    assert session._active is False


@pytest.mark.asyncio
async def test_session_close_resets_tasks_without_rh_session():
    '''close() clears the task table even when no rhapsody session
    was ever built.'''
    session = RhapsodySession("test.close_no_rh")
    session._tasks = {'t1': {}}

    assert await session.close() == {}
    assert session._tasks == {}


@pytest.mark.parametrize('failed_start, warned', [(True, False),
                                                  (False, True)])
@pytest.mark.asyncio
async def test_unwind_telemetry_stops_and_detaches(orbit_caplog,
                                                   failed_start, warned):
    '''The manager is stopped best effort (a failing stop is tolerated)
    and detached.  The stop failure is a warning on a normal close and
    expected (debug only) after a failed start.'''
    session = RhapsodySession("test.unwind")
    tm = MagicMock()
    tm.stop = AsyncMock(side_effect=TypeError("stop broke"))
    rh_session = MagicMock()
    rh_session._telemetry = tm
    rh_session._state_manager._telemetry_observer = tm._on_task_state_change

    await session._unwind_telemetry(rh_session, failed_start=failed_start)

    tm.stop.assert_awaited_once()
    assert rh_session._telemetry is None
    assert rh_session._state_manager._telemetry_observer is None
    assert any('telemetry stop failed' in r.getMessage()
               for r in orbit_caplog.records) is warned


@pytest.mark.asyncio
async def test_session_close_survives_telemetry_failure():
    '''A failing telemetry summary must not block the rhapsody teardown.'''
    session = RhapsodySession("test.telem_summary_fails")
    mock_rh_session = MagicMock()
    mock_rh_session.close = AsyncMock()
    mock_rh_session._telemetry = None       # nothing for the unwind to stop
    session._rh_session = mock_rh_session
    telemetry = MagicMock()
    telemetry.summary.side_effect = RuntimeError("otel broke")
    session._telemetry = telemetry

    # patched logger: isEnabledFor(INFO) is truthy, so summary() runs
    with patch('radical.orbit.plugin_rhapsody.log') as mock_log:
        result = await session.close()

    telemetry.summary.assert_called_once()
    mock_log.warning.assert_called_once()
    assert result == {}
    assert session._telemetry is None
    assert session._rh_session is None
    mock_rh_session.close.assert_awaited_once()


# ---------------------------------------------------------------------------
# RhapsodyClient — HTTP wrapper tests (Tier 2)
# ---------------------------------------------------------------------------

def _make_rhapsody_client(json_resp=None, status_code=200):
    """Return a RhapsodyClient backed by a mock httpx.Client."""
    if json_resp is None:
        json_resp = {}
    mock_resp = MagicMock()
    mock_resp.is_error = (status_code >= 400)
    mock_resp.status_code = status_code
    mock_resp.json = MagicMock(return_value=json_resp)
    mock_http = MagicMock()
    mock_http.get = MagicMock(return_value=mock_resp)
    mock_http.post = MagicMock(return_value=mock_resp)
    client = RhapsodyClient(mock_http, "/rhapsody")
    client._sid = "sid-rh"
    return client


def test_rhapsody_client_submit_tasks():
    tasks = [{"executable": "/bin/echo", "arguments": ["hi"]}]
    client = _make_rhapsody_client([{"uid": "t.001", "state": "SUBMITTED"}])
    result = client.submit_tasks(tasks)
    assert isinstance(result, list)
    mock_call = client._http.post.call_args
    # Payload may be msgpack (data=) or JSON (json=) depending on availability
    if "json" in mock_call[1]:
        assert "tasks" in mock_call[1]["json"]
    else:
        import msgpack
        payload = msgpack.unpackb(mock_call[1]["data"], raw=False)
        assert "tasks" in payload


def test_rhapsody_client_wait_tasks():
    client = _make_rhapsody_client([{"uid": "t.001", "state": "DONE"}])
    client._submitted.add("t.001")
    result = client.wait_tasks(["t.001"])
    assert isinstance(result, list)
    mock_call = client._http.post.call_args
    assert "uids" in mock_call[1]["json"]
    assert "timeout" not in mock_call[1]["json"]


def test_rhapsody_client_wait_tasks_with_timeout():
    client = _make_rhapsody_client([{"uid": "t.001", "state": "DONE"}])
    client._submitted.add("t.001")
    client.wait_tasks(["t.001"], timeout=30.0)
    mock_call = client._http.post.call_args
    assert mock_call[1]["json"].get("timeout") == 30.0


def test_rhapsody_client_wait_tasks_accepts_task_objects():
    """wait_tasks() accepts task objects/dicts, not just UID strings."""
    client = _make_rhapsody_client([{"uid": "t.001", "state": "DONE"}])
    client._submitted.add("t.001")
    result = client.wait_tasks([{"uid": "t.001"}])     # task dict, not str
    assert isinstance(result, list)
    assert client._http.post.call_args[1]["json"]["uids"] == ["t.001"]


def test_rhapsody_client_wait_tasks_unknown_uid_raises():
    """Waiting on a UID never submitted fails fast instead of hanging."""
    client = _make_rhapsody_client([])
    with pytest.raises(ValueError, match="unknown task UID"):
        client.wait_tasks(["t.never"])


def test_rhapsody_client_wait_tasks_bad_type_raises():
    """A non-UID, non-task argument raises TypeError instead of hanging."""
    client = _make_rhapsody_client([])
    with pytest.raises(TypeError, match="task UID"):
        client.wait_tasks([12345])


def test_rhapsody_client_cancel_task():
    client = _make_rhapsody_client({"uid": "t.001", "state": "CANCELED"})
    result = client.cancel_task("t.001")
    client._http.post.assert_called_once()
    assert "cancel" in client._http.post.call_args[0][0]


def test_rhapsody_client_list_tasks():
    client = _make_rhapsody_client({"tasks": []})
    result = client.list_tasks()
    assert "tasks" in result
    client._http.get.assert_called_once()


def test_rhapsody_client_get_task():
    task = {"uid": "t.001", "state": "DONE", "stdout": "hi\n"}
    client = _make_rhapsody_client(task)
    result = client.get_task("t.001")
    assert result["uid"] == "t.001"
    client._http.get.assert_called_once()


def test_rhapsody_client_cancel_all_tasks():
    client = _make_rhapsody_client({"canceled": 3})
    result = client.cancel_all_tasks()
    assert result["canceled"] == 3
    client._http.post.assert_called_once()


def test_rhapsody_client_no_session_raises():
    """All session-requiring methods must raise if no session is active."""
    mock_http = MagicMock()
    client = RhapsodyClient(mock_http, "/rhapsody")
    # sid is None by default

    with pytest.raises(RuntimeError, match="session"):
        client.submit_tasks([])

    with pytest.raises(RuntimeError, match="session"):
        client.wait_tasks(["t.001"])

    with pytest.raises(RuntimeError, match="session"):
        client.cancel_task("t.001")

    with pytest.raises(RuntimeError, match="session"):
        client.cancel_all_tasks()


# ---------------------------------------------------------------------------
# Phase 4 — cancel_all_tasks
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_cancel_all_tasks():
    """cancel_all_tasks must cancel non-terminal tasks and return count."""
    _, plugin, client = _make_plugin()
    sid = _register(client, plugin)

    session = plugin._sessions[sid]
    session._rh_session = MagicMock()
    session._rh_session.submit_tasks = AsyncMock()
    mock_backend = MagicMock()
    mock_backend.cancel_task = AsyncMock()
    session._rh_session.backends = {'concurrent': mock_backend}

    # Submit 3 tasks
    payload = {
        "tasks": [
            {"executable": "/bin/echo", "uid": f"task.ca{i:03d}",
             "backend": "concurrent"}
            for i in range(3)
        ]
    }
    client.post(f"{plugin.namespace}/submit/{sid}", json=payload)

    # Mark one as DONE so it should be skipped
    session._tasks["task.ca001"].state = "DONE"

    resp = client.post(f"{plugin.namespace}/cancel_all/{sid}")
    assert resp.status_code == 200
    data = resp.json()
    assert data["canceled"] == 2


@pytest.mark.asyncio
async def test_cancel_all_skips_terminal():
    """cancel_all_tasks with all tasks terminal should cancel 0."""
    _, plugin, client = _make_plugin()
    sid = _register(client, plugin)

    session = plugin._sessions[sid]
    session._rh_session = MagicMock()
    session._rh_session.submit_tasks = AsyncMock()
    session._rh_session.backends = {}

    payload = {
        "tasks": [{"executable": "/bin/true", "uid": "task.term001"}]
    }
    client.post(f"{plugin.namespace}/submit/{sid}", json=payload)
    session._tasks["task.term001"].state = "DONE"

    resp = client.post(f"{plugin.namespace}/cancel_all/{sid}")
    assert resp.status_code == 200
    assert resp.json()["canceled"] == 0


# ---------------------------------------------------------------------------
# Regression: RhapsodySession.initialize survives older rhapsody libs that
# don't expose `Session.start_telemetry`, and installs without the
# rhapsody `[telemetry]` extra.
# ---------------------------------------------------------------------------
#
# Bug surfaced during the local e2e smoke (memory/project_broker_dispatcher.md):
# the rhapsody plugin called `self._rh_session.start_telemetry(...)`
# unconditionally; older rhapsody installs raise AttributeError.  Fix
# guards the call with `getattr(session, 'start_telemetry', None)`.

@pytest.mark.parametrize('has_method, otel', [
    (False, True),     # older rhapsody: no Session.start_telemetry
    (True,  False),    # [telemetry] extra (opentelemetry-sdk) missing
])
@pytest.mark.asyncio
async def test_initialize_without_telemetry(monkeypatch, has_method, otel):
    '''Session init must succeed without telemetry: when the rhapsody
    Session has no ``start_telemetry`` method, or when the ``[telemetry]``
    extra is missing (then ``start_telemetry`` must not even be called:
    rhapsody 0.4 wires a half-built manager in before it fails).'''
    from radical.orbit import plugin_rhapsody as prh

    fake_backend = MagicMock(spec=[])  # no __await__, no register_callback
    fake_session = MagicMock(spec=['start_telemetry'] if has_method else [])
    if has_method:
        fake_session.start_telemetry = AsyncMock()

    monkeypatch.setattr(prh.rh, 'get_backend',
                        MagicMock(return_value=fake_backend))
    monkeypatch.setattr(prh.rh, 'Session',
                        MagicMock(return_value=fake_session))
    monkeypatch.setattr(prh, '_telemetry_available', lambda: otel)

    sess = RhapsodySession('sess.no_telem', backend_names=['fake'])
    # _REAL_INITIALIZE was captured at import time, before the autouse
    # stub fixture replaced RhapsodySession.initialize.  Bind it
    # manually to bypass the per-test stub.
    await _REAL_INITIALIZE(sess)

    if has_method:
        fake_session.start_telemetry.assert_not_awaited()
    assert sess._telemetry is None
    assert sess._rh_session is fake_session
    assert sess._init_error is None
    assert sess._init_ready.is_set()


@pytest.fixture
def orbit_caplog(caplog):
    '''``caplog`` capturing WARNING+ from the ``radical.orbit`` logger,
    which may have propagate=False (see test_plugin_psij.py).'''
    import logging as _logging
    re_log = _logging.getLogger('radical.orbit')
    re_log.addHandler(caplog.handler)
    caplog.set_level(_logging.WARNING, logger='radical.orbit')
    yield caplog
    re_log.removeHandler(caplog.handler)


@pytest.fixture
def _fresh_telemetry_switch():
    '''Clear the per-process telemetry switch cache around a test.'''
    from radical.orbit import plugin_rhapsody as prh
    prh._resolve_telemetry.cache_clear()
    yield prh
    prh._resolve_telemetry.cache_clear()


@pytest.mark.parametrize('env, on', [
    (None, True), ('1', True), ('on', True), ('YES', True),
    ('0', False), ('off', False), ('False', False), ('no', False),
])
def test_telemetry_switch(monkeypatch, _fresh_telemetry_switch, env, on):
    '''``$RADICAL_ORBIT_RHAPSODY_TELEMETRY`` switches telemetry off;
    unset keeps it on.'''
    prh = _fresh_telemetry_switch
    if env is None:
        monkeypatch.delenv(prh.ENV_TELEMETRY, raising=False)
    else:
        monkeypatch.setenv(prh.ENV_TELEMETRY, env)

    assert prh._resolve_telemetry() is on


def test_telemetry_switch_invalid_warns_once(monkeypatch, orbit_caplog,
                                             _fresh_telemetry_switch):
    '''An unrecognised switch value warns once and keeps telemetry on.'''
    prh = _fresh_telemetry_switch

    monkeypatch.setenv(prh.ENV_TELEMETRY, 'maybe')
    assert prh._resolve_telemetry() is True
    assert prh._resolve_telemetry() is True
    # count distinct records: with propagation on, caplog sees each twice
    assert len({id(r) for r in orbit_caplog.records
                if prh.ENV_TELEMETRY in r.getMessage()}) == 1


@pytest.mark.asyncio
async def test_initialize_telemetry_switched_off(monkeypatch):
    '''A session with telemetry switched off never starts it.'''
    from radical.orbit import plugin_rhapsody as prh

    fake_session = MagicMock(spec=['start_telemetry'])
    fake_session.start_telemetry = AsyncMock()
    monkeypatch.setattr(prh.rh, 'get_backend',
                        MagicMock(return_value=MagicMock(spec=[])))
    monkeypatch.setattr(prh.rh, 'Session',
                        MagicMock(return_value=fake_session))
    monkeypatch.setattr(prh, '_telemetry_available', lambda: True)
    monkeypatch.setattr(prh, '_resolve_telemetry', lambda: False)

    sess = RhapsodySession('sess.telem_off', backend_names=['fake'])
    await _REAL_INITIALIZE(sess)

    fake_session.start_telemetry.assert_not_awaited()
    assert sess._telemetry is None
    assert sess._init_error is None


@pytest.mark.asyncio
async def test_initialize_telemetry_start_failure(monkeypatch, orbit_caplog):
    '''A telemetry start failure (e.g. an unwritable checkpoint dir)
    disables telemetry instead of failing the session.'''
    from radical.orbit import plugin_rhapsody as prh

    fake_session = MagicMock(spec=['start_telemetry'])
    fake_session.start_telemetry = AsyncMock(
        side_effect=PermissionError("telemetry-output"))
    monkeypatch.setattr(prh.rh, 'get_backend',
                        MagicMock(return_value=MagicMock(spec=[])))
    monkeypatch.setattr(prh.rh, 'Session',
                        MagicMock(return_value=fake_session))
    monkeypatch.setattr(prh, '_telemetry_available', lambda: True)
    monkeypatch.setattr(prh, '_resolve_telemetry', lambda: True)

    sess = RhapsodySession('sess.telem_fail', backend_names=['fake'])
    await _REAL_INITIALIZE(sess)

    assert any('telemetry start failed' in r.getMessage()
               for r in orbit_caplog.records)
    fake_session.start_telemetry.assert_awaited_once()
    assert sess._telemetry is None
    assert sess._init_error is None
    assert sess._init_ready.is_set()


@pytest.mark.asyncio
async def test_initialize_cancelled_during_telemetry_start(monkeypatch):
    '''A cancel while start_telemetry() is pending unwinds the manager,
    unblocks init waiters and re-raises the cancellation.'''
    from radical.orbit import plugin_rhapsody as prh

    in_start = asyncio.Event()

    async def _hang(**kwargs):
        in_start.set()
        await asyncio.Event().wait()

    fake_session = MagicMock(spec=['start_telemetry'])
    fake_session.start_telemetry = AsyncMock(side_effect=_hang)
    monkeypatch.setattr(prh.rh, 'get_backend',
                        MagicMock(return_value=MagicMock(spec=[])))
    monkeypatch.setattr(prh.rh, 'Session',
                        MagicMock(return_value=fake_session))
    monkeypatch.setattr(prh, '_telemetry_available', lambda: True)
    monkeypatch.setattr(prh, '_resolve_telemetry', lambda: True)

    sess = RhapsodySession('sess.telem_cancel', backend_names=['fake'])
    sess._unwind_telemetry = AsyncMock()
    init = asyncio.ensure_future(_REAL_INITIALIZE(sess))
    await in_start.wait()
    init.cancel()

    with pytest.raises(asyncio.CancelledError):
        await init

    sess._unwind_telemetry.assert_awaited_once_with(fake_session,
                                                    failed_start=True)
    assert sess._init_ready.is_set()
    assert sess._init_error is not None


@pytest.fixture
def real_rhapsody(monkeypatch, tmp_path):
    '''The real rhapsody package (this module mocks it) with telemetry
    forced on, cwd in *tmp_path*, and ``get_backend`` returning a fake
    backend.  Yields ``(rhapsody module, backend)``.'''
    import importlib
    import sys
    from radical.orbit import plugin_rhapsody as prh

    # re-import the real package (monkeypatch restores the mock afterwards)
    monkeypatch.delitem(sys.modules, 'rhapsody', raising=False)
    try:
        real = importlib.import_module('rhapsody')
    except ImportError:
        pytest.skip('needs rhapsody')
    if not hasattr(real.Session, 'start_telemetry'):
        pytest.skip('needs rhapsody with Session.start_telemetry')
    pytest.importorskip('opentelemetry.sdk')
    monkeypatch.setattr(prh, 'rh', real)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(prh, '_resolve_telemetry', lambda: True)
    monkeypatch.setattr(prh, '_telemetry_available', lambda: True)

    class _FakeBackend:
        name = 'fake'

        def __init__(self):
            self.attached_to = []
            self.shutdown    = AsyncMock()

        def register_callback(self, cb):
            pass

    backend = _FakeBackend()
    monkeypatch.setattr(real, 'get_backend', lambda name: backend)
    yield real, backend


@pytest.mark.asyncio
async def test_telemetry_stop_failure_does_not_leak_backends(
        real_rhapsody, monkeypatch):
    '''With a real rhapsody Session and running telemetry, a raising
    telemetry stop() must not keep rhapsody's close() from shutting the
    backends down.'''
    from rhapsody.telemetry.manager import TelemetryManager
    _, backend = real_rhapsody

    sess = RhapsodySession('sess.telem_stop', backend_names=['fake'])
    await _REAL_INITIALIZE(sess)
    assert sess._telemetry is not None

    monkeypatch.setattr(TelemetryManager, 'stop',
                        AsyncMock(side_effect=RuntimeError("stop broke")))
    await sess.close()

    backend.shutdown.assert_awaited_once()


@pytest.mark.asyncio
async def test_failed_telemetry_start_does_not_leak_backends(
        real_rhapsody, tmp_path):
    '''With a real rhapsody Session, a telemetry start that fails half
    way (checkpoint dir cannot be created) must not keep rhapsody's
    close() from shutting the backends down.'''
    _, backend = real_rhapsody
    # 'telemetry-output' exists as a file, so the checkpoint mkdir fails
    (tmp_path / 'telemetry-output').write_text('')

    sess = RhapsodySession('sess.telem_real', backend_names=['fake'])
    await _REAL_INITIALIZE(sess)

    assert sess._init_error is None
    assert sess._telemetry is None
    rh_session = sess._rh_session
    assert rh_session._telemetry is None
    assert rh_session._state_manager._telemetry_observer is None

    await sess.close()

    backend.shutdown.assert_awaited_once()


def test_telemetry_available_without_otel(monkeypatch, orbit_caplog):
    '''A missing opentelemetry package reads as unavailable (find_spec
    raises for a dotted name whose parent is absent) and warns once.'''
    from radical.orbit import plugin_rhapsody as prh

    def _no_parent(name):
        raise ModuleNotFoundError(name)

    monkeypatch.setattr(prh.importlib.util, 'find_spec', _no_parent)
    prh._telemetry_available.cache_clear()
    try:
        assert prh._telemetry_available() is False
        assert prh._telemetry_available() is False
        assert len({id(r) for r in orbit_caplog.records
                    if 'telemetry disabled' in r.getMessage()}) == 1
    finally:
        prh._telemetry_available.cache_clear()


# ---------------------------------------------------------------------------
# Notification coalescing window ($RADICAL_ORBIT_RHAPSODY_NOTIFY_WINDOW)
# ---------------------------------------------------------------------------

def test_notify_window_default(monkeypatch):
    '''Unset env var: plugin and its sessions keep the 0.25s default.'''
    from radical.orbit import plugin_rhapsody as prh

    monkeypatch.delenv(prh.ENV_NOTIFY_WINDOW, raising=False)
    _, plugin, client = _make_plugin()
    sid = _register(client, plugin)

    assert plugin._notify_window == prh.NOTIFY_BATCH_WINDOW
    assert plugin._sessions[sid]._notify_window == prh.NOTIFY_BATCH_WINDOW


def test_notify_window_from_env(monkeypatch):
    '''The endpoint operator's window reaches every session of the plugin.'''
    from radical.orbit import plugin_rhapsody as prh

    monkeypatch.setenv(prh.ENV_NOTIFY_WINDOW, '0.05')
    _, plugin, client = _make_plugin()
    sid = _register(client, plugin)

    assert plugin._notify_window == 0.05
    assert plugin._sessions[sid]._notify_window == 0.05


@pytest.mark.parametrize('raw', ['abc', '-1', '0.1s', 'nan', 'inf', '-inf'])
def test_notify_window_invalid_falls_back(monkeypatch, orbit_caplog, raw):
    '''A non-numeric, negative or non-finite window warns and keeps the
    default — ``nan`` in particular must not sneak past as a ~0 window.'''
    from radical.orbit import plugin_rhapsody as prh

    monkeypatch.setenv(prh.ENV_NOTIFY_WINDOW, raw)
    _, plugin, _ = _make_plugin()

    assert plugin._notify_window == prh.NOTIFY_BATCH_WINDOW
    assert prh.ENV_NOTIFY_WINDOW in orbit_caplog.text


def test_notify_window_zero_off_a_loop_flushes_inline(monkeypatch):
    '''A window of 0 called off an event loop (a thread) still delivers the
    completion inline, as before.'''
    from radical.orbit import plugin_rhapsody as prh

    monkeypatch.setenv(prh.ENV_NOTIFY_WINDOW, '0')
    _, plugin, client = _make_plugin()
    sid = _register(client, plugin)

    session = plugin._sessions[sid]
    assert session._notify_window == 0

    plugin._dispatch_notify = MagicMock()
    payload = {'uid': 'task.nw001', 'state': 'DONE'}
    session._queue_notification(payload)

    plugin._dispatch_notify.assert_called_once_with(
        'task_status', {**payload, 'sid': sid}, session=sid)
    assert session._notify_buf == []
    assert not session._flush_scheduled


def _watched_session(sid, window=0):
    """A plugin-attached session whose task futures the test resolves."""
    session = RhapsodySession(sid)
    session._plugin         = MagicMock()
    session._notify_window  = window
    session._rh_session     = MagicMock()
    futs: dict = {}
    session._rh_session._state_manager.get_wait_future = \
        lambda uid, t: futs.setdefault(
            uid, asyncio.get_running_loop().create_future())
    return session, futs


def _sent_frames(session):
    """The task lists of every notification frame the session sent."""
    frames = []
    for call in session._plugin._dispatch_notify.call_args_list:
        topic, data = call.args
        frames.append(data['tasks'] if topic == 'task_status_batch'
                      else [data])
    return frames


async def _ticks(n=3):
    for _ in range(n):
        await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_window_zero_coalesces_completions_of_one_tick():
    '''With window 0, completions of one loop pass go out in one
    batch frame; a lone completion still flushes without a timer, on the
    next loop iteration.'''
    session, futs = _watched_session('test.nw0.tick')
    tasks   = [_done_task(f'task.c{i:03d}', i) for i in range(20)]
    session._watch_batch(tasks)
    for fut in futs.values():
        fut.set_result(None)
    await _ticks()

    frames = _sent_frames(session)
    assert len(frames) == 1
    assert sorted(t['uid'] for t in frames[0]) == [t.uid for t in tasks]

    session, _ = _watched_session('test.nw0.lone')
    session._queue_notification({'uid': 'task.lone', 'state': 'DONE'})
    session._plugin._dispatch_notify.assert_not_called()   # not inline
    await _ticks()                         # no sleep: no timer involved
    session._plugin._dispatch_notify.assert_called_once()
    assert session._plugin._dispatch_notify.call_args.args[0] \
        == 'task_status'
    assert not session._flush_scheduled


@pytest.mark.asyncio
async def test_window_zero_full_buffer_flushes_at_once():
    '''With window 0 on a loop, a buffer full by bytes or by count still
    flushes immediately.'''
    from radical.orbit import plugin_rhapsody as prh

    session, _ = _watched_session('test.nw0.full')
    session._notify_batch_bytes = 256
    session._queue_notification(_big_payload('task.big'))
    session._plugin._dispatch_notify.assert_called_once()

    session, _ = _watched_session('test.nw0.count')
    for i in range(prh.NOTIFY_BATCH_SIZE):
        session._queue_notification({'uid': f't.{i}', 'state': 'DONE'})
    assert sum(map(len, _sent_frames(session))) == prh.NOTIFY_BATCH_SIZE
    assert session._notify_buf == []


def test_notify_window_defers_flush(monkeypatch):
    '''A non-zero window buffers the completion and schedules the delayed
    flush with exactly that window — not with the module default.'''
    from radical.orbit import plugin_rhapsody as prh

    monkeypatch.setenv(prh.ENV_NOTIFY_WINDOW, '0.05')
    _, plugin, client = _make_plugin()
    sid = _register(client, plugin)

    session = plugin._sessions[sid]
    plugin._dispatch_notify = MagicMock()
    # _schedule_flush is stubbed: it would post the delayed flush onto the
    # TestClient's event loop, which is already closed by now.
    with patch.object(session, '_schedule_flush') as sched:
        session._queue_notification({'uid': 'task.nw002', 'state': 'DONE'})

    sched.assert_called_once_with(delay=0.05)
    plugin._dispatch_notify.assert_not_called()
    assert len(session._notify_buf) == 1
    assert session._flush_scheduled


def _big_payload(uid, nbytes=200):
    """A completion carrying an encoded return value of roughly *nbytes*."""
    return {'uid': uid, 'state': 'DONE',
            'return_value': 'cloudpickle::' + 'x' * nbytes,
            '_return_value_encoding': 'cloudpickle'}


def test_notification_flush_splits_on_byte_budget():
    '''Completions carrying encoded return values must be split across
    frames — one frame past the transport cap is dropped and would strand
    every waiter on those tasks.'''
    from radical.orbit import plugin_rhapsody as prh

    _, plugin, client = _make_plugin()
    sid = _register(client, plugin)
    session = plugin._sessions[sid]
    session._notify_batch_bytes = 512
    plugin._dispatch_notify = MagicMock()

    payloads = [_big_payload(f'task.split{i}') for i in range(5)]
    session._notify_buf   = list(payloads)
    session._notify_bytes = sum(prh._payload_size(p) for p in payloads)

    session._flush_notifications()

    calls = plugin._dispatch_notify.call_args_list
    assert len(calls) > 1                        # actually split

    delivered = []
    for topic, data in (c[0] for c in calls):
        tasks = data['tasks'] if topic == 'task_status_batch' else [data]
        assert sum(prh._payload_size(t) for t in tasks) <= 512
        delivered.extend(tasks)

    # every completion is delivered exactly once, in order
    assert [t['uid'] for t in delivered] == [p['uid'] for p in payloads]
    assert session._notify_buf   == []
    assert session._notify_bytes == 0


def test_queue_notification_flushes_on_byte_budget():
    '''The byte budget also bounds the *buffer*: a big completion flushes
    at once instead of waiting out the coalescing window.'''
    _, plugin, client = _make_plugin()
    sid = _register(client, plugin)
    session = plugin._sessions[sid]
    session._notify_window      = 10        # would otherwise defer for 10s
    session._notify_batch_bytes = 256
    plugin._dispatch_notify = MagicMock()

    session._queue_notification(_big_payload('task.budget'))

    plugin._dispatch_notify.assert_called_once()
    assert session._notify_buf   == []
    assert session._notify_bytes == 0
    assert not session._flush_scheduled


def test_frame_budgets_follow_host_runtime_cap():
    '''The budgets track the *serving runtime's* frame cap, not the protocol
    default: a runtime tuned below FRAME_CAP must shrink both, else the
    transport drops frames the plugin considers legal.'''
    from radical.orbit import plugin_rhapsody as prh

    app = FastAPI()
    app.state.endpoint_service = MagicMock(_frame_cap=64 * 1024)
    plugin = PluginRhapsody(app)

    assert plugin._frame_cap          == 64 * 1024
    assert plugin._return_value_limit == 32 * 1024
    assert plugin._notify_batch_bytes == 32 * 1024
    assert plugin._output_notify_limit == 8 * 1024

    # every session it creates inherits them
    session = plugin._create_session('sid.cap')
    assert session._return_value_limit == 32 * 1024
    assert session._notify_batch_bytes == 32 * 1024
    assert session._output_notify_limit == 8 * 1024

    # a directly built session keeps the module defaults
    assert RhapsodySession('sid.plain')._return_value_limit \
        == prh.RETURN_VALUE_LIMIT


def test_frame_budgets_fall_back_to_protocol_cap():
    '''Hosted without a runtime handle (broker plugin host, tests), the
    budgets fall back to the protocol default.'''
    from radical.orbit import plugin_rhapsody as prh

    _, plugin, _ = _make_plugin()             # no endpoint_service in state

    assert plugin._frame_cap          == prh.FRAME_CAP
    assert plugin._return_value_limit == prh.RETURN_VALUE_LIMIT
    assert plugin._notify_batch_bytes == prh.NOTIFY_BATCH_BYTES
    assert plugin._output_notify_limit == prh.OUTPUT_NOTIFY_LIMIT


# ---------------------------------------------------------------------------
# Data backends
# ---------------------------------------------------------------------------

class _FakeEndpoint:
    def __init__(self, desc):
        self._desc = desc

    def serialize(self):
        return self._desc


class _FakeDataBackend:
    def __init__(self, name, **kwargs):
        self.name       = name
        self.kwargs     = kwargs
        self.state      = MagicMock()
        self.state.name = 'CREATED'
        self.endpoints  = []
        self.shutdown   = AsyncMock()
        self.gate       = None      # an asyncio.Event to hold start() open

    async def start(self):
        if self.gate is not None:
            await self.gate.wait()
        self.state.name = 'READY'
        self.endpoints  = [_FakeEndpoint('node1:6379')]
        return self


def _data_session(plugin, client):
    sid = _register(client, plugin)
    session = plugin._sessions[sid]
    session._rh_session = MagicMock()
    session._rh_session.backends = {'concurrent': MagicMock()}
    session._rh_session.add_backend = MagicMock(
        side_effect=lambda b: session._rh_session.backends.__setitem__(b.name, b))
    return sid, session


def _fake_factory(created):
    def _factory(kind, name=None, **kw):
        created[name] = _FakeDataBackend(name, **kw)
        return created[name]
    return _factory


def test_data_start_endpoints_shutdown():
    _, plugin, client = _make_plugin()
    sid, session = _data_session(plugin, client)
    created = {}

    with patch.object(_mock_rh, 'get_data_backend',
                      side_effect=_fake_factory(created)):
        resp = client.post(f"{plugin.namespace}/data_start/{sid}",
                           json={"kind": "redis", "kwargs": {"port": 6379}})
    assert resp.status_code == 200
    assert resp.json() == {"name": "redis_data", "kind": "redis",
                           "state": "READY", "endpoints": ["node1:6379"]}
    assert created['redis_data'].kwargs == {"port": 6379}
    assert session._rh_session.backends['redis_data'] is created['redis_data']

    resp = client.get(f"{plugin.namespace}/data_endpoints/{sid}")
    assert resp.status_code == 200
    assert resp.json()['backends']['redis_data']['endpoints'] == \
        ["node1:6379"]

    resp = client.post(f"{plugin.namespace}/data_shutdown/{sid}/redis_data")
    assert resp.status_code == 200
    created['redis_data'].shutdown.assert_awaited_once()
    assert 'redis_data' not in session._rh_session.backends
    resp = client.get(f"{plugin.namespace}/data_endpoints/{sid}")
    assert resp.json() == {"backends": {}}


def test_data_start_name_collisions():
    _, plugin, client = _make_plugin()
    sid, _ = _data_session(plugin, client)
    url = f"{plugin.namespace}/data_start/{sid}"

    with patch.object(_mock_rh, 'get_data_backend',
                      side_effect=_fake_factory({})):
        assert client.post(url, json={"kind": "redis"}).status_code == 200
        assert client.post(url, json={"kind": "redis"}).status_code == 409
        assert client.post(url, json={"kind": "redis",
                                      "name": "r2"}).status_code == 200
        # an execution backend of the session is never shadowed
        assert client.post(url, json={"kind": "redis",
                                      "name": "concurrent"}).status_code == 409


def test_data_start_bad_requests():
    _, plugin, client = _make_plugin()
    sid, session = _data_session(plugin, client)
    url = f"{plugin.namespace}/data_start/{sid}"

    with patch.object(_mock_rh, 'get_data_backend',
                      side_effect=ValueError("Data backend 'x' not found")):
        assert client.post(url, json={"kind": "x"}).status_code == 400
    assert client.post(url, json={}).status_code == 400
    assert client.post(url, json={"kind": "redis",
                                  "kwargs": [1]}).status_code == 400
    assert client.post(url, json={"kind": "redis",
                                  "name": "a/b"}).status_code == 400
    assert client.post(url, json={"kind": "redis",
                                  "name": 5}).status_code == 400
    assert session._data == {}


def test_data_start_failure_releases_name():
    _, plugin, client = _make_plugin()
    sid, session = _data_session(plugin, client)
    backend = _FakeDataBackend('redis_data')
    backend.start = AsyncMock(side_effect=RuntimeError("no redis-server"))

    with patch.object(_mock_rh, 'get_data_backend', return_value=backend):
        resp = client.post(f"{plugin.namespace}/data_start/{sid}",
                           json={"kind": "redis"})
    assert resp.status_code == 500
    assert session._data == {}
    backend.shutdown.assert_awaited_once()
    session._rh_session.add_backend.assert_not_called()


@pytest.mark.asyncio
async def test_data_start_cancelled_cleans_up():
    session = RhapsodySession('s1', backend_names=['concurrent'])
    session._init_ready.set()
    session._rh_session = MagicMock()
    session._rh_session.backends = {}
    backend = _FakeDataBackend('redis_data')
    backend.gate = asyncio.Event()

    with patch.object(_mock_rh, 'get_data_backend', return_value=backend):
        task = asyncio.ensure_future(session.data_start('redis'))
        await asyncio.sleep(0)
        assert 'redis_data' in session._data
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert session._data == {}
    backend.shutdown.assert_awaited_once()


@pytest.mark.asyncio
async def test_data_shutdown_during_start():
    session = RhapsodySession('s1', backend_names=['concurrent'])
    session._init_ready.set()
    session._rh_session = MagicMock()
    session._rh_session.backends = {}
    backend = _FakeDataBackend('redis_data')
    backend.gate = asyncio.Event()

    with patch.object(_mock_rh, 'get_data_backend', return_value=backend):
        task = asyncio.ensure_future(session.data_start('redis'))
        await asyncio.sleep(0)
        shut = asyncio.ensure_future(session.data_shutdown('redis_data'))
        await asyncio.sleep(0)
        backend.shutdown.assert_not_awaited()   # not while start runs
        backend.gate.set()
        with pytest.raises(HTTPException) as exc:
            await task
        await shut
    assert exc.value.status_code == 409
    session._rh_session.add_backend.assert_not_called()
    backend.shutdown.assert_awaited_once()      # once, after start
    assert session._data == {}


@pytest.mark.asyncio
async def test_close_stops_data_backend_still_starting():
    session = RhapsodySession('s1', backend_names=['concurrent'])
    session._init_ready.set()
    session._rh_session = MagicMock()
    session._rh_session.backends = {}
    session._rh_session.close = AsyncMock()
    backend = _FakeDataBackend('redis_data')
    backend.gate = asyncio.Event()

    with patch.object(_mock_rh, 'get_data_backend', return_value=backend):
        task  = asyncio.ensure_future(session.data_start('redis'))
        await asyncio.sleep(0)
        close = asyncio.ensure_future(session.close())
        await asyncio.sleep(0)
        assert not close.done()             # waits for the start in flight
        backend.gate.set()
        with pytest.raises(HTTPException) as exc:
            await task                      # gives up: session is closing
        assert exc.value.status_code == 409
        await close
    backend.shutdown.assert_awaited()
    assert session._rh_session is None
    assert not session.is_active


@pytest.mark.asyncio
async def test_close_under_a_running_start_leaves_it_to_data_start():
    # the base plugin drains requests before close(), bounded: past that
    # bound close() runs under a start still in progress
    session = _ready_session()
    backend = _FakeDataBackend('redis_data')
    backend.gate = asyncio.Event()          # start never finishes by itself

    with patch.object(_mock_rh, 'get_data_backend', return_value=backend):
        task = asyncio.ensure_future(session.data_start('redis'))
        await asyncio.sleep(0)
        await session.close()
        assert not session.is_active
        backend.shutdown.assert_not_awaited()   # start still runs ...
        backend.gate.set()
        with pytest.raises(HTTPException):
            await task
    backend.shutdown.assert_awaited_once()      # ... data_start stops it


@pytest.mark.asyncio
async def test_close_detaches_before_closing_rhapsody_session():
    session = RhapsodySession('s1', backend_names=['concurrent'])
    session._init_ready.set()
    rh_session = MagicMock()
    rh_session.backends = {}
    seen = {}

    async def _close():
        # an in-flight data route resuming now must see a detached session
        seen['rh_session'] = session._rh_session
        seen['data'] = dict(session._data)

    rh_session.close = AsyncMock(side_effect=_close)
    session._rh_session = rh_session
    session._data = {'redis_data': _DataEntry(_FakeDataBackend('redis_data'), 'redis')}
    await session.close()
    assert seen == {'rh_session': None, 'data': {}}


@pytest.mark.asyncio
async def test_data_start_cleanup_failure_keeps_original_error():
    session = RhapsodySession('s1', backend_names=['concurrent'])
    session._init_ready.set()
    session._rh_session = MagicMock()
    session._rh_session.backends = {}
    backend = _FakeDataBackend('redis_data')
    backend.start = AsyncMock(side_effect=ValueError("bad port"))
    backend.shutdown = AsyncMock(side_effect=RuntimeError("cleanup broke"))

    with patch.object(_mock_rh, 'get_data_backend', return_value=backend):
        with pytest.raises(ValueError, match="bad port"):
            await session.data_start('redis')


def _ready_session():
    session = RhapsodySession('s1', backend_names=['concurrent'])
    session._init_ready.set()
    session._rh_session = MagicMock()
    session._rh_session.backends = {}
    session._rh_session.close = AsyncMock()
    return session


@pytest.mark.asyncio
async def test_requests_during_close_see_closed_session():
    session = _ready_session()
    session._rh_session = None              # close() detached it
    for call in (lambda: session.data_start('redis'),
                 lambda: session.cancel_task('t1'),
                 lambda: session.data_shutdown('redis_data'),
                 lambda: session.list_tasks(),
                 lambda: session.data_endpoints()):
        with pytest.raises(HTTPException) as exc:
            await call()
        assert exc.value.status_code == 410
        assert 'closing' in exc.value.detail


@pytest.mark.asyncio
async def test_closing_flag_turns_requests_away():
    session = _ready_session()
    session._closing = True                 # close() started, not detached
    with pytest.raises(HTTPException) as exc:
        await session.submit_tasks([{'uid': 't1'}])
    assert exc.value.status_code == 410


@pytest.mark.asyncio
async def test_cancelled_close_still_tears_down():
    session = _ready_session()
    stop    = asyncio.Event()
    slow, fast = _FakeDataBackend('slow'), _FakeDataBackend('fast')

    async def _slow_shutdown():
        await stop.wait()
    slow.shutdown = AsyncMock(side_effect=_slow_shutdown)
    session._data = {'slow': _DataEntry(slow, 'redis'), 'fast': _DataEntry(fast, 'redis')}

    close = asyncio.ensure_future(session.close())
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    close.cancel()
    with pytest.raises(asyncio.CancelledError):
        await close
    stop.set()
    await session._close_task               # teardown kept going
    slow.shutdown.assert_awaited_once()
    fast.shutdown.assert_awaited_once()
    assert not session.is_active
    await session.close()                   # idempotent


@pytest.mark.asyncio
async def test_close_waits_for_data_shutdown_in_flight():
    session = _ready_session()
    backend = _FakeDataBackend('redis_data')
    stop    = asyncio.Event()

    async def _slow_shutdown():
        await stop.wait()
    backend.shutdown = AsyncMock(side_effect=_slow_shutdown)
    session._data = {'redis_data': _DataEntry(backend, 'redis')}
    session._rh_session.backends = {'redis_data': backend}

    shut  = asyncio.ensure_future(session.data_shutdown('redis_data'))
    await asyncio.sleep(0)
    close = asyncio.ensure_future(session.close())
    await asyncio.sleep(0)
    assert not close.done()
    stop.set()
    await shut
    await close
    backend.shutdown.assert_awaited_once()  # no second, concurrent shutdown


@pytest.mark.asyncio
async def test_failed_shutdown_after_start_keeps_store_tracked():
    session = _ready_session()
    backend = _FakeDataBackend('redis_data')
    backend.gate = asyncio.Event()
    backend.shutdown = AsyncMock(side_effect=[RuntimeError('will not die'),
                                              None])

    with patch.object(_mock_rh, 'get_data_backend', return_value=backend):
        start = asyncio.ensure_future(session.data_start('redis'))
        await asyncio.sleep(0)
        shut  = asyncio.ensure_future(session.data_shutdown('redis_data'))
        await asyncio.sleep(0)
        backend.gate.set()
        with pytest.raises(HTTPException) as exc:
            await start                     # never registered
        assert exc.value.status_code == 409
        with pytest.raises(RuntimeError, match='will not die'):
            await shut
    session._rh_session.add_backend.assert_not_called()
    assert session._data['redis_data'].doomed  # tracked for a retry
    await session.data_shutdown('redis_data')
    assert session._data == {}
    assert backend.shutdown.await_count == 2


@pytest.mark.asyncio
async def test_data_start_add_backend_failure_stops_store():
    session = _ready_session()
    backend = _FakeDataBackend('redis_data')

    def _add(b):
        session._rh_session.backends[b.name] = b     # registered, then fails
        raise AttributeError('old')
    session._rh_session.add_backend = MagicMock(side_effect=_add)

    with patch.object(_mock_rh, 'get_data_backend', return_value=backend):
        with pytest.raises(AttributeError):
            await session.data_start('redis')
    backend.shutdown.assert_awaited_once()
    assert 'redis_data' not in session._data
    assert 'redis_data' not in session._rh_session.backends


@pytest.mark.asyncio
async def test_data_shutdown_failure_keeps_backend_tracked():
    session = _ready_session()
    backend = _FakeDataBackend('redis_data')
    backend.shutdown = AsyncMock(side_effect=RuntimeError('will not die'))
    session._data = {'redis_data': _DataEntry(backend, 'redis')}
    session._rh_session.backends = {'redis_data': backend}

    with pytest.raises(RuntimeError, match='will not die'):
        await session.data_shutdown('redis_data')
    # still tracked and its name reserved; rhapsody's close no longer sees it
    with pytest.raises(HTTPException):
        await session.data_start('redis')
    assert session._data['redis_data'].backend is backend
    assert 'redis_data' not in session._rh_session.backends


@pytest.mark.asyncio
async def test_data_start_gives_up_on_store_shut_down_meanwhile():
    session = _ready_session()
    backend = _FakeDataBackend('redis_data')
    backend.gate = asyncio.Event()
    stop     = asyncio.Event()

    async def _slow_shutdown():
        await stop.wait()
    backend.shutdown = AsyncMock(side_effect=_slow_shutdown)

    with patch.object(_mock_rh, 'get_data_backend', return_value=backend):
        start = asyncio.ensure_future(session.data_start('redis'))
        await asyncio.sleep(0)
        shut  = asyncio.ensure_future(session.data_shutdown('redis_data'))
        await asyncio.sleep(0)
        backend.gate.set()                  # start finishes first ...
        await asyncio.sleep(0)
        stop.set()                          # ... then the shutdown
        with pytest.raises(HTTPException) as exc:
            await start
        assert exc.value.status_code == 409
        await shut
    session._rh_session.add_backend.assert_not_called()
    assert 'redis_data' not in session._data


@pytest.mark.asyncio
async def test_cancelled_data_shutdown_still_cleans_up():
    session = _ready_session()
    backend = _FakeDataBackend('redis_data')
    stop    = asyncio.Event()

    async def _slow_shutdown():
        await stop.wait()
    backend.shutdown = AsyncMock(side_effect=_slow_shutdown)
    session._data = {'redis_data': _DataEntry(backend, 'redis')}
    session._rh_session.backends = {'redis_data': backend}

    shut = asyncio.ensure_future(session.data_shutdown('redis_data'))
    await asyncio.sleep(0)
    shut.cancel()
    with pytest.raises(asyncio.CancelledError):
        await shut
    assert 'redis_data' in session._data          # still going down
    stop.set()
    for _ in range(5):                      # shutdown -> settle -> book-keeping
        await asyncio.sleep(0)
    assert 'redis_data' not in session._data


@pytest.mark.asyncio
async def test_close_stops_only_backends_rhapsody_did_not_close():
    session = _ready_session()
    owned, pending = _FakeDataBackend('owned'), _FakeDataBackend('pending')
    session._rh_session.backends = {'owned': owned}
    session._data = {'owned': _DataEntry(owned, 'redis'), 'pending': _DataEntry(pending, 'redis')}
    await session.close()
    owned.shutdown.assert_not_awaited()
    pending.shutdown.assert_awaited_once()


@pytest.mark.asyncio
async def test_close_stops_all_backends_if_rhapsody_close_fails():
    session = _ready_session()
    owned = _FakeDataBackend('owned')
    session._rh_session.backends = {'owned': owned}
    session._rh_session.close = AsyncMock(side_effect=RuntimeError('boom'))
    session._data = {'owned': _DataEntry(owned, 'redis')}
    with pytest.raises(RuntimeError, match='boom'):
        await session.close()
    owned.shutdown.assert_awaited_once()
    await session.close()                   # already torn down: no re-raise


@pytest.mark.asyncio
async def test_concurrent_stoppers_share_one_shutdown():
    session = _ready_session()
    backend = _FakeDataBackend('redis_data')
    backend.gate = asyncio.Event()
    stop    = asyncio.Event()

    async def _slow_shutdown():
        await stop.wait()
    backend.shutdown = AsyncMock(side_effect=_slow_shutdown)

    with patch.object(_mock_rh, 'get_data_backend', return_value=backend):
        start = asyncio.ensure_future(session.data_start('redis'))
        await asyncio.sleep(0)
        shut1 = asyncio.ensure_future(session.data_shutdown('redis_data'))
        shut2 = asyncio.ensure_future(session.data_shutdown('redis_data'))
        await asyncio.sleep(0)
        backend.gate.set()                  # start sees it doomed ...
        await asyncio.sleep(0)
        stop.set()                          # ... and joins the same stop
        await shut1
        await shut2
        with pytest.raises(HTTPException):
            await start
    backend.shutdown.assert_awaited_once()
    assert session._data == {}


@pytest.mark.asyncio
async def test_cancel_all_cancels_every_running_task():
    session = _ready_session()
    seen    = []

    async def _cancel(uid):
        seen.append(uid)
    backend = MagicMock()
    backend.cancel_task = AsyncMock(side_effect=_cancel)
    session._rh_session.backends = {'concurrent': backend}
    session._tasks = {f't{i}': {'uid': f't{i}', 'state': 'RUNNING',
                                'backend': 'concurrent'} for i in range(3)}
    res = await session.cancel_all_tasks()
    assert res == {'canceled': 3}
    assert len(seen) == 3


@pytest.mark.asyncio
async def test_submit_after_teardown_is_410():
    session = _ready_session()

    def _prepare(chunk):
        session._rh_session = None          # teardown ran meanwhile
        return []
    with patch.object(session, '_prepare_batch', side_effect=_prepare):
        with pytest.raises(HTTPException) as exc:
            await session.submit_tasks([{'uid': 't1'}])
    assert exc.value.status_code == 410


def test_client_poll_fails_fast_on_gone_session():
    http = MagicMock()
    http.get.return_value = MagicMock(status_code=410)
    rc = RhapsodyClient(http, '/rhapsody')
    rc._sid = 'sid.1'
    with pytest.raises(RuntimeError, match='gone'):
        rc._poll_session_ready(timeout=5)
    assert http.get.call_count == 1


def test_client_poll_retries_transient_errors():
    http = MagicMock()
    http.get.side_effect = [RuntimeError('reconnecting'),
                            MagicMock(status_code=409),
                            MagicMock(status_code=200)]
    rc = RhapsodyClient(http, '/rhapsody')
    rc._sid = 'sid.1'
    with patch('time.sleep'):
        rc._poll_session_ready(timeout=5)
    assert http.get.call_count == 3



def test_client_poll_retries_503():
    """A 503 (e.g. the broker's fast-fail for a suspect endpoint) is not
    'ready': the poll keeps going."""
    http = MagicMock()
    http.get.side_effect = [MagicMock(status_code=503),
                            MagicMock(status_code=200)]
    rc = RhapsodyClient(http, '/rhapsody')
    rc._sid = 'sid.1'
    with patch('time.sleep'):
        rc._poll_session_ready(timeout=5)
    assert http.get.call_count == 2


@pytest.mark.asyncio
async def test_failed_start_and_cleanup_still_release_name():
    session = _ready_session()
    backend = _FakeDataBackend('redis_data')
    backend.start    = AsyncMock(side_effect=RuntimeError('port in use'))
    backend.shutdown = AsyncMock(side_effect=[RuntimeError('not running'),
                                              None])
    with patch.object(_mock_rh, 'get_data_backend', return_value=backend):
        with pytest.raises(RuntimeError, match='port in use'):
            await session.data_start('redis')
    assert session._data == {}              # name released ...
    await session.close()                   # ... and close tries once more
    assert backend.shutdown.await_count == 2


@pytest.mark.asyncio
async def test_data_shutdown_waits_for_start_and_frees_name_after():
    session = _ready_session()
    backend = _FakeDataBackend('redis_data')
    backend.gate = asyncio.Event()
    with patch.object(_mock_rh, 'get_data_backend', return_value=backend):
        start = asyncio.ensure_future(session.data_start('redis'))
        await asyncio.sleep(0)
        shut  = asyncio.ensure_future(session.data_shutdown('redis_data'))
        await asyncio.sleep(0)
        assert not shut.done()              # no premature success ...
        with pytest.raises(HTTPException):  # ... and the name stays taken
            await session.data_start('redis')
        backend.gate.set()
        with pytest.raises(HTTPException):
            await start
        await shut
    assert session._data == {}
    backend.shutdown.assert_awaited_once()



@pytest.mark.asyncio
async def test_close_during_initialize_closes_new_rh_session(monkeypatch):
    from radical.orbit import plugin_rhapsody as prh
    fake_session = MagicMock(spec=['close'])
    fake_session.close = AsyncMock()
    sess = RhapsodySession('sess.closing', backend_names=['fake'])

    def _build(**kw):
        sess._closing = True                # close() ran while init built it
        return fake_session
    monkeypatch.setattr(prh.rh, 'get_backend',
                        MagicMock(return_value=MagicMock(spec=[])))
    monkeypatch.setattr(prh.rh, 'Session', MagicMock(side_effect=_build))
    with pytest.raises(RuntimeError, match='closed during initialization'):
        await _REAL_INITIALIZE(sess)
    fake_session.close.assert_awaited_once()
    assert sess._rh_session is None
    assert 'closed during initialization' in sess._init_error


@pytest.mark.asyncio
async def test_failed_start_cleanup_is_retried_by_close():
    # the base plugin drains the start request before close(): the start
    # fails first, its cleanup fails, and close() tries that store again
    session = _ready_session()
    backend = _FakeDataBackend('redis_data')
    backend.gate = asyncio.Event()

    async def _start():
        await backend.gate.wait()
        raise RuntimeError('port in use')
    backend.start    = AsyncMock(side_effect=_start)
    backend.shutdown = AsyncMock(side_effect=[RuntimeError('not running'),
                                              None])
    with patch.object(_mock_rh, 'get_data_backend', return_value=backend):
        start = asyncio.ensure_future(session.data_start('redis'))
        await asyncio.sleep(0)
        backend.gate.set()
        with pytest.raises(RuntimeError, match='port in use'):
            await start
        await session.close()
    assert backend.shutdown.await_count == 2    # close tried once more


@pytest.mark.asyncio
async def test_cancelled_stop_does_not_abort_teardown():
    session = _ready_session()
    a, b = _FakeDataBackend('a'), _FakeDataBackend('b')
    a.shutdown = AsyncMock(side_effect=asyncio.CancelledError())
    session._data = {'a': _DataEntry(a, 'redis'), 'b': _DataEntry(b, 'redis')}
    await session.close()
    b.shutdown.assert_awaited_once()
    assert not session.is_active


def test_data_shutdown_unknown():
    _, plugin, client = _make_plugin()
    sid, _ = _data_session(plugin, client)
    resp = client.post(f"{plugin.namespace}/data_shutdown/{sid}/nope")
    assert resp.status_code == 404


def test_data_start_old_rhapsody():
    _, plugin, client = _make_plugin()
    sid, _ = _data_session(plugin, client)
    with patch('radical.orbit.plugin_rhapsody.rh', spec=['Session']):
        resp = client.post(f"{plugin.namespace}/data_start/{sid}",
                           json={"kind": "redis"})
    assert resp.status_code == 501


def test_client_data_helpers():
    rc = RhapsodyClient.__new__(RhapsodyClient)
    rc._sid = 'sid.1'
    rc._require_session = MagicMock()
    rc._raise = MagicMock()
    rc._url = lambda path: f"/rhapsody/{path}"
    rc._http = MagicMock()
    rc._http.post.return_value.json.return_value = {"ok": 1}
    rc._http.get.return_value.json.return_value = {"backends": {}}

    assert rc.data_start('redis', name='r', port=1) == {"ok": 1}
    rc._http.post.assert_called_with(
        '/rhapsody/data_start/sid.1',
        json={"kind": "redis", "name": "r", "kwargs": {"port": 1}})
    assert rc.data_endpoints() == {"backends": {}}
    rc._http.get.assert_called_with('/rhapsody/data_endpoints/sid.1')
    rc.data_shutdown('r')
    rc._http.post.assert_called_with('/rhapsody/data_shutdown/sid.1/r')


# ---------------------------------------------------------------------------
# Session scoping of task notifications
# ---------------------------------------------------------------------------

def test_session_notify_stamps_sid_on_task_topics():
    """Task notifications carry the session id; the payload is a copy."""
    session = RhapsodySession("test.scope.1")
    session._plugin = MagicMock()

    single = {"uid": "task.000001", "state": "DONE"}
    batch  = {"tasks": [{"uid": "task.000002", "state": "DONE"}]}
    session.notify("task_status", single)
    session.notify("task_status_batch", batch)
    session.notify("session_status", {"state": "ready"})

    calls = session._plugin._dispatch_notify.call_args_list
    assert calls[0].args == ("task_status",
                             {"uid": "task.000001", "state": "DONE",
                              "sid": "test.scope.1"})
    assert calls[1].args[1]["sid"] == "test.scope.1"
    assert calls[1].args[1]["tasks"] == batch["tasks"]
    assert "sid" not in calls[2].args[1]          # other topics unchanged
    assert "sid" not in single and "sid" not in batch   # not mutated


def test_client_ignores_other_session_task_notifications():
    """Foreign-sid completions are dropped; own and sid-less are kept."""
    client = _make_rhapsody_client()                # sid-rh

    client._on_task_done(None, None, "task_status",
                         {"uid": "task.000001", "state": "DONE",
                          "return_value": "theirs", "sid": "sid-other"})
    client._on_task_done(None, None, "task_status_batch",
                         {"sid": "sid-other", "tasks": [
                             {"uid": "task.000002", "state": "DONE"}]})
    assert "task.000001" not in client._completed
    assert "task.000002" not in client._completed

    client._on_task_done(None, None, "task_status",
                         {"uid": "task.000001", "state": "DONE",
                          "return_value": "ours", "sid": "sid-rh"})
    client._on_task_done(None, None, "task_status",          # older endpoint
                         {"uid": "task.000003", "state": "DONE"})
    assert client._completed["task.000001"]["return_value"] == "ours"
    assert "task.000003" in client._completed
    assert "sid" not in client._completed["task.000001"]   # same shape as batch


def test_split_frames_reserves_room_for_sid():
    """Frames stay within the budget after notify() adds the session id."""
    from radical.orbit.plugin_rhapsody import _payload_size

    session = RhapsodySession("test.scope.budget")
    one = {"uid": "task.000001", "state": "DONE", "stdout": "x" * 60}
    session._notify_batch_bytes = 2 * _payload_size(one)   # two fit without sid
    frames = session._split_frames([dict(one), dict(one)])
    assert len(frames) == 2                     # but not once sid is counted


def test_client_wait_tasks_rejects_uid_only_seen_from_other_session():
    """A uid completed by another session is not known to this client."""
    client = _make_rhapsody_client()
    client._on_task_done(None, None, "task_status",
                         {"uid": "task.000009", "state": "DONE",
                          "sid": "sid-other"})
    with pytest.raises(ValueError, match="unknown task UID"):
        client.wait_tasks(["task.000009"])


def test_two_sessions_with_colliding_uids_get_their_own_results():
    """Broadcast notifications of two sessions reach both clients; each
    client keeps only its own session's result for the shared uid."""
    sessions, sent = [], []
    for sid in ("sid-a", "sid-b"):
        s = RhapsodySession(sid)
        s._rh_session = MagicMock()
        s._plugin = MagicMock()
        s._plugin._dispatch_notify.side_effect = \
            lambda topic, data, session=None: sent.append((topic, data))
        sessions.append(s)

    for s, value in zip(sessions, ("from-a", "from-b")):
        s.notify("task_status",
                 s._notification_payload(_done_task("task.000001", value)))

    clients = []
    for sid in ("sid-a", "sid-b"):
        c = _make_rhapsody_client()
        c._sid = sid
        for topic, data in sent:                  # the broadcast
            c._on_task_done(None, None, topic, data)
        clients.append(c)

    assert clients[0]._completed["task.000001"]["return_value"] == "from-a"
    assert clients[1]._completed["task.000001"]["return_value"] == "from-b"



_TIMERS: list = []


def _join_timers():
    while _TIMERS:
        _TIMERS.pop().join(timeout=5)


@pytest.fixture
def join_timers():
    """Join the register_session test timers even when the test fails."""
    yield
    _join_timers()


class _RecordingRuntime:
    """Runtime stand-in recording the client's own registrations."""

    def __init__(self):
        self.cbs, self.removed, self.moved = [], [], []

    def wait_for_listener(self, timeout=None):
        return True

    def register_callback(self, endpoint_id=None, plugin_name=None,
                          topic=None, callback=None, with_meta=False,
                          session=None):
        self.cbs.append(callback)

    def unregister_callback(self, endpoint_id=None, plugin_name=None,
                            topic=None, callback=None, session=None):
        self.removed.append(topic)

    def rescope_callback(self, endpoint_id=None, plugin_name=None,
                         topic=None, callback=None, session=None,
                         new_session=None):
        self.moved.append((topic, session, new_session))
        return True


def _client_registering_as(sid, events_during_post):
    """A RhapsodyClient whose register_session POST returns *sid* while the
    given session_status events are delivered (some after a short delay;
    tests call ``_join_timers`` at the end)."""
    client = _make_rhapsody_client()
    bc = _RecordingRuntime()
    client._bc, client._endpoint_id, client._plugin_name = bc, "ep", "rhapsody"
    cbs = bc.cbs
    client._start_task_listener = lambda: None

    resp = MagicMock()
    resp.is_error, resp.status_code = False, 200
    resp.json = MagicMock(return_value={"sid": sid, "status": "initializing"})

    def post(url, json=None):
        for delay, data in events_during_post:
            fire = (lambda d=data: cbs[0]("ep", "rhapsody", "session_status", d))
            if delay:
                timer = threading.Timer(delay, fire)
                _TIMERS.append(timer)
                timer.start()
            else:
                fire()
        return resp

    client._http.post = post
    return client


def test_register_session_ignores_other_sessions_status(join_timers):
    """Another session's failed/ready event neither fails nor unblocks us."""
    client = _client_registering_as("s-b", [
        (0,   {"sid": "s-a", "status": "failed", "error": "not mine"}),
        (0,   {"sid": "s-a", "status": "ready"}),
        (0.2, {"sid": "s-b", "status": "ready"})])
    client.register_session(init_timeout=5)
    assert client.sid == "s-b"


def test_register_session_own_failure_raises(join_timers):
    client = _client_registering_as("s-b", [
        (0,   {"sid": "s-a", "status": "ready"}),
        (0.1, {"sid": "s-b", "status": "failed", "error": "boom"})])
    with pytest.raises(RuntimeError, match="boom"):
        client.register_session(init_timeout=5)


def test_register_session_other_ready_does_not_unblock():
    client = _client_registering_as("s-b", [(0, {"sid": "s-a", "status": "ready"})])
    with pytest.raises(RuntimeError, match="timed out"):
        client.register_session(init_timeout=0.5)


def test_register_session_sends_backend_kwargs(join_timers):
    """The client puts `backend_kwargs` into the register_session body."""
    client = _client_registering_as("s-b", [
        (0.05, {"sid": "s-b", "status": "ready"}),
    ])
    sent = []
    post = client._http.post
    client._http.post = lambda url, json=None: (sent.append(json),
                                                post(url, json=json))[1]
    client.register_session(backends=["dragon_v3"], init_timeout=5,
                            backend_kwargs=_WPN)
    assert sent[0]["backends"]       == ["dragon_v3"]
    assert sent[0]["backend_kwargs"] == _WPN


def test_register_session_sidless_status_accepted(join_timers):
    """An older endpoint sends session_status without sid: still accepted."""
    client = _client_registering_as("s-b", [(0.1, {"status": "ready"})])
    client.register_session(init_timeout=5)
    assert client.sid == "s-b"


def test_register_session_failed_post_unregisters_callback():
    """A failing POST must not leave the session_status callback behind."""
    client = _client_registering_as("s-b", [])
    removed = client._bc.removed

    def boom(url, json=None):
        raise RuntimeError("POST failed")

    client._http.post = boom
    with pytest.raises(RuntimeError, match="POST failed"):
        client.register_session(init_timeout=5)
    assert removed == ["session_status"]


def _ready_resp(sid, status="ready"):
    resp = MagicMock()
    resp.is_error, resp.status_code = False, 200
    resp.json = MagicMock(return_value={"sid": sid, "status": status})
    return resp


def test_reconnect_to_same_sid_keeps_completions():
    """Reconnecting to the session the client already holds keeps the
    completions received so far: a wait on them returns at once."""
    client = _client_registering_as("s-b", [])
    client._sid = "s-b"
    client._submitted.add("t.1")
    client._on_task_done(None, None, "task_status",
                         {"uid": "t.1", "state": "DONE", "sid": "s-b"})
    client._http.post = lambda url, json=None: _ready_resp("s-b")
    client.register_session(sid="s-b")
    assert client.wait_tasks(["t.1"], timeout=1)[0]["state"] == "DONE"


def test_switch_to_another_sid_fails_waits_on_old_tasks():
    """A switch to another session drops the old session's tasks: a
    blocked wait on them raises, and a new wait rejects them."""
    client = _client_registering_as("s-a", [])
    client._sid = "s-a"
    client._submitted.add("t.1")
    errors = []

    def _wait():
        try:
            client.wait_tasks(["t.1"], timeout=10)
        except RuntimeError as e:
            errors.append(e)

    waiter = threading.Thread(target=_wait)
    waiter.start()
    time.sleep(0.05)
    client._http.post = lambda url, json=None: _ready_resp("s-new")
    client.register_session()
    waiter.join(5)
    assert errors and "session changed" in str(errors[0])
    with pytest.raises(ValueError, match="unknown task UID"):
        client.wait_tasks(["t.1"])


def test_failed_init_unregisters_only_a_created_session(join_timers):
    """A session this call created is unregistered when its init fails or
    times out; one the caller reconnected to by sid is left alone."""
    for sid, events, expect_unreg in (
            (None,  [(0.05, {"sid": "s-b", "status": "failed",
                              "error": "boom"})], True),
            (None,  [], True),                           # timeout
            ("s-b", [(0.05, {"sid": "s-b", "status": "failed",
                              "error": "boom"})], False)):
        client = _client_registering_as("s-b", events)
        posts  = []
        orig   = client._http.post

        def _post(url, json=None, _orig=orig, _posts=posts):
            _posts.append(url)
            return _orig(url, json=json)

        client._http.post = _post
        with pytest.raises(RuntimeError, match="boom|timed out"):
            client.register_session(sid=sid, init_timeout=0.5)
        unregs = [u for u in posts if "unregister_session/s-b" in u]
        assert bool(unregs) == expect_unreg, (sid, events)
        _join_timers()


def test_client_poll_raises_on_failed_init():
    """The no-SSE poll raises on the failed-init 500 instead of taking it
    for ready; other statuses keep their meaning."""
    def _resp(status, detail=None):
        r = MagicMock(status_code=status)
        r.json = MagicMock(return_value={"detail": detail})
        return r

    http = MagicMock()
    http.get.side_effect = [_resp(409, "session is still initializing"),
                            _resp(500, "session init failed: no dragon")]
    rc = RhapsodyClient(http, '/rhapsody')
    rc._sid = 'sid.1'
    with patch('time.sleep'):
        with pytest.raises(RuntimeError, match="no dragon"):
            rc._poll_session_ready(timeout=5)
    assert http.get.call_count == 2

    http.get.side_effect = [_resp(500, "something else")]
    rc._poll_session_ready(timeout=5)          # unchanged: not init failure


def test_submit_8192_tasks_split_into_frames_under_the_cap():
    """Regression (overnight F2): 8192 tasks overran the 4 MiB frame in one
    8 MiB batch, the frame was dropped and the client hung.  Each batch is
    now sized by its packed bytes (str() undercounts non-ASCII text)."""
    import msgpack
    from radical.orbit import protocol
    bodies = []

    def _post(url, data=None, headers=None, **kw):
        bodies.append(data)
        n = len(msgpack.unpackb(data, raw=False)['tasks'])
        return MagicMock(is_error=False, status_code=200,
                         json=MagicMock(return_value=[{}] * n))

    http   = MagicMock()
    http.post = _post
    client = RhapsodyClient(http, '/rhapsody')
    client._sid = 'sid-rh'
    tasks  = [{'uid': f't.{i:05d}', 'executable': '/bin/echo',
               'arguments': ['ü' * 300]} for i in range(8192)]
    assert len(client.submit_tasks(tasks)) == 8192
    assert len(bodies) >= 2
    for body in bodies:
        req = protocol.make_request(
            'client', 'ep', 'POST', '/rhapsody/submit/sid-rh', body=body,
            headers={'Content-Type': 'application/msgpack'})
        assert len(protocol.pack_message(req)) <= protocol.FRAME_CAP


if __name__ == '__main__':
    pytest.main([__file__, '-v'])


def test_rhapsody_is_busy_while_a_task_is_not_terminal():
    session = RhapsodySession("test.busy")
    assert session.is_busy() is False
    session._tasks['t.1'] = {'uid': 't.1', 'state': 'DONE'}
    assert session.is_busy() is False
    session._tasks['t.2'] = {'uid': 't.2', 'state': 'RUNNING'}
    assert session.is_busy() is True


def test_rhapsody_client_register_session_passes_sid_and_ttl():
    from radical.orbit.plugin_rhapsody import RhapsodyClient
    http = MagicMock()
    http.post.return_value = MagicMock(
        is_error=False, json=lambda: {'sid': 's1', 'status': 'ready'})
    client = RhapsodyClient(http, '/rhapsody')
    client._start_task_listener = lambda: None
    client.register_session(sid='s1', ttl=7200)
    assert http.post.call_args.kwargs['json'] == {'sid': 's1', 'ttl': 7200,
                                                  'lifetime': 'ttl'}


def test_register_session_reconnect_to_failed_session_raises_at_once():
    """POST says 'failed' (reconnect to a failed session): raise the real
    error right away instead of waiting for an event that went out earlier."""
    client = _client_registering_as("s-b", [])
    resp = MagicMock()
    resp.is_error, resp.status_code = False, 200
    resp.json = MagicMock(return_value={"sid": "s-b", "status": "failed",
                                        "error": "dragon init boom"})
    client._http.post = lambda url, json=None: resp
    t0 = time.monotonic()
    with pytest.raises(RuntimeError, match="dragon init boom"):
        client.register_session(init_timeout=30)
    assert time.monotonic() - t0 < 5


# ---------------------------------------------------------------------------
# Session-scoped own callbacks of the client
# ---------------------------------------------------------------------------

def _bare_runtime(maxlen=1024):
    """A real EndpointRuntime registry and _on_event, with a real (not yet
    started) callback dispatcher and no transport."""
    from radical.orbit.runtime import EndpointRuntime
    from radical.orbit.runtime_support import CallbackDispatcher

    rt = EndpointRuntime.__new__(EndpointRuntime)
    rt._name      = 'consumer'
    rt._callbacks = {}
    rt._cb_lock   = threading.Lock()
    rt._broker_routes   = False
    rt._wire_count     = Counter()
    rt._held           = Counter()
    rt._subs_live      = True
    rt._conn_gen       = 0
    rt._emit      = MagicMock()
    rt._cb        = CallbackDispatcher(maxlen=maxlen)
    return rt


def _scoped_client(rt, sid, http=None):
    client = RhapsodyClient(http or MagicMock(), '/rhapsody',
                            broker_client=rt, endpoint_id='ep',
                            plugin_name='rhapsody')
    client._sid = sid
    return client


def _scopes(rt, fn=None):
    return {t: [s for cb, _, s in rt._callbacks.get(('ep', 'rhapsody', t), [])
                if fn is None or cb == fn]
            for t in ('task_status', 'task_status_batch', 'session_status')}


def _routed_runtime():
    """A bare runtime that learned session routing from topology as a
    real one does: the endpoint entry is what a runtime serving the real
    PluginRhapsody registers, the broker entry carries its caps (the only
    flag routing needs)."""
    from radical.orbit import protocol
    from radical.orbit.runtime import EndpointRuntime

    served = EndpointRuntime.__new__(EndpointRuntime)
    served._plugins = {'rhapsody': PluginRhapsody(FastAPI())}
    plugins = {d['name']: d for d in served._plugin_dicts()}

    rt = _bare_runtime()
    rt._topology, rt._topology_callbacks, rt._plugins = {}, [], {}
    rt._topology_ready = threading.Event()
    rt._on_topology(protocol.Topology(src='broker', participants={
        'broker': protocol.ParticipantInfo(
            role='broker', liveness='present',
            plugins={protocol.BROKER_CAPS: protocol.broker_caps_entry()}),
        'ep': protocol.ParticipantInfo(role='endpoint', liveness='present',
                                       plugins=plugins)}))
    assert rt._broker_routes
    return rt


def _sub_frames(rt):
    return [(m.kind, [(p.topic, p.session) for p in m.patterns])
            for m in (c.args[0] for c in rt._emit.call_args_list)
            if m.kind in ('subscribe', 'unsubscribe')]


def test_hold_own_releases_taken_holds_on_failure():
    """If a later hold fails, the holds already taken are released before
    the error propagates: no plain pattern stays held."""
    rt     = _routed_runtime()
    client = _scoped_client(rt, 'sid-a')
    client._start_task_listener()
    orig, n = rt.hold_subscription, []

    def _hold(*a):
        if n:
            raise RuntimeError('boom')
        n.append(a)
        return orig(*a)
    rt.hold_subscription = _hold
    rt._emit.reset_mock()
    with pytest.raises(RuntimeError, match='boom'):
        client._hold_own()
    assert not rt._held
    assert _sub_frames(rt) == [('subscribe',   [('task_status', None)]),
                               ('unsubscribe', [('task_status', None)])]


def test_own_callback_registered_during_switch_is_held():
    """A scoped own callback registered after the switch's holds were taken
    (before their release) holds its topic too, before it subscribes: its
    move is covered, and everything is released after the switch."""
    rt     = _routed_runtime()
    client = _scoped_client(rt, 'sid-a')
    client._start_task_listener()
    rt._emit.reset_mock()

    held = client._hold_own()                   # switch begins
    assert held == ['task_status', 'task_status_batch']
    client._register_own(MagicMock(), 'session_status', 'sid-a')  # racing
    assert held == ['task_status', 'task_status_batch', 'session_status']
    with client._cond:
        client._rescope_own('sid-b')
    client._release_own(held)                   # switch ends
    assert not rt._held and client._switch_held is None

    frames = _sub_frames(rt)
    ss = [f for f in frames if f[1][0][0] == 'session_status']
    assert ss == [('subscribe',   [('session_status', None)]),     # hold
                  ('subscribe',   [('session_status', 'sid-a')]),
                  ('subscribe',   [('session_status', 'sid-b')]),
                  ('unsubscribe', [('session_status', 'sid-a')]),
                  ('unsubscribe', [('session_status', None)])]     # release
    # after the switch, a registration takes no hold
    client._register_own(MagicMock(), 'other_topic', 'sid-b')
    assert not rt._held


def test_session_switch_routed_frame_order():
    """With broker routing on (learned from a real served-plugin
    topology), the client's own callbacks subscribe their sid at the
    broker, unscoped ones keep the plain pattern; a session switch holds
    the plain patterns from before the POST until the callbacks moved:
    Sub(plain), Sub(new), Unsub(old), Unsub(plain)."""
    rt   = _routed_runtime()
    resp = MagicMock()
    resp.is_error, resp.status_code = False, 200
    resp.json = MagicMock(return_value={'sid': 'sid-b', 'status': 'ready'})
    http    = MagicMock()
    at_post = []

    def _post(*a, **kw):
        at_post.extend(_sub_frames(rt))
        return resp
    http.post.side_effect = _post
    client = _scoped_client(rt, 'sid-a', http)
    client._start_task_listener()
    topics = ('task_status', 'task_status_batch')
    assert _sub_frames(rt) == [('subscribe', [(t, 'sid-a')]) for t in topics]
    client.register_notification_callback(MagicMock(), topic='task_status')
    assert _sub_frames(rt)[-1] == ('subscribe', [('task_status', None)])
    rt._emit.reset_mock()

    client._register_and_wait(None, 5, True, {}, threading.Event())
    assert at_post == [('subscribe', [('task_status_batch', None)])]
    assert _sub_frames(rt) == [
        ('subscribe',   [('task_status_batch', None)]),   # held
        ('subscribe',   [('task_status', 'sid-b')]),
        ('unsubscribe', [('task_status', 'sid-a')]),
        ('subscribe',   [('task_status_batch', 'sid-b')]),
        ('unsubscribe', [('task_status_batch', 'sid-a')]),
        ('unsubscribe', [('task_status_batch', None)])]   # released
    assert not rt._held


def test_client_scopes_its_own_callbacks_moves_and_drops_them():
    """_on_task_done and the session_status waiter are scoped to the sid;
    a session switch moves them (with the sid, in one _cond section, no
    frames sent); close() removes them.  Callbacks registered through
    register_notification_callback stay unscoped."""
    rt   = _bare_runtime()
    resp = MagicMock()
    resp.is_error, resp.status_code = False, 200
    resp.json = MagicMock(return_value={'sid': 'sid-b', 'status': 'ready'})
    http = MagicMock()
    http.post.return_value = resp
    rt.wait_for_listener = lambda timeout=None: True
    client = _scoped_client(rt, 'sid-a', http)
    client._start_task_listener()
    client._start_task_listener()               # once per client
    other = MagicMock()
    client.register_notification_callback(other, topic='task_status')
    assert _scopes(rt) == {'task_status': ['sid-a', None],
                           'task_status_batch': ['sid-a'],
                           'session_status': []}

    orig, calls = rt.rescope_callback, []

    def _spy(**kw):
        calls.append((client._sid, client._cond._is_owned()))
        return orig(**kw)

    rt.rescope_callback = _spy
    frames = rt._emit.call_count
    client.register_session()                   # status 'ready': no wait
    assert calls and set(calls) == {('sid-b', True)}
    assert _scopes(rt, client._on_task_done) == {
        'task_status': ['sid-b'], 'task_status_batch': ['sid-b'],
        'session_status': []}
    # the waiter (moved None -> sid-b) is gone again after the wait
    assert _scopes(rt)['session_status'] == []
    kinds = [type(c.args[0]).__name__
             for c in rt._emit.call_args_list[frames:]]
    assert kinds == ['Subscribe', 'Unsubscribe']   # the waiter only

    client._sid = None                          # nothing to POST on close
    client.close()
    assert _scopes(rt) == {'task_status': [None], 'task_status_batch': [],
                           'session_status': []}


def test_session_status_waiter_scoped_while_waiting():
    """While register_session waits, its waiter is scoped to the new sid:
    another session's status never reaches it (nor the queue)."""
    from radical.orbit import protocol

    rt   = _bare_runtime()
    resp = MagicMock()
    resp.is_error, resp.status_code = False, 200
    resp.json = MagicMock(return_value={'sid': 'sid-b',
                                        'status': 'initializing'})
    http = MagicMock()
    http.post.return_value = resp
    client = _scoped_client(rt, None, http)
    seen = []

    class _Outcomes(dict):
        def get(self, key, default=None):
            seen.append(_scopes(rt)['session_status'])
            for sid in ('sid-x', 'sid-b'):
                rt._on_event(protocol.Event(
                    src='ep', plugin='rhapsody', topic='session_status',
                    session=sid, seq=0, ts=0.0,
                    data={'sid': sid, 'status': 'ready'}))
            seen.append(rt._cb._q.qsize())
            return ('ready', '')

    rt.register_callback(endpoint_id='ep', plugin_name='rhapsody',
                         topic='session_status',
                         callback=client._on_task_done, session=None)
    client._own.append(['session_status', client._on_task_done, None])
    client._register_and_wait(None, 5, True, _Outcomes(), threading.Event())
    assert seen == [['sid-b'], 1]


def test_two_clients_one_runtime_no_foreign_queue_entries():
    """Two clients of different sessions on one runtime with a callback
    queue of 4 get interleaved bursts of both sessions: each event takes
    one queue entry (its own client's _on_task_done), none is dropped, and
    each client completes only its own tasks."""
    from radical.orbit import protocol

    rt      = _bare_runtime(maxlen=4)
    clients = []
    for sid in ('sid-a', 'sid-b'):
        c = _scoped_client(rt, sid)
        c._start_task_listener()
        clients.append(c)

    for i in range(2):
        for sid in ('sid-a', 'sid-b'):
            rt._on_event(protocol.Event(
                src='ep', plugin='rhapsody', topic='task_status',
                session=sid, seq=i, ts=0.0,
                data={'uid': f'task.{i}', 'state': 'DONE', 'sid': sid,
                      'return_value': sid}))
    assert rt._cb.dropped == 0 and rt._cb._q.qsize() == 4
    while rt._cb._q.qsize():
        fn, args = rt._cb._q.get_nowait()
        fn(*args)
    for c in clients:
        assert {u: t['return_value'] for u, t in c._completed.items()} \
            == {'task.0': c.sid, 'task.1': c.sid}


def test_close_keeps_the_subscription_others_rely_on():
    """Two clients and an unscoped backend callback share the task-topic
    patterns of one runtime.  After a fresh resync (the broker holds one
    copy per pattern), closing one client sends no unsubscribe for them:
    the other client and the backend still receive events."""
    from radical.orbit import protocol
    from radical.orbit.broker_events import EventRouter

    rt      = _bare_runtime()
    router  = EventRouter({}, lambda *a: None, MagicMock(), 8, lambda: None)
    clients = []
    for sid in ('sid-a', 'sid-b'):
        c = _scoped_client(rt, sid)
        c._start_task_listener()
        clients.append(c)
    backend = []
    clients[1].register_notification_callback(
        lambda *a: backend.append(a[3]['uid']), topic='task_status')

    rt._emit.reset_mock()
    router._subscriptions['consumer'] = []      # fresh registration
    rt._resync_subscriptions()

    def _apply():
        for c in rt._emit.call_args_list:
            msg = c.args[0]
            router.update_subscription(
                'consumer', {'patterns': [p.model_dump()
                                          for p in msg.patterns]},
                type(msg).__name__ == 'Subscribe')
        rt._emit.reset_mock()

    _apply()
    clients[0]._sid = None                      # nothing to POST on close
    clients[0].close()
    _apply()
    assert router._matches(router._subscriptions['consumer'],
                           'ep', 'rhapsody', 'task_status')
    rt._on_event(protocol.Event(src='ep', plugin='rhapsody',
                                topic='task_status', session='sid-b',
                                seq=0, ts=0.0,
                                data={'uid': 't.1', 'state': 'DONE',
                                      'sid': 'sid-b'}))
    while rt._cb._q.qsize():
        fn, args = rt._cb._q.get_nowait()
        fn(*args)
    assert 't.1' in clients[1]._completed and backend == ['t.1']


def test_client_works_with_a_base_contract_broker_client():
    """A broker client with only the base contract (no session=, no
    rescope_callback) gets the unscoped registrations of before."""
    class _Base:
        def __init__(self):
            self.regs = []

        def wait_for_listener(self, timeout=None):
            return True

        def register_callback(self, endpoint_id=None, plugin_name=None,
                              topic=None, callback=None):
            self.regs.append((topic, callback))

        def unregister_callback(self, endpoint_id=None, plugin_name=None,
                                topic=None, callback=None):
            self.regs = [r for r in self.regs if r != (topic, callback)]

    bc   = _Base()
    resp = MagicMock()
    resp.is_error, resp.status_code = False, 200
    resp.json = MagicMock(return_value={'sid': 'sid-b', 'status': 'ready'})
    http = MagicMock()
    http.post.return_value = resp
    client = _scoped_client(bc, 'sid-a', http)
    client._start_task_listener()
    client.register_session()
    assert client.sid == 'sid-b'
    assert sorted(t for t, _ in bc.regs) == ['task_status',
                                             'task_status_batch']
    client._sid = None
    client.close()
    assert bc.regs == []


def test_rescope_own_is_all_or_nothing():
    """If moving one of the client's callbacks fails, the ones moved are
    moved back before the error propagates."""
    rt     = _bare_runtime()
    client = _scoped_client(rt, 'sid-a')
    client._start_task_listener()
    orig, n = rt.rescope_callback, [0]

    def _flaky(**kw):
        n[0] += 1
        if n[0] == 2 and kw['new_session'] == 'sid-b':
            raise RuntimeError('rescope failed')
        return orig(**kw)

    rt.rescope_callback = _flaky
    with pytest.raises(RuntimeError, match='rescope failed'):
        with client._cond:
            client._rescope_own('sid-b')
    assert _scopes(rt, client._on_task_done) == {
        'task_status': ['sid-a'], 'task_status_batch': ['sid-a'],
        'session_status': []}
    assert [r[2] for r in client._own] == ['sid-a', 'sid-a']


def test_same_sid_reconnect_keeps_own_callbacks_a_switch_moves_them():
    """A reconnect to the same sid (#142) neither moves nor re-registers the
    client's own task callbacks and keeps its completions; a sid change
    moves them with the sid."""
    rt   = _bare_runtime()
    rt.wait_for_listener = lambda timeout=None: True
    resp = MagicMock()
    resp.is_error, resp.status_code = False, 200
    http = MagicMock()
    http.post.return_value = resp
    client = _scoped_client(rt, 'sid-a', http)
    client._start_task_listener()
    client._completed['t.1'] = {'uid': 't.1', 'state': 'DONE'}
    moved = []
    orig  = rt.rescope_callback

    def _spy(**kw):
        moved.append((kw['callback'], kw['session'], kw['new_session']))
        return orig(**kw)

    rt.rescope_callback = _spy
    resp.json = MagicMock(return_value={'sid': 'sid-a', 'status': 'ready'})
    client.register_session(sid='sid-a')
    assert [m for m in moved if m[0] == client._on_task_done] == []
    assert 't.1' in client._completed
    assert _scopes(rt, client._on_task_done)['task_status'] == ['sid-a']

    resp.json = MagicMock(return_value={'sid': 'sid-c', 'status': 'ready'})
    client.register_session()
    assert sorted(m[1:] for m in moved if m[0] == client._on_task_done) \
        == [('sid-a', 'sid-c')] * 2
    assert client._completed == {}
    assert _scopes(rt, client._on_task_done) == {
        'task_status': ['sid-c'], 'task_status_batch': ['sid-c'],
        'session_status': []}


# ---------------------------------------------------------------------------
# Finished tasks are released: a long-lived session stays bounded
# ---------------------------------------------------------------------------

class _RhStateManager:
    '''rhapsody's (0.7.0) wait-future bookkeeping: one future per uid,
    popped and resolved with the task itself when the task finishes; a
    future created for a task already terminal is resolved at once and
    never popped.'''

    def __init__(self):
        self._task_futures = {}

    def get_wait_future(self, uid, task):
        if uid not in self._task_futures:
            fut = asyncio.get_running_loop().create_future()
            self._task_futures[uid] = fut
            if task.state in ('DONE', 'FAILED', 'CANCELED'):
                fut.set_result(task)
        return self._task_futures[uid]

    def finish(self, task):
        task.state = 'DONE'
        fut = self._task_futures.pop(task.uid, None)
        if fut is not None and not fut.done():
            fut.set_result(task)


class _Task:
    '''A weakref-able task.'''

    def __init__(self, uid, state='DONE'):
        self.uid, self.state = uid, state

    def get(self, key, default=None):
        return getattr(self, key, default)

    def to_dict(self):
        return {'uid': self.uid, 'state': self.state, 'return_value': 1}


@pytest.mark.asyncio
async def test_finished_tasks_are_released_after_the_retention(monkeypatch):
    '''Notified terminal tasks leave the running map at once and the finished
    map after FINISHED_RETAIN_S; state dedup entries go with them.'''
    import radical.orbit.plugin_rhapsody as pr

    session, futs = _watched_session('test.release')
    tasks = [_done_task(f'task.r{i:04d}', i) for i in range(500)]
    for t in tasks:
        session._tasks[t.uid] = t
        session._on_task_state_change(t, 'RUNNING')
    assert len(session._notified_states) == 500

    session._watch_batch(tasks)
    for fut in futs.values():
        fut.set_result(None)
    await _ticks()

    assert session._tasks == {}
    assert session._notified_states == {}
    assert len(session._finished) == 500
    assert session.is_busy() is False
    session._check_initialized = lambda: None
    assert (await session.get_task('task.r0000'))['uid'] == 'task.r0000'

    # a finished task is not cancelled on the backend again
    backend = MagicMock(cancel_task=AsyncMock())
    session._rh_session.backends = {'b': backend}
    tasks[0].get = lambda key, default=None: 'b' if key == 'backend' else default
    await session._cancel_one('task.r0000')
    backend.cancel_task.assert_not_called()

    # a reused uid moves to the back: it does not shield older entries
    session._tasks['task.r0000'] = tasks[0]
    session._release('task.r0000', tasks[0])
    assert next(reversed(session._finished)) == 'task.r0000'

    # the first run of a resubmitted uid does not release the second
    again = _done_task('task.r0001', 0)
    session._tasks['task.r0001'] = again
    session._release('task.r0001', tasks[1])
    assert session._tasks['task.r0001'] is again

    monkeypatch.setattr(pr, 'FINISHED_RETAIN_S', 0.0)
    session._expire()
    assert len(session._finished) == 0
    with pytest.raises(HTTPException) as e:
        await session.get_task('task.r0000')
    assert e.value.status_code == 404 and 'kept for' in e.value.detail


@pytest.mark.asyncio
async def test_watch_batch_frees_finished_tasks_while_a_straggler_runs(
        monkeypatch):
    '''100 tasks finishing in one wakeup are freed past the retention while
    a straggler of the same batch still runs: neither the watcher nor the
    futures rhapsody resolved with them keep them alive.'''
    import gc
    import weakref
    import radical.orbit.plugin_rhapsody as pr

    monkeypatch.setattr(pr, 'FINISHED_RETAIN_S', 0.0)
    session, _ = _watched_session('test.straggler')
    mgr = _RhStateManager()
    session._rh_session._state_manager = mgr

    tasks     = [_Task(f'task.s{i:03d}') for i in range(100)]
    straggler = _Task('task.slow', state='RUNNING')
    for t in tasks + [straggler]:
        session._tasks[t.uid] = t
    refs = [weakref.ref(t) for t in tasks]

    session._watch_batch(tasks + [straggler])
    for t in tasks:                       # all in one wakeup
        mgr.finish(t)
    del t, tasks
    await _ticks()
    session._expire()
    gc.collect()

    assert not mgr._task_futures['task.slow'].done()  # still running
    assert sum(r() is not None for r in refs) == 0
    assert list(session._tasks) == ['task.slow']


@pytest.mark.asyncio
async def test_resubmitted_uid_does_not_reuse_a_stale_future():
    '''A task that finished before its watch attached leaves a resolved
    future in rhapsody's state manager; a resubmit of its uid must not
    attach to it, or the new run is never notified terminal.'''
    session, _ = _watched_session('test.stale')
    mgr = _RhStateManager()
    session._rh_session._state_manager = mgr

    first = _Task('task.x')                         # finished before watch
    session._tasks['task.x'] = first
    session._watch_batch([first])
    assert mgr._task_futures['task.x'].result() is first

    # resubmitted before the first run's callback ran
    again = _Task('task.x', state='RUNNING')
    session._tasks['task.x'] = again
    session._watch_batch([again])
    await _ticks()
    assert session._tasks['task.x'] is again        # not released early
    assert not any('error' in t for f in _sent_frames(session) for t in f)

    mgr.finish(again)
    await _ticks()
    assert 'task.x' not in session._tasks
    assert session._finished['task.x'][0] is again
    assert [t['state'] for f in _sent_frames(session) for t in f] \
        == ['DONE', 'DONE']


@pytest.mark.asyncio
async def test_early_finished_task_is_not_pinned_by_rhapsodys_future(
        monkeypatch):
    '''A task that finished before its watch attached leaves a resolved
    future in rhapsody's state manager; once the task is notified that
    future is dropped, so the released task is freed.'''
    import gc
    import weakref
    import radical.orbit.plugin_rhapsody as pr

    monkeypatch.setattr(pr, 'FINISHED_RETAIN_S', 0.0)
    session, _ = _watched_session('test.early')
    mgr = _RhStateManager()
    session._rh_session._state_manager = mgr

    early = _Task('task.e')
    session._tasks['task.e'] = early
    ref = weakref.ref(early)
    session._watch_batch([early])
    del early
    await _ticks()
    session._expire()
    gc.collect()

    assert mgr._task_futures == {}
    assert ref() is None


def test_client_poll_wait_fails_on_a_session_switch():
    '''A poll wait does not record its old session's results into the
    session the client switched to meanwhile.'''
    client = _make_rhapsody_client()
    client._submitted.add('task.a')

    def _post(url, json=None):
        assert 'sid-rh' in url
        client._sid = 'sid-new'                 # another thread switched
        return _resp([{'uid': 'task.a', 'state': 'DONE'}])

    client._http.post = _post
    with pytest.raises(RuntimeError, match='session changed'):
        client.wait_tasks(['task.a'])
    assert client._completed == {}


@pytest.mark.asyncio
async def test_finished_task_expires_without_further_completions():
    '''An idle session honours the window too: a lookup expires.'''
    import radical.orbit.plugin_rhapsody as pr

    session = RhapsodySession('test.idle')
    session._check_initialized = lambda: None
    session._finished['task.old'] = (
        _done_task('task.old', 1),
        time.monotonic() - pr.FINISHED_RETAIN_S - 1)

    with pytest.raises(HTTPException) as e:
        await session.get_task('task.old')
    assert e.value.status_code == 404
    assert (await session.list_tasks()) == {'tasks': []}


def test_late_running_callback_after_release_records_nothing():
    '''A RUNNING callback for a task already released adds no dedup entry;
    a resubmitted uid (another task object) still notifies.'''
    session, _ = _watched_session('test.late')
    old = _Task('task.l')
    session._tasks['task.l'] = old
    session._release('task.l', old)

    session._on_task_state_change(old, 'RUNNING')
    assert session._notified_states == {}

    new = _Task('task.l', state='RUNNING')
    session._tasks['task.l'] = new
    session._on_task_state_change(new, 'RUNNING')
    assert session._notified_states == {'task.l': 'RUNNING'}


def _deliver(client, uid):
    client._on_task_done(None, None, 'task_status',
                         {'uid': uid, 'state': 'DONE', 'sid': 'sid-rh'})


def _sse_client():
    client = _make_rhapsody_client()
    client._bc, client._endpoint_id, client._plugin_name = \
        MagicMock(), 'ep', 'rhapsody'
    return client


def test_client_completions_expire():
    '''Completions older than FINISHED_RETAIN_S are dropped, oldest first;
    a later wait on one fails instead of blocking.'''
    import radical.orbit.plugin_rhapsody as pr

    client = _sse_client()
    client._submitted.update(['task.old', 'task.new'])
    _deliver(client, 'task.old')
    client._arrived['task.old'] = time.monotonic() - pr.FINISHED_RETAIN_S - 1
    _deliver(client, 'task.new')

    assert set(client._completed) == {'task.new'}
    assert set(client._arrived) == {'task.new'}
    assert client._submitted == set()                  # completed uids leave
    with pytest.raises(ValueError, match='completed more than'):
        client.wait_tasks(['task.old'])


def test_client_wait_keeps_a_result_that_expires_while_another_is_outstanding():
    '''A wait on [A, B] keeps A's result although A expires from the
    accumulator while the wait still waits for B.'''
    import radical.orbit.plugin_rhapsody as pr

    client = _sse_client()
    client._submitted.update(['task.a', 'task.b'])
    _deliver(client, 'task.a')

    entered = threading.Event()
    real    = client._cond.wait

    def _wait_once(timeout=None):             # signal the first block only
        client._cond.wait = real
        entered.set()
        return real(timeout)

    client._cond.wait = _wait_once
    out = []
    waiter = threading.Thread(
        target=lambda: out.append(client.wait_tasks(['task.a', 'task.b'],
                                                    timeout=10)))
    waiter.start()
    assert entered.wait(5)
    with client._cond:
        client._arrived['task.a'] = \
            time.monotonic() - pr.FINISHED_RETAIN_S - 1
    _deliver(client, 'task.b')                # expires A, completes B
    waiter.join(5)

    assert 'task.a' not in client._completed
    assert [t['uid'] for t in out[0]] == ['task.a', 'task.b']
    assert all(t['state'] == 'DONE' for t in out[0])


def test_client_resubmitted_uid_waits_for_the_new_run():
    '''Resubmitting a uid forgets its previous result.'''
    client = _sse_client()
    client._submitted.add('task.re')
    _deliver(client, 'task.re')
    assert 'task.re' in client._completed

    client._http.post.return_value.json.return_value = \
        [{'uid': 'task.re', 'state': 'NEW'}]
    client.submit_tasks([{'uid': 'task.re', 'executable': '/bin/true'}])
    assert 'task.re' not in client._completed
    assert 'task.re' not in client._arrived
    assert client.wait_tasks(['task.re'], timeout=0.05) == \
        [{'uid': 'task.re', 'state': 'UNKNOWN'}]


def _resp(body, status_code=200):
    r = MagicMock(is_error=status_code >= 400, status_code=status_code,
                  text=json.dumps(body))
    r.json = MagicMock(return_value=body)
    return r


def test_client_poll_wait_keeps_early_results_and_raises_for_released():
    '''Without SSE, a result is kept for the wait as soon as a poll returns
    it and later polls ask only for outstanding uids, so a result the
    endpoint released meanwhile is not lost; an outstanding uid the
    endpoint does not know raises instead of a short answer.'''
    client = _make_rhapsody_client()
    client._submitted.update(['task.a', 'task.b'])
    asked = []

    def _post(url, json=None):
        asked.append(list(json['uids']))
        if len(asked) == 1:
            return _resp([{'uid': 'task.a', 'state': 'DONE'},
                          {'uid': 'task.b', 'state': 'RUNNING'}])
        return _resp([{'uid': 'task.b', 'state': 'DONE'}])   # A released

    client._http.post = _post
    with patch('time.sleep'):
        out = client.wait_tasks(['task.a', 'task.b'])
    assert asked == [['task.a', 'task.b'], ['task.b']]
    assert [(t['uid'], t['state']) for t in out] == \
        [('task.a', 'DONE'), ('task.b', 'DONE')]

    # completed uids leave _submitted, and a later wait is served from the
    # accumulator without a poll
    assert client._submitted == set()
    assert client.wait_tasks(['task.a']) == out[:1] and len(asked) == 2

    client._submitted.update(['task.c', 'task.d', 'task.e'])
    client._http.post = lambda url, json=None: \
        _resp([{'uid': 'task.c', 'state': 'DONE'}])
    with pytest.raises(ValueError, match=r"not found.*task\.d"):
        client.wait_tasks(['task.c', 'task.d'])

    client._http.post = lambda url, json=None: \
        _resp({'detail': 'none of the requested tasks found'}, 404)
    with pytest.raises(ValueError, match='not found'):
        client.wait_tasks(['task.d'])

    client._http.post = lambda url, json=None: \
        _resp({'detail': 'session gone'}, 404)    # not a task answer
    with pytest.raises(RuntimeError, match='HTTP 404'):
        client.wait_tasks(['task.e'])


def test_pickle_cache_keeps_functions_only():
    '''Per-task arguments differ, so caching them grows with every task.'''
    import base64
    import cloudpickle

    def enc(obj):
        return 'cloudpickle::' + base64.b64encode(
            cloudpickle.dumps(obj)).decode('ascii')

    session = RhapsodySession('test.pickle')
    fn = enc(len)
    for i in range(100):
        td = session._deserialize_task(
            {'function': fn, 'args': enc((i,)),
             '_pickled_fields': ['function', 'args']})
        assert td['args'] == (i,) and td['function'] is len
    assert list(session._pickle_cache) == [fn[len('cloudpickle::'):]]
