"""Tests for :class:`radical.orbit.broker.Broker`.

The suite drives the broker two ways, matching how the code is reached in
production:

* Through its app with the Starlette ``TestClient`` (register handshake +
  token gate over a real WS), and
* By direct method calls with a lightweight ``FakeWS`` where timing/teardown
  can't be expressed through the client (drop/grace/reap).

No test sleeps for more than ~1 s; liveness knobs are injected tiny.
"""

import asyncio
import json
import threading
import time

from unittest.mock import MagicMock

import pytest

from starlette.websockets import WebSocketDisconnect
from fastapi.testclient   import TestClient

from radical.orbit import protocol


# ---------------------------------------------------------------------------
# Fixtures + helpers
# ---------------------------------------------------------------------------

import subprocess


def _have_openssl() -> bool:
    try:
        subprocess.run(['openssl', 'version'], check=True, capture_output=True)
        return True
    except (FileNotFoundError, subprocess.CalledProcessError):
        return False


@pytest.fixture
def self_signed(tmp_path):
    if not _have_openssl():
        pytest.skip("openssl not available")
    import os
    cert = tmp_path / 'cert.pem'
    key  = tmp_path / 'key.pem'
    subprocess.run(
        ['openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes',
         '-keyout', str(key), '-out', str(cert),
         '-days', '1', '-subj', '/CN=localhost'],
        check=True, capture_output=True)
    os.chmod(key, 0o600)
    return cert, key


@pytest.fixture
def make_broker(self_signed, tmp_path, monkeypatch):
    """Factory: build a Broker with tmp resolver paths and tiny timers.

    Returns the *unstarted* broker — direct-method tests call
    ``await broker.startup()`` / ``await broker.shutdown()`` themselves so
    they own the loop; TestClient tests let the app lifespan do it.
    """
    from radical.orbit import utils
    monkeypatch.setattr(utils, 'TOKEN_FILE', tmp_path / 'broker.token')

    cert, key = self_signed

    _TUNING_KEYS = ('ping_interval', 'ping_timeout', 'grace', 'call_cap',
                    'call_timeout', 'reap_interval', 'event_queue', 'frame_cap')

    def _build(**kwargs):
        from radical.orbit.broker import Broker, BrokerTuning
        # Tiny liveness timers by default; tunable kwargs route to BrokerTuning.
        tuning = BrokerTuning(ping_timeout=0.05, grace=0.05)
        for _k in list(kwargs):
            if _k in _TUNING_KEYS:
                setattr(tuning, _k, kwargs.pop(_k))
        defaults = dict(cert=str(cert), key=str(key), auth=False, tuning=tuning)
        defaults.update(kwargs)
        return Broker(**defaults)

    return _build


class FakeWS:
    """A minimal transport stand-in: records sent frames, notes a close."""

    def __init__(self):
        self.sent   = []
        self.closed = None

    async def send_bytes(self, data: bytes) -> None:
        self.sent.append(data)

    async def close(self, code: int = 1000) -> None:
        self.closed = code

    def msgs(self):
        return [protocol.parse_message(d) for d in self.sent]


def _register_msg(name, plugins=None, credential=None, resume_key=None,
                  role='endpoint'):
    return protocol.Register(
        src=name, role=role, plugins=plugins or [],
        identity=protocol.Identity(name=name, credential=credential,
                                   resume_key=resume_key))


async def _register(broker, name, ws, **kw):
    return await broker._register(ws, _register_msg(name, **kw))


def _event_bytes(src, plugin, topic, session=None, data=None):
    ev = protocol.Event(src=src, plugin=plugin, topic=topic, session=session,
                        ts=0.0, seq=0, data=data or {})
    return protocol.pack_message(ev)


def _subscribe_bytes(src, patterns):
    sub = protocol.Subscribe(
        src=src, patterns=[protocol.SubscribePattern(**p) for p in patterns])
    return protocol.pack_message(sub)


# ---------------------------------------------------------------------------
# Registration + topology (TestClient — real WS handshake)
# ---------------------------------------------------------------------------

def test_register_happy_path_ack_and_topology(make_broker):
    broker = make_broker()
    with TestClient(broker.app) as client:
        with client.websocket_connect("/register") as ws:
            ws.send_bytes(protocol.pack_message(
                _register_msg("e1", plugins=[{"name": "sysinfo"}])))

            ack = protocol.parse_message(ws.receive_bytes())
            assert ack.kind == 'register_ack'
            assert ack.ok is True
            assert ack.resume_key           # minted, non-empty

            topo = protocol.parse_message(ws.receive_bytes())
            assert topo.kind == 'topology'
            assert 'e1'     in topo.participants
            assert 'broker' in topo.participants           # broker is a participant
            assert topo.participants['e1'].liveness == 'present'
            assert 'sysinfo' in topo.participants['e1'].plugins


def test_first_frame_not_register_is_rejected(make_broker):
    broker = make_broker()
    with TestClient(broker.app) as client:
        with client.websocket_connect("/register") as ws:
            # An event as the first frame -> handler returns -> socket closes.
            ws.send_bytes(_event_bytes("e1", "p", "t"))
            with pytest.raises(WebSocketDisconnect):
                ws.receive_bytes()


# ---------------------------------------------------------------------------
# Token gate
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_token_gate_rejects_bad_and_missing(make_broker):
    broker = make_broker(auth=True, token='sekret')
    await broker.startup()
    try:
        ws_bad = FakeWS()
        ok, name = await _register(broker, 'e1', ws_bad, credential='wrong')
        assert ok is False and name is None
        assert ws_bad.msgs()[0].reason == 'invalid-credential'

        ws_missing = FakeWS()
        ok, _ = await _register(broker, 'e1', ws_missing, credential=None)
        assert ok is False

        ws_good = FakeWS()
        ok, name = await _register(broker, 'e1', ws_good, credential='sekret')
        assert ok is True and name == 'e1'
        assert broker.registry['e1'] is ws_good
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_auth_disabled_accepts_no_credential(make_broker):
    broker = make_broker(auth=False)
    await broker.startup()
    try:
        ws = FakeWS()
        ok, name = await _register(broker, 'e1', ws, credential=None)
        assert ok is True and name == 'e1'
    finally:
        await broker.shutdown()


# ---------------------------------------------------------------------------
# Resume key: replace vs name-in-use
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_resume_key_replaces_and_old_socket_teardown_noops(make_broker):
    broker = make_broker()
    await broker.startup()
    try:
        ws1 = FakeWS()
        ok, _ = await _register(broker, 'e1', ws1)
        key = protocol.parse_message(ws1.sent[0]).resume_key

        ws2 = FakeWS()
        ok, _ = await _register(broker, 'e1', ws2, resume_key=key)
        assert ok is True
        assert broker.registry['e1'] is ws2
        await asyncio.sleep(0)                 # let the old-socket close run
        assert ws1.closed == 1000

        # The replaced socket's teardown must no-op via the guard.
        await broker._on_socket_drop('e1', ws1, clean=False)
        assert broker.registry['e1'] is ws2
        assert broker._liveness['e1'] == 'present'
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_keyless_reregister_within_grace_is_name_in_use(make_broker):
    broker = make_broker()
    await broker.startup()
    try:
        ws1 = FakeWS()
        await _register(broker, 'e1', ws1)

        ws2 = FakeWS()
        ok, name = await _register(broker, 'e1', ws2)     # no resume_key
        assert ok is False and name is None
        assert protocol.parse_message(ws2.sent[0]).reason == 'name-in-use'
        assert broker.registry['e1'] is ws1
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_name_frees_after_lost_and_new_key_minted(make_broker):
    broker = make_broker()
    await broker.startup()
    try:
        ws1 = FakeWS()
        await _register(broker, 'e1', ws1)
        key1 = protocol.parse_message(ws1.sent[0]).resume_key

        await broker._on_socket_drop('e1', ws1, clean=False)   # -> suspect
        broker._fire_lost('e1', ws1)                           # -> lost
        await asyncio.sleep(0)
        assert 'e1' not in broker.registry

        ws2 = FakeWS()
        ok, _ = await _register(broker, 'e1', ws2)             # fresh, no key
        assert ok is True
        key2 = protocol.parse_message(ws2.sent[0]).resume_key
        assert key2 and key2 != key1
    finally:
        await broker.shutdown()


# ---------------------------------------------------------------------------
# Request / response routing
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_request_routing_overwrites_client_src(make_broker):
    broker = make_broker()
    await broker.startup()
    try:
        ws1, ws2 = FakeWS(), FakeWS()
        await _register(broker, 'e1', ws1)
        await _register(broker, 'e2', ws2)
        ws2.sent.clear()

        # Client lies about src; broker must overwrite it with 'e1'.
        req = protocol.make_request('LIAR', 'e2', 'GET', '/x')
        await broker._route_frame('e1', protocol.pack_message(req))

        fwd = ws2.msgs()[0]
        assert fwd.kind == 'request'
        assert fwd.src  == 'e1'                          # overwritten
        call = broker._calls[req.corr_id]
        assert (call.src, call.dst, call.future) == ('e1', 'e2', None)
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_forwarded_call_table_cap_fast_fails_503(make_broker):
    from radical.orbit.broker import _Call
    broker = make_broker()
    await broker.startup()
    try:
        ws1, ws2 = FakeWS(), FakeWS()
        await _register(broker, 'e1', ws1)
        await _register(broker, 'e2', ws2)
        ws1.sent.clear()
        ws2.sent.clear()

        # Fill the forwarded-call table to the ceiling.
        cap = broker._forwarded_call_cap
        for i in range(cap):
            broker._calls['fill-%d' % i] = _Call('e1', 'e2', None, 1e9)
        assert len(broker._calls) == cap

        req = protocol.make_request('e1', 'e2', 'GET', '/x')
        await broker._route_frame('e1', protocol.pack_message(req))

        # 503 back to the requester, dst never received the frame, no growth.
        resp = ws1.msgs()[0]
        assert resp.kind == 'response' and resp.status == 503
        assert resp.corr_id == req.corr_id
        assert dict(resp.headers).get('retry-after') == '1'
        assert not ws2.sent                             # not forwarded to dst
        assert len(broker._calls) == cap                # table did not grow
        assert req.corr_id not in broker._calls
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_request_to_unknown_dst_gets_502(make_broker):
    broker = make_broker()
    await broker.startup()
    try:
        ws1 = FakeWS()
        await _register(broker, 'e1', ws1)
        ws1.sent.clear()

        req = protocol.make_request('e1', 'ghost', 'GET', '/x')
        await broker._route_frame('e1', protocol.pack_message(req))

        resp = ws1.msgs()[0]
        assert resp.kind == 'response' and resp.status == 502
        assert resp.corr_id == req.corr_id
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_response_forwards_to_peer(make_broker):
    broker = make_broker()
    await broker.startup()
    try:
        ws1, ws2 = FakeWS(), FakeWS()
        await _register(broker, 'e1', ws1)
        await _register(broker, 'e2', ws2)

        req = protocol.make_request('e1', 'e2', 'GET', '/x')
        await broker._route_frame('e1', protocol.pack_message(req))
        ws1.sent.clear()

        resp = protocol.Response(src='e2', dst='e1', status=200,
                                corr_id=req.corr_id, body=b'ok')
        await broker._route_frame('e2', protocol.pack_message(resp))

        got = ws1.msgs()[0]
        assert got.kind == 'response' and got.status == 200
        assert req.corr_id not in broker._calls           # in-flight entry popped
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_response_to_broker_resolves_pending(make_broker):
    broker = make_broker()
    await broker.startup()
    try:
        ws2 = FakeWS()
        await _register(broker, 'e2', ws2)
        ws2.sent.clear()

        task = asyncio.ensure_future(broker.caller.call('e2', 'GET', '/p'))
        await asyncio.sleep(0)                            # let call() send
        sent = ws2.msgs()[0]
        assert sent.kind == 'request' and sent.src == 'broker'

        resp = protocol.Response(src='e2', dst='broker', status=201,
                                corr_id=sent.corr_id, body=b'done')
        await broker._route_frame('e2', protocol.pack_message(resp))
        out = await asyncio.wait_for(task, timeout=1.0)
        assert out['status'] == 201
    finally:
        await broker.shutdown()


# ---------------------------------------------------------------------------
# Fast-fail on lost
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_lost_fastfails_endpoint_and_broker_inflight(make_broker):
    broker = make_broker()
    await broker.startup()
    try:
        ws1, ws2 = FakeWS(), FakeWS()
        await _register(broker, 'e1', ws1)
        await _register(broker, 'e2', ws2)

        # Endpoint-owned inflight: e1 -> e2.
        req = protocol.make_request('e1', 'e2', 'GET', '/x')
        await broker._route_frame('e1', protocol.pack_message(req))
        ws1.sent.clear()

        # Broker-owned inflight: broker -> e2.
        task = asyncio.ensure_future(broker.caller.call('e2', 'GET', '/y'))
        await asyncio.sleep(0)

        broker._fire_lost('e2', ws2)                      # e2 declared lost
        await asyncio.sleep(0)

        got = ws1.msgs()[0]
        assert got.kind == 'response' and got.status == 504
        assert got.corr_id == req.corr_id

        out = await asyncio.wait_for(task, timeout=1.0)
        assert out['status'] == 504
        assert 'e2' not in broker.registry
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_call_cap_raises_synchronously(make_broker):
    from radical.orbit.broker import _Call
    broker = make_broker(call_cap=2)
    await broker.startup()
    try:
        ws2 = FakeWS()
        await _register(broker, 'e2', ws2)
        loop = asyncio.get_running_loop()
        # Fill the cap with broker-originated (future-bearing) calls.
        broker._calls['a'] = _Call('broker', 'e2', loop.create_future(), 1e9)
        broker._calls['b'] = _Call('broker', 'e2', loop.create_future(), 1e9)
        with pytest.raises(RuntimeError):
            await broker.caller.call('e2', 'GET', '/x')
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_call_threadsafe_roundtrips(make_broker):
    broker = make_broker()
    await broker.startup()
    try:
        ws2 = FakeWS()
        await _register(broker, 'e2', ws2)
        ws2.sent.clear()

        holder = {}

        def worker():
            cfut = broker.caller.call_threadsafe('e2', 'GET', '/p')
            holder['r'] = cfut.result(timeout=2.0)

        t = threading.Thread(target=worker)
        t.start()

        # Drive the routing loop until the call has been sent.
        for _ in range(200):
            await asyncio.sleep(0.005)
            if ws2.sent:
                break
        sent = ws2.msgs()[0]
        resp = protocol.Response(src='e2', dst='broker', status=200,
                                corr_id=sent.corr_id, body=b'k')
        await broker._route_frame('e2', protocol.pack_message(resp))

        for _ in range(200):
            await asyncio.sleep(0.005)
            if 'r' in holder:
                break
        t.join(timeout=2.0)
        assert holder['r']['status'] == 200
    finally:
        await broker.shutdown()


# ---------------------------------------------------------------------------
# Events: seq stamping, subscribe filtering, backpressure, tap
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_event_seq_stamping_session_and_global(make_broker):
    broker = make_broker()
    await broker.startup()
    try:
        cons = FakeWS()
        await _register(broker, 'c1', cons)
        broker._events.update_subscription('c1', {'patterns': [{}]}, True)
        cons.sent.clear()

        await broker._route_frame('e1', _event_bytes('e1', 'p', 't', session='s'))
        await broker._route_frame('e1', _event_bytes('e1', 'p', 't', session='s'))
        await broker._route_frame('e1', _event_bytes('e1', 'p', 't'))  # session-less
        await broker._route_frame('e1', _event_bytes('e1', 'p', 't'))
        await asyncio.sleep(0.02)

        evs = cons.msgs()
        per_session = [e.seq for e in evs if e.session == 's']
        global_seq  = [e.seq for e in evs if e.session is None]
        assert per_session == [0, 1]
        assert global_seq  == [0, 1]
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_event_session_seq_keyed_by_src_plugin_session(make_broker):
    """The session seq is numbered per (src, plugin, session): two plugins'
    'default' sessions and one sid on two endpoints are independent."""
    broker = make_broker()
    await broker.startup()
    try:
        cons = FakeWS()
        await _register(broker, 'c1', cons)
        broker._events.update_subscription('c1', {'patterns': [{}]}, True)
        cons.sent.clear()

        for src, plugin, sid in [('e1', 'psij', 'default'),
                                 ('e1', 'rh',   'default'),
                                 ('e1', 'psij', 'default'),
                                 ('e1', 'rh',   'sid-x'),
                                 ('e2', 'rh',   'sid-x'),
                                 ('e1', 'rh',   'sid-x')]:
            await broker._route_frame(
                src, _event_bytes(src, plugin, 't', session=sid))
        await asyncio.sleep(0.02)

        # each stream counts on its own, consecutively; a new stream starts
        # at the broker-wide high-water mark (not at 0)
        got = [(e.src, e.plugin, e.session, e.seq) for e in cons.msgs()]
        assert got == [('e1', 'psij', 'default', 0),
                       ('e1', 'rh',   'default', 1),
                       ('e1', 'psij', 'default', 1),
                       ('e1', 'rh',   'sid-x',   2),
                       ('e2', 'rh',   'sid-x',   3),
                       ('e1', 'rh',   'sid-x',   3)]
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_broker_hosted_session_notification_keeps_session(make_broker):
    """A broker-hosted plugin's session notification keeps its session
    through BrokerPluginHost and _host_broadcast into the event."""
    from radical.orbit.broker_plugin_host import BrokerPluginHost

    broker = make_broker()
    await broker.startup()
    try:
        cons = FakeWS()
        await _register(broker, 'c1', cons)
        broker._events.update_subscription('c1', {'patterns': [{}]}, True)
        cons.sent.clear()

        host = BrokerPluginHost(plugin_names=[],
                                broadcast_fn=broker._host_broadcast)
        await host.send_notification('p', 't', {'k': 1}, session='s')
        await host.send_notification('p', 't', {'k': 2})
        await asyncio.sleep(0.02)

        got = [(e.src, e.plugin, e.session, e.seq, e.data)
               for e in cons.msgs()]
        assert got == [('broker', 'p', 's',  0, {'k': 1}),
                       ('broker', 'p', None, 0, {'k': 2})]
    finally:
        await broker.shutdown()


def test_event_session_seq_table_bounded():
    """The per-session seq table is LRU-bounded; a pruned stream resumes
    above every seq it issued before (never backwards)."""
    from radical.orbit.broker_events import EventRouter

    router = EventRouter({}, lambda *a: None, MagicMock(), 8,
                         lambda: None)
    router._session_seq_max = 3

    def _seq(sid):
        raw = {'kind': 'event', 'plugin': 'p', 'topic': 't',
               'session': sid, 'data': {}}
        router.ingest('e1', raw)
        return raw['seq']

    issued = {}

    def _seq_of(sid):
        seq = _seq(sid)
        assert seq > max(issued.get(sid, [-1]))   # never backwards
        issued.setdefault(sid, []).append(seq)
        return seq

    assert [_seq_of('a'), _seq_of('a'), _seq_of('b'), _seq_of('c')] \
        == [0, 1, 2, 3]
    _seq_of('d')                              # evicts 'a' (least recent)
    assert len(router._session_seq) == 3
    assert ('e1', 'p', 'a') not in router._session_seq
    for _ in range(3):
        _seq_of('b')                          # 'b' runs ahead
    assert _seq_of('a') > 1                   # 'a' resumes above its past
    for sid in 'abcd':
        _seq_of(sid)


@pytest.mark.asyncio
async def test_subscribe_filtering_exact_wildcard_unsubscribe(make_broker):
    broker = make_broker()
    await broker.startup()
    try:
        c_exact, c_wild, c_none = FakeWS(), FakeWS(), FakeWS()
        await _register(broker, 'c_exact', c_exact)
        await _register(broker, 'c_wild',  c_wild)
        await _register(broker, 'c_none',  c_none)
        broker._events.update_subscription(
            'c_exact', {'patterns': [{'plugin': 'psij'}]}, True)
        broker._events.update_subscription(
            'c_wild', {'patterns': [{}]}, True)
        for ws in (c_exact, c_wild, c_none):
            ws.sent.clear()

        await broker._route_frame('e1', _event_bytes('e1', 'psij', 't'))
        await broker._route_frame('e1', _event_bytes('e1', 'rhapsody', 't'))
        await asyncio.sleep(0.02)

        assert [e.plugin for e in c_exact.msgs()] == ['psij']
        assert [e.plugin for e in c_wild.msgs()]  == ['psij', 'rhapsody']
        assert c_none.sent == []                          # non-subscriber isolated

        # Unsubscribe the wildcard -> no further delivery.
        broker._events.update_subscription('c_wild', {'patterns': [{}]}, False)
        c_wild.sent.clear()
        await broker._route_frame('e1', _event_bytes('e1', 'psij', 't'))
        await asyncio.sleep(0.02)
        assert c_wild.sent == []
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_subscribe_session_pattern(make_broker):
    """A session pattern gets only its session's events of that endpoint
    plugin (not session-less ones, not the same sid elsewhere); a wildcard
    pattern gets all; unsubscribing the session pattern removes it."""
    broker = make_broker()
    await broker.startup()
    try:
        c_sid, c_wild = FakeWS(), FakeWS()
        await _register(broker, 'c_sid',  c_sid)
        await _register(broker, 'c_wild', c_wild)
        sid_pat = {'endpoint': 'e1', 'plugin': 'rh', 'session': 'a'}
        await broker._route_frame('c_sid',  _subscribe_bytes('c_sid',
                                                             [sid_pat]))
        await broker._route_frame('c_wild', _subscribe_bytes('c_wild', [{}]))
        for ws in (c_sid, c_wild):
            ws.sent.clear()

        sent = [('e1', 'rh', 'a'), ('e1', 'rh', 'b'), ('e1', 'rh', None),
                ('e1', 'px', 'a'), ('e2', 'rh', 'a'), ('e1', 'rh', 'a')]
        for src, plugin, sid in sent:
            await broker._route_frame(
                src, _event_bytes(src, plugin, 't', session=sid))
        await asyncio.sleep(0.02)

        evs = c_sid.msgs()
        assert [(e.src, e.plugin, e.session) for e in evs] \
            == [('e1', 'rh', 'a'), ('e1', 'rh', None), ('e1', 'rh', 'a')]
        assert evs[2].seq == evs[0].seq + 1           # session-less: own seq
        assert [(e.src, e.plugin, e.session) for e in c_wild.msgs()] == sent

        unsub = protocol.Unsubscribe(
            src='c_sid', patterns=[protocol.SubscribePattern(**sid_pat)])
        await broker._route_frame('c_sid', protocol.pack_message(unsub))
        assert broker._events._subscriptions['c_sid'] == []
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_two_clients_receive_only_their_session(make_broker):
    """Two clients of one endpoint plugin, one session each: each socket
    carries only its own session's event frames."""
    broker = make_broker()
    await broker.startup()
    try:
        ws = {'c1': FakeWS(), 'c2': FakeWS()}
        for name, sid in (('c1', 'sid-1'), ('c2', 'sid-2')):
            await _register(broker, name, ws[name])
            await broker._route_frame(name, _subscribe_bytes(name, [
                {'endpoint': 'ep', 'plugin': 'rhapsody', 'session': sid}]))
        for w in ws.values():
            w.sent.clear()

        for i in range(50):
            sid = 'sid-1' if i % 5 else 'sid-2'           # 40 vs 10
            await broker._route_frame('ep', _event_bytes(
                'ep', 'rhapsody', 'task_status', session=sid))
        await asyncio.sleep(0.05)

        for name, sid, n in (('c1', 'sid-1', 40), ('c2', 'sid-2', 10)):
            # only event frames are counted: a coalesced topology
            # broadcast of the registrations above may land after the
            # clear (seen on a loaded CI runner)
            evs = [m for m in ws[name].msgs() if m.kind == 'event']
            assert len(evs) == n
            assert {e.session for e in evs} == {sid}
            seqs = [e.seq for e in evs]                     # no gaps
            assert seqs == list(range(seqs[0], seqs[0] + n))
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_malformed_subscribe_pattern_rejects_pattern_not_socket(
        make_broker):
    """A pattern the broker cannot parse is skipped (logged), the frame's
    valid patterns still apply, and the frame never escapes _route_frame
    (which would close the subscriber's socket)."""
    import msgpack
    broker = make_broker()
    await broker.startup()
    try:
        cons = FakeWS()
        await _register(broker, 'c1', cons)
        for patterns in ([{'plugin': 'p', 'bogus': 1}, {'plugin': 'q'}],
                         [{'session': ['not', 'a', 'str']}, 'x'],
                         7):
            raw = {'kind': 'subscribe', 'version': protocol.PROTOCOL_VERSION,
                   'id': 'i', 'src': 'c1', 'patterns': patterns}
            await broker._route_frame('c1', msgpack.packb(raw))
        raw['kind'] = 'unsubscribe'
        raw['patterns'] = [{'topic': 't', 'nope': True}]
        await broker._route_frame('c1', msgpack.packb(raw))

        assert broker._events._subscriptions['c1'] \
            == [protocol.SubscribePattern(plugin='q')]
        assert cons.closed is None
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_broker_topology_advertises_session_events(make_broker):
    """The broker advertises its own ``session_events`` under the reserved
    key of its topology entry — with no hosted plugins too — and keeps the
    key out of the snapshot (the gateway and host source)."""
    for spec in ('', 'sysinfo'):
        broker = make_broker(plugins=spec)
        await broker.startup()
        try:
            ws1 = FakeWS()
            await _register(broker, 'e1', ws1, plugins=[
                {'name': 'rh', 'namespace': '/rh'}])
            topo = [m for m in ws1.msgs() if m.kind == 'topology'][-1]
            bplugins = topo.participants['broker'].plugins
            caps = bplugins[protocol.BROKER_CAPS]
            assert caps['session_events'] is True
            # well-formed for older consumers, which list it as a plugin
            assert caps['namespace'] == '/broker/_broker'
            assert caps['enabled'] is False and caps['version']
            assert 'ui_config' in caps and caps['ui_config'] is None
            snap = broker.topology_snapshot()
            assert protocol.BROKER_CAPS not in snap['broker']['plugins']
            assert sorted(snap['broker']['plugins']) \
                == ([] if not spec else ['sysinfo'])
        finally:
            await broker.shutdown()


def test_session_patterns_indexed_per_stream(monkeypatch):
    """A subscriber's session patterns are indexed by (endpoint, plugin,
    session): an event checks the wildcard list plus its own stream's
    patterns, not all N session patterns; matching is unchanged."""
    from radical.orbit.broker_events import EventRouter

    router = EventRouter({}, lambda *a: None, MagicMock(), 8, lambda: None)
    router.add_endpoint('c')
    n = 200
    router.update_subscription('c', {'patterns': [
        {'endpoint': 'ep', 'plugin': 'rh', 'session': 's%d' % i}
        for i in range(n)] + [{'plugin': 'other'}]}, True)
    rest, streams, pairs = router._index['c']
    assert len(rest) == 1 and len(streams) == n
    assert len(pairs[('ep', 'rh')]) == n

    checked = []
    real = EventRouter._matches

    def _counting(patterns, *args):
        checked.append(len(patterns))
        return real(patterns, *args)
    monkeypatch.setattr(EventRouter, '_matches', staticmethod(_counting))

    def _delivered(src, plugin, session):
        before = len(router._out['c'].buf)
        router.ingest(src, {'kind': 'event', 'plugin': plugin, 'topic': 't',
                            'session': session, 'data': {}})
        return len(router._out['c'].buf) > before

    assert not _delivered('ep', 'rh', 'unrelated')
    assert sum(checked) <= 1                     # O(1), not O(n)
    assert _delivered('ep', 'rh', 's7')
    assert not _delivered('ep2', 'rh', 's7')     # stream includes endpoint
    assert _delivered('ep', 'rh', None)          # session-less: matches
    assert not _delivered('ep2', 'rh', None)
    assert _delivered('ep', 'other', None)       # wildcard list still works

    router.update_subscription('c', {'patterns': [
        {'endpoint': 'ep', 'plugin': 'rh', 'session': 's7'}]}, False)
    assert not _delivered('ep', 'rh', 's7')
    assert len(router._index['c'][1]) == n - 1


@pytest.mark.asyncio
async def test_registered_reserved_plugin_name_dropped(make_broker):
    """A participant registering a plugin under a reserved name ('_...')
    does not get it into topology (it could pose as broker capabilities)."""
    broker = make_broker()
    await broker.startup()
    try:
        await _register(broker, 'e1', FakeWS(), plugins=[
            {'name': '_broker', 'session_events': True},
            {'name': 'rh', 'namespace': '/rh'}])
        parts = broker._participants_for_topology()
        assert list(parts['e1'].plugins) == ['rh']
    finally:
        await broker.shutdown()


def test_empty_session_is_session_less_at_ingest():
    """An empty session is normalised to none on ingest: it is numbered on
    the global stream and routed as session-less."""
    from radical.orbit.broker_events import EventRouter

    router = EventRouter({}, lambda *a: None, MagicMock(), 8, lambda: None)
    router.add_endpoint('c')
    router.update_subscription('c', {'patterns': [
        {'endpoint': 'ep', 'plugin': 'rh', 'session': 's'}]}, True)
    raw = {'kind': 'event', 'plugin': 'rh', 'topic': 't', 'session': '',
           'data': {}}
    router.ingest('ep', raw)
    assert raw['session'] is None and router._session_seq == {}
    assert len(router._out['c'].buf) == 1        # passes as session-less


def test_empty_session_in_pattern_is_none():
    """An empty session in a subscribe pattern is no session (as on
    events): the pattern is the plain one, and unsubscribing either form
    removes it."""
    from radical.orbit.broker_events import EventRouter

    router = EventRouter({}, lambda *a: None, MagicMock(), 8, lambda: None)
    router.add_endpoint('c')
    router.update_subscription('c', {'patterns': [
        {'endpoint': 'ep', 'plugin': 'rh', 'session': ''}]}, True)
    assert router._subscriptions['c'] == [
        protocol.SubscribePattern(endpoint='ep', plugin='rh')]
    rest, streams, pairs = router._index['c']
    assert len(rest) == 1 and not streams and not pairs
    router.ingest('ep', {'kind': 'event', 'plugin': 'rh', 'topic': 't',
                         'session': 'x', 'data': {}})
    assert len(router._out['c'].buf) == 1        # plain: every session
    router.update_subscription('c', {'patterns': [
        {'endpoint': 'ep', 'plugin': 'rh'}]}, False)
    assert router._subscriptions['c'] == []


@pytest.mark.asyncio
async def test_event_queue_drop_oldest_with_counter(make_broker):
    broker = make_broker(event_queue=2)
    await broker.startup()
    try:
        cons = FakeWS()
        await _register(broker, 'c1', cons)
        broker._events.update_subscription('c1', {'patterns': [{}]}, True)
        # Pause the sender so the bounded queue actually overflows.
        broker._events.pause_sender('c1')

        for _ in range(4):
            broker._events.ingest('e1', {
                'kind': 'event', 'version': protocol.PROTOCOL_VERSION,
                'src': 'e1', 'plugin': 'p', 'topic': 't',
                'session': None, 'ts': 0.0, 'seq': 0, 'data': {}})

        assert broker._events.dropped('c1') == 2
        buf = broker._events._out['c1'].buf
        seqs = [protocol.parse_message(d).seq for d in buf]
        assert seqs == [2, 3]                              # oldest two dropped
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_raw_tap_receives_every_event(make_broker):
    broker = make_broker()
    await broker.startup()
    try:
        seen = []
        lock = threading.Lock()

        def _tap(ev):
            with lock:
                seen.append(ev['seq'])

        broker.tap(_tap)
        for _ in range(3):
            await broker._route_frame('e1', _event_bytes('e1', 'p', 't'))

        deadline = time.monotonic() + 1.0
        while time.monotonic() < deadline:
            with lock:
                if len(seen) == 3:
                    break
            await asyncio.sleep(0.01)
        with lock:
            assert sorted(seen) == [0, 1, 2]
    finally:
        await broker.shutdown()


# ---------------------------------------------------------------------------
# Liveness: clean close, suspect->lost, re-register cancels grace
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_clean_close_skips_suspect(make_broker):
    broker = make_broker()
    await broker.startup()
    try:
        ws1 = FakeWS()
        await _register(broker, 'e1', ws1)
        await broker._on_socket_drop('e1', ws1, clean=True)
        assert 'e1' not in broker.registry
        assert 'e1' not in broker._liveness
        assert 'e1' not in broker._grace_timers
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_suspect_then_lost_cascade(make_broker):
    broker = make_broker()
    await broker.startup()
    try:
        ws1 = FakeWS()
        await _register(broker, 'e1', ws1)

        await broker._on_socket_drop('e1', ws1, clean=False)
        assert broker._liveness['e1'] == 'suspect'
        assert 'e1' in broker.registry
        assert 'e1' in broker._grace_timers

        broker._fire_lost('e1', ws1)
        await asyncio.sleep(0)
        assert 'e1' not in broker.registry
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_reregister_cancels_grace(make_broker):
    broker = make_broker()
    await broker.startup()
    try:
        ws1 = FakeWS()
        await _register(broker, 'e1', ws1)
        key = protocol.parse_message(ws1.sent[0]).resume_key

        await broker._on_socket_drop('e1', ws1, clean=False)  # suspect + grace
        assert 'e1' in broker._grace_timers

        ws2 = FakeWS()
        ok, _ = await _register(broker, 'e1', ws2, resume_key=key)
        assert ok is True
        assert 'e1' not in broker._grace_timers
        assert broker._liveness['e1'] == 'present'
        assert broker.registry['e1'] is ws2
    finally:
        await broker.shutdown()


# ---------------------------------------------------------------------------
# Calls to a suspect endpoint: fast-fail 503 (nothing written, retry is safe)
# ---------------------------------------------------------------------------

async def _suspect_pair(broker):
    """e1 (caller) and e2 (target); e2 drops its socket -> suspect."""
    ws1, ws2 = FakeWS(), FakeWS()
    await _register(broker, 'e1', ws1)
    await _register(broker, 'e2', ws2)
    key = protocol.parse_message(ws2.sent[0]).resume_key
    await broker._on_socket_drop('e2', ws2, clean=False)
    assert broker._liveness['e2'] == 'suspect'
    ws1.sent.clear()
    ws2.sent.clear()
    return ws1, ws2, key


@pytest.mark.asyncio
async def test_forwarded_call_to_suspect_fast_fails_503(make_broker):
    broker = make_broker()
    await broker.startup()
    try:
        ws1, ws2, _key = await _suspect_pair(broker)

        reqs = [protocol.make_request('e1', 'e2', 'POST', '/submit')
                for _ in range(2)]
        for req in reqs:
            await broker._route_frame('e1', protocol.pack_message(req))
        assert ws2.sent == []                       # nothing to the dead socket

        got = {m.corr_id: m for m in ws1.msgs() if m.kind == 'response'}
        assert set(got) == {r.corr_id for r in reqs}
        for req in reqs:
            resp = got[req.corr_id]
            hdrs = dict(resp.headers)
            assert resp.status == 503
            assert hdrs.get('retry-after') == '1'
            assert hdrs.get('content-type') == 'application/json'
            assert 'retry' in json.loads(resp.body)['detail']
            assert req.corr_id not in broker._calls
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_suspect_is_checked_before_the_call_cap(make_broker):
    from radical.orbit.broker import _Call
    broker = make_broker()
    await broker.startup()
    try:
        ws1, _ws2, _key = await _suspect_pair(broker)
        for i in range(broker._forwarded_call_cap):
            broker._calls['fill-%d' % i] = _Call('e1', 'e2', None, 1e9)

        req = protocol.make_request('e1', 'e2', 'GET', '/x')
        await broker._route_frame('e1', protocol.pack_message(req))

        resp   = [m for m in ws1.msgs() if m.kind == 'response'][-1]
        detail = json.loads(resp.body)['detail']
        assert resp.status == 503 and resp.corr_id == req.corr_id
        assert 'disconnected' in detail and 'at cap' not in detail
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_broker_call_to_suspect_fast_fails_503(make_broker):
    broker = make_broker()
    await broker.startup()
    try:
        _ws1, ws2, _key = await _suspect_pair(broker)

        out = await asyncio.wait_for(broker.caller.call('e2', 'GET', '/y'),
                                     timeout=1.0)
        hdrs = dict(out['headers'])
        assert out['status'] == 503
        assert hdrs.get('retry-after') == '1'
        assert hdrs.get('content-type') == 'application/json'
        assert 'retry' in json.loads(out['body'])['detail']
        assert ws2.sent == []
        assert not broker._calls
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_request_after_resume_is_delivered(make_broker):
    broker = make_broker()
    await broker.startup()
    try:
        ws1, _ws2, key = await _suspect_pair(broker)

        ws3 = FakeWS()
        ok, _ = await _register(broker, 'e2', ws3, resume_key=key)
        assert ok is True
        ws3.sent.clear()

        req = protocol.make_request('e1', 'e2', 'GET', '/x')
        await broker._route_frame('e1', protocol.pack_message(req))
        assert [m.corr_id for m in ws3.msgs() if m.kind == 'request'] \
            == [req.corr_id]
        assert not [m for m in ws1.msgs() if m.kind == 'response']
        assert req.corr_id in broker._calls
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_call_sent_before_the_drop_survives_resume(make_broker):
    """A call delivered before the drop may still be answered by the resumed
    endpoint: the resume leaves it pending under its normal deadline."""
    broker = make_broker()
    await broker.startup()
    try:
        ws1, ws2 = FakeWS(), FakeWS()
        await _register(broker, 'e1', ws1)
        await _register(broker, 'e2', ws2)
        key = protocol.parse_message(ws2.sent[0]).resume_key

        req = protocol.make_request('e1', 'e2', 'GET', '/x')
        await broker._route_frame('e1', protocol.pack_message(req))
        await broker._on_socket_drop('e2', ws2, clean=False)
        ws1.sent.clear()

        await _register(broker, 'e2', FakeWS(), resume_key=key)
        assert req.corr_id in broker._calls
        assert not [m for m in ws1.msgs() if m.kind == 'response']
    finally:
        await broker.shutdown()


# ---------------------------------------------------------------------------
# Call reaper: unanswered forwarded calls are bounded
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_reaper_fastfails_unanswered_forwarded_call(make_broker):
    broker = make_broker(call_timeout=0.02, reap_interval=0.01)
    await broker.startup()
    try:
        ws1, ws2 = FakeWS(), FakeWS()
        await _register(broker, 'e1', ws1)
        await _register(broker, 'e2', ws2)

        # e1 -> e2 forwarded call; e2 never answers.
        req = protocol.make_request('e1', 'e2', 'GET', '/x')
        await broker._route_frame('e1', protocol.pack_message(req))
        assert req.corr_id in broker._calls
        ws1.sent.clear()

        # The reaper evicts the stale entry and fast-fails the requester (504).
        deadline = time.monotonic() + 1.0
        while time.monotonic() < deadline:
            if req.corr_id not in broker._calls and ws1.sent:
                break
            await asyncio.sleep(0.01)
        assert req.corr_id not in broker._calls
        resp = ws1.msgs()[0]
        assert resp.kind == 'response' and resp.status == 504
        assert resp.corr_id == req.corr_id
    finally:
        await broker.shutdown()


# ---------------------------------------------------------------------------
# Control ops
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_control_terminate_self_sigterms(make_broker, monkeypatch):
    broker = make_broker()
    await broker.startup()
    try:
        import radical.orbit.broker as bmod
        killed = {}
        monkeypatch.setattr(bmod.os, 'kill',
                            lambda pid, sig: killed.setdefault('sig', sig))
        await broker._handle_control('e1', {'op': 'terminate'})
        await asyncio.sleep(0.6)
        assert killed.get('sig') == bmod.signal.SIGTERM
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_control_disconnect_removes_target(make_broker):
    broker = make_broker()
    await broker.startup()
    try:
        ws1, ws2 = FakeWS(), FakeWS()
        await _register(broker, 'e1', ws1)
        await _register(broker, 'e2', ws2)

        await broker._handle_control('e2', {'op': 'disconnect',
                                            'data': {'name': 'e1'}})
        await asyncio.sleep(0)
        assert 'e1' not in broker.registry
        assert ws1.closed == 1000
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_broker_caller_connected_and_disconnect(make_broker):
    # the broker seam broker-hosted psij uses to stop an endpoint it launched
    broker = make_broker()
    await broker.startup()
    try:
        ws1 = FakeWS()
        await _register(broker, 'e1', ws1)
        assert broker.caller.connected('e1') is True
        assert broker.caller.connected('nope') is False
        await asyncio.wrap_future(broker.caller.disconnect_threadsafe('e1'))
        assert 'e1' not in broker.registry
        assert broker.caller.connected('e1') is False
        assert any(protocol.parse_message(f).kind == 'control'
                   for f in ws1.sent)
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_runtime_disconnect_endpoint_frame(make_broker):
    # EndpointRuntime.disconnect_endpoint (plugin_psij's graceful cancel)
    # sends the very control the broker acts on: target removed + terminated
    from radical.orbit.runtime import EndpointRuntime
    rt   = EndpointRuntime(broker_url='http://localhost:1', token=None)
    sent = []
    rt._enqueue = lambda data, kind: sent.append((data, kind)) or True
    assert rt.disconnect_endpoint('e1') is True
    assert sent[0][1] == 'control'

    broker = make_broker()
    await broker.startup()
    try:
        ws1, ws2 = FakeWS(), FakeWS()
        await _register(broker, 'e1', ws1)
        await _register(broker, 'e2', ws2)
        await broker._route_frame('e2', sent[0][0])
        await asyncio.sleep(0)
        assert 'e1' not in broker.registry
        assert any(protocol.parse_message(f).kind == 'control'
                   for f in ws1.sent)
        assert ws1.closed == 1000
    finally:
        await broker.shutdown()


# ---------------------------------------------------------------------------
# dst=='broker' host round-trip + config wiring
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_dst_broker_routes_into_host(make_broker):
    from radical.orbit.plugin_base import Plugin

    class _EchoPlugin(Plugin):
        plugin_name = 'echo_test'
        version     = '0.0.1'

        def __init__(self, app, instance_name):
            super().__init__(app, instance_name)
            self.add_route_get('ping', self._ping)

        async def _ping(self, request):
            return {'pong': True}

    broker = make_broker()
    await broker.startup()
    try:
        # Register the test plugin onto the host (on the host loop).
        import asyncio as _a
        fut = _a.run_coroutine_threadsafe(
            broker._plugin_host.register_dynamic_plugin(_EchoPlugin, 'echo'),
            broker._host_loop)
        fut.result(timeout=5.0)

        ws1 = FakeWS()
        await _register(broker, 'e1', ws1)
        ws1.sent.clear()

        req = protocol.make_request('e1', 'broker', 'GET', '/echo/ping')
        await broker._route_frame('e1', protocol.pack_message(req))

        # The host dispatch runs as a supervised background task; await it.
        # (Other frames — e.g. a topology broadcast — may also arrive, so
        # select the response rather than assuming it is first.)
        def _responses():
            return [m for m in ws1.msgs() if m.kind == 'response']
        for _ in range(200):
            await asyncio.sleep(0.005)
            if _responses():
                break
        resp = _responses()[0]
        assert resp.status == 200
        assert b'pong' in resp.body
        assert resp.corr_id == req.corr_id
    finally:
        await broker.shutdown()


def test_run_sets_ws_max_size_and_keepalive_from_config(make_broker,
                                                        monkeypatch):
    broker = make_broker(frame_cap=12345, ping_interval=2.5, ping_timeout=7.5)
    captured = {}

    import uvicorn
    monkeypatch.setattr(uvicorn, 'run',
                        lambda app, **kw: captured.update(kw))
    broker.run()

    assert captured['ws_max_size']      == 12345
    assert captured['ws_ping_interval'] == 2.5
    assert captured['ws_ping_timeout']  == 7.5


# ---------------------------------------------------------------------------
# Gateway seam
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_gateway_seam_surface(make_broker):
    broker = make_broker()
    await broker.startup()
    try:
        ws1 = FakeWS()
        await _register(broker, 'e1', ws1)

        # The seam attributes/methods a later gateway is handed.
        assert broker.app is not None
        assert broker.caller is not None                 # caller handle
        assert callable(broker.tap)
        snap = broker.topology_snapshot()
        assert 'e1' in snap and 'broker' in snap
        assert snap['e1']['liveness'] == 'present'
        assert broker.auth_enabled is False              # auth=False
    finally:
        await broker.shutdown()


# ---------------------------------------------------------------------------
# --host bind address survives startup (item 14 regression)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_host_bind_arg_reaches_uvicorn_after_startup(make_broker,
                                                           monkeypatch):
    """The constructor ``host`` must reach ``uvicorn.run`` even after startup
    built the hosted-plugin host — the plugin host lives on its own attribute
    (``_plugin_host``), so it never clobbers the bind address (``_host``)."""
    broker = make_broker(host='127.0.0.1')
    await broker.startup()
    try:
        # The hosted-plugin host is reachable at its own attribute; call_host
        # still routes into it (empty host → 404 on an unknown route).
        assert broker._plugin_host is not None
        resp = await broker.call_host('GET', '/no-such-route')
        assert resp['status'] in (404, 503)

        captured = {}
        import uvicorn
        monkeypatch.setattr(uvicorn, 'run',
                            lambda app, **kw: captured.update(kw))
        broker.run()
        assert captured['host'] == '127.0.0.1'
    finally:
        await broker.shutdown()


# ---------------------------------------------------------------------------
# clean hosted-plugin shutdown — no orphaned background tasks (item 19)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_hosted_plugin_shutdown_cancels_background_tasks(make_broker):
    """Broker.shutdown() drives the hosted plugins' shutdown hook so their
    background tasks (e.g. the session-cleanup loop) are cancelled before the
    host loop is torn down — no 'Task was destroyed but it is pending'."""
    broker = make_broker(plugins='sysinfo', gateway=False)
    await broker.startup()
    plugin = broker._plugin_host.plugins['sysinfo']

    # Arm the plugin's background session-cleanup task on the host loop.
    def _arm():
        plugin._ensure_cleanup_task()
    asyncio.run_coroutine_threadsafe(
        _run_on_loop(_arm), broker._host_loop).result(timeout=5.0)
    assert plugin._cleanup_task is not None
    assert not plugin._cleanup_task.done()

    await broker.shutdown()

    # The cleanup task was cancelled cleanly during shutdown.
    assert plugin._cleanup_task.done()


async def _run_on_loop(fn):
    fn()


def test_strip_broker_prefix_handles_query(make_broker):
    """The broker-prefix stripper handles the bare prefix, subpaths, and the
    bare-prefix-plus-query form (`/broker?foo=bar` -> `/?foo=bar`)."""
    b = make_broker()
    assert b._strip_broker_prefix('/broker')         == '/'
    assert b._strip_broker_prefix('/broker/x/y')     == '/x/y'
    assert b._strip_broker_prefix('/broker?foo=bar') == '/?foo=bar'
    assert b._strip_broker_prefix('/broker/x?f=b')   == '/x?f=b'
    assert b._strip_broker_prefix('/other')          == '/other'


@pytest.mark.asyncio
async def test_restart_sender_delivers_buffered_events(make_broker):
    """A sender cancelled mid-drain (wake cleared, items still buffered) must
    not stall on restart — the fresh sender flushes the backlog immediately."""
    broker = make_broker()
    await broker.startup()
    try:
        er = broker._events
        ws = FakeWS()
        broker.registry['e1'] = ws
        er.add_endpoint('e1')
        oq = er._out['e1']

        # Emulate the race: a buffered frame with wake cleared (as a prior
        # sender would have left it after clearing wake, then being cancelled).
        er.pause_sender('e1')
        oq.push(b'frame1')
        oq.wake.clear()

        er.restart_sender('e1')
        for _ in range(50):
            await asyncio.sleep(0)
            if b'frame1' in ws.sent:
                break
        assert b'frame1' in ws.sent
    finally:
        broker.registry.pop('e1', None)
        await broker.shutdown()


# ---------------------------------------------------------------------------
# canonical error envelope (issue #14): _error_response carries the rich shape
# ---------------------------------------------------------------------------

def test_error_response_carries_rich_envelope(make_broker):
    import json as _json
    broker = make_broker()
    packed = broker._error_response({'src': 'epX', 'corr_id': 'c1'},
                                    404, 'no such route')
    msg = protocol.parse_message(packed)
    assert msg.status == 404
    assert _json.loads(msg.body) == {"error": True, "status_code": 404,
                                     "detail": "no such route"}


@pytest.mark.asyncio
async def test_disconnect_sends_terminate_control(make_broker):
    # Operator disconnect must TERMINATE the endpoint — send a `terminate`
    # control so its runtime exits — not just drop the socket, which the
    # runtime treats as "connection lost" and reconnects.
    broker = make_broker()
    await broker.startup()
    try:
        ws1 = FakeWS()
        await _register(broker, 'e1', ws1)
        ws1.sent.clear()

        await broker._disconnect('e1')

        ctrls = [m for m in ws1.msgs() if m.kind == 'control']
        assert ctrls and ctrls[0].op == 'terminate'
        assert broker.registry.get('e1') is None          # removed from routing
    finally:
        await broker.shutdown()


def test_broker_startup_banner_token_file():
    from radical.orbit        import utils
    from radical.orbit.broker import Broker
    forms = ['https://host.example.org:8000', 'https://10.0.0.5:8000']
    text  = Broker._startup_banner(forms, str(utils.cert_file()), 'file', True)
    # copy-paste help exports the env var with the canonical (first) form
    assert 'export RADICAL_ORBIT_BROKER_URL=https://host.example.org:8000' \
           in text
    # advertised URLs carry no /register (the endpoint appends it itself)
    assert '/register' not in text
    # every advertised form is printed
    assert 'https://host.example.org:8000' in text
    assert 'https://10.0.0.5:8000'         in text
    # client gets cert + token, endpoint gets the cert only
    assert 'On Client:'   in text
    assert 'On Endpoint:' in text
    assert '{broker_cert.pem,broker.token}' in text
    assert 'broker.token' not in text.split('On Endpoint:')[1]
    # the scp host is the canonical form's hostname
    assert 'scp host.example.org:' in text


def test_broker_ctor_requires_token_when_auth_on(make_broker, monkeypatch):
    # Auth on + no token anywhere → refuse to start with the recipe in the
    # message; nothing is ever generated or written (read-only config dir).
    from radical.orbit import utils
    monkeypatch.delenv(utils.ENV_TOKEN, raising=False)
    with pytest.raises(ValueError, match='ingress auth token required') as ei:
        make_broker(auth=True)
    assert 'token_urlsafe' in str(ei.value)          # carries TOKEN_RECIPE
    assert not utils.token_file().exists()             # no write-on-start


def test_broker_startup_banner_no_auth():
    from radical.orbit        import utils
    from radical.orbit.broker import Broker
    text = Broker._startup_banner(['https://h:8000'], str(utils.cert_file()),
                                  'disabled', False)
    assert 'DISABLED' in text
    # client and endpoint collapse to one cert-only section
    assert 'On Client and Endpoint:' in text
    assert 'On Client:'   not in text
    assert 'broker.token' not in text


def test_broker_startup_banner_env_token():
    # Token from --token / env: nothing on disk to scp — the client block
    # carries an export placeholder, and no scp line mentions the token.
    from radical.orbit        import utils
    from radical.orbit.broker import Broker
    text = Broker._startup_banner(['https://h:8000'], str(utils.cert_file()),
                                  'env', True)
    assert 'export RADICAL_ORBIT_BROKER_TOKEN=' in text
    assert '{broker_cert.pem,broker.token}' not in text
    assert '$RADICAL_ORBIT_BROKER_TOKEN' in text.split('\n\n')[0]


def test_broker_startup_banner_custom_cert_path():
    # A cert outside ~/.radical/orbit gets an explicit destination so the
    # connecting host ends up with the default basename it resolves.
    from radical.orbit.broker import Broker
    text = Broker._startup_banner(['https://h:8000'], '/etc/pki/my_cert.pem',
                                  'file', True)
    assert 'scp h:/etc/pki/my_cert.pem ~/.radical/orbit/broker_cert.pem' \
           in text


def test_broker_startup_banner_empty_forms_no_crash():
    # Guard: empty url_forms must not IndexError, and there is no URL to
    # bootstrap against — status lines only.
    from radical.orbit        import utils
    from radical.orbit.broker import Broker
    text = Broker._startup_banner([], str(utils.cert_file()), 'file', True)
    assert 'On Client' not in text
    assert 'listening' not in text


@pytest.mark.asyncio
async def test_dispatch_to_host_oversized_response_is_500(make_broker,
                                                          monkeypatch):
    """A hosted plugin's over-cap response reaches the caller as a 500 for
    the same ``corr_id`` instead of being lost in the routing loop."""
    broker = make_broker(frame_cap=4096)

    async def _big(method, path, headers=None, body=b''):
        return {'status': 200, 'headers': {}, 'body': b'x' * 8192}

    monkeypatch.setattr(broker, 'call_host', _big)
    ws = FakeWS()
    broker.registry['e1'] = ws
    try:
        await broker._dispatch_to_host(
            'e1', {'method': 'GET', 'path': '/broker/x', 'corr_id': 'c9'})
    finally:
        broker.registry.pop('e1', None)
    msg = protocol.parse_message(ws.sent[0], cap=4096)
    assert (msg.status, msg.corr_id, msg.dst) == (500, 'c9', 'e1')


@pytest.mark.asyncio
async def test_broker_call_oversized_request_is_413(make_broker):
    """``_broker_call`` answers an over-cap request with the gateway's 413
    shape at once: nothing is sent, no in-flight entry is left."""
    import json as _json
    broker = make_broker(frame_cap=4096)
    await broker.startup()
    try:
        ws = FakeWS()
        broker.registry['e2'] = ws
        resp = await broker.caller.call('e2', 'POST', '/p', body=b'x' * 8192,
                                        timeout=5.0)
        assert resp['status'] == 413
        body = _json.loads(resp['body'])
        assert body['status_code'] == 413
        assert 'too large' in body['detail']
        assert ws.sent == [] and broker._calls == {}
    finally:
        broker.registry.pop('e2', None)
        await broker.shutdown()


# ---------------------------------------------------------------------------
# Broker capacity: coalesced topology broadcasts, the keepalive deadline
# ---------------------------------------------------------------------------

def _topologies(ws):
    return [m for m in ws.msgs() if m.kind == 'topology']


def _count_broadcasts(broker):
    sent = []
    orig = broker._broadcast_topology

    async def counted():
        sent.append(sorted(broker.registry))
        await orig()
    broker._broadcast_topology = counted
    return sent


@pytest.mark.asyncio
async def test_burst_of_registrations_shares_broadcasts(make_broker):
    broker = make_broker()
    broker._topo_window = 1.0
    await broker.startup()
    try:
        sent = _count_broadcasts(broker)
        socks = {f'e{i}': FakeWS() for i in range(10)}
        for name, ws in socks.items():
            ok, _ = await _register(broker, name, ws)
            assert ok is True
        await _until(lambda: broker._topo_task is None)
        # 10 changes within one window: the first broadcast at once, the
        # rest in one trailing broadcast
        assert 1 <= len(sent) <= 2
        assert sent[-1] == sorted(socks)
        for name, ws in socks.items():
            assert set(socks) <= set(_topologies(ws)[-1].participants), name
        assert broker._topo_task is None
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_change_after_a_quiet_window_is_broadcast_at_once(make_broker):
    broker = make_broker()
    broker._topo_window = 0.3
    await broker.startup()
    try:
        ws0, ws1 = FakeWS(), FakeWS()
        await _register(broker, 'e0', ws0)
        await asyncio.sleep(0.5)                # a quiet window
        await _register(broker, 'e1', ws1)
        await asyncio.sleep(0.02)               # far less than the window
        assert 'e1' in _topologies(ws0)[-1].participants
        assert len(_topologies(ws1)) == 1
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_zero_window_sends_each_spaced_change(make_broker):
    broker = make_broker()
    broker._topo_window = 0
    await broker.startup()
    try:
        ws0 = FakeWS()
        await _register(broker, 'e0', ws0)
        for i in range(1, 4):
            await asyncio.sleep(0.02)
            await _register(broker, f'e{i}', FakeWS())
        await asyncio.sleep(0.02)
        assert len(_topologies(ws0)) == 4
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_shutdown_leaves_no_pending_topology_broadcast(make_broker):
    broker = make_broker()
    broker._topo_window = 5.0
    await broker.startup()
    await _register(broker, 'e0', FakeWS())
    await asyncio.sleep(0.02)                   # the first one went out
    await _register(broker, 'e1', FakeWS())
    task = broker._topo_task
    assert task is not None and not task.done()
    await broker.shutdown()
    await asyncio.sleep(0)
    assert task.cancelled()
    assert broker._topo_task is None
    await broker._request_topology()            # e.g. a drop during shutdown
    assert broker._topo_task is None


@pytest.mark.asyncio
async def test_a_loss_is_not_coalesced_away_by_a_fresh_reregistration(
        make_broker):
    """A removal and a fresh registration under the same name in one window:
    consumers that infer a loss from absence (runtimes, the dispatcher's
    pilot liveness via the host delivery) must still see it gone."""
    broker = make_broker()
    broker._topo_window = 0.5
    await broker.startup()
    try:
        watcher, x1, x2 = FakeWS(), FakeWS(), FakeWS()
        await _register(broker, 'w', watcher)
        await _register(broker, 'x', x1)        # in w's window: trailing
        await _until(lambda: broker._topo_task is None)
        await broker._on_socket_drop('x', x1, clean=True)   # pending again
        await _register(broker, 'x', x2)        # a new process, same name
        await _until(lambda: broker._topo_task is None)
        seen = [('x' in t.participants) for t in _topologies(watcher)]
        first = seen.index(True)                # x present ...
        gone = seen.index(False, first)         # ... then gone ...
        assert True in seen[gone:]              # ... then present again
    finally:
        await broker.shutdown()


@pytest.mark.parametrize('bad', [None, -1, 'soon', True, float('nan')])
def test_topology_coalesce_is_validated(self_signed, tmp_path, monkeypatch,
                                        bad):
    from radical.orbit import utils
    from radical.orbit.broker import Broker, BrokerTuning
    monkeypatch.setattr(utils, 'TOKEN_FILE', tmp_path / 'broker.token')
    cert, key = self_signed
    with pytest.raises(ValueError, match='topology_coalesce'):
        Broker(cert=str(cert), key=str(key), auth=False,
               tuning=BrokerTuning(topology_coalesce=bad))


async def _until(cond, timeout=5.0):
    """Wait until *cond* holds (no fixed budget a slow runner can miss)."""
    deadline = asyncio.get_running_loop().time() + timeout
    while not cond():
        assert asyncio.get_running_loop().time() < deadline, 'never held'
        await asyncio.sleep(0.01)


def test_ping_timeout_defaults_to_three_seconds(make_broker, self_signed,
                                               monkeypatch):
    cert = str(self_signed[0])
    from radical.orbit import utils
    from radical.orbit.runtime import EndpointRuntime
    monkeypatch.delenv(utils.ENV_PING_TIMEOUT, raising=False)
    assert make_broker(ping_timeout=None)._ping_timeout == 3.0
    assert EndpointRuntime(broker_url='https://127.0.0.1:1',
                           cert=cert)._ping_timeout == 3.0


def test_ping_timeout_env_reaches_broker_and_runtime(make_broker, self_signed,
                                                     monkeypatch):
    cert = str(self_signed[0])
    from radical.orbit import utils
    from radical.orbit.runtime import EndpointRuntime
    monkeypatch.setenv(utils.ENV_PING_TIMEOUT, '20')
    assert make_broker(ping_timeout=None)._ping_timeout == 20.0
    assert EndpointRuntime(broker_url='https://127.0.0.1:1',
                           cert=cert)._ping_timeout == 20.0
    # an explicit setting wins over the variable; 0 disables the deadline
    assert make_broker(ping_timeout=0.5)._ping_timeout == 0.5
    assert make_broker(ping_timeout=0)._ping_timeout is None
    assert EndpointRuntime(broker_url='https://127.0.0.1:1', cert=cert,
                           ping_timeout=0.5)._ping_timeout == 0.5
    assert EndpointRuntime(broker_url='https://127.0.0.1:1', cert=cert,
                           ping_timeout=0)._ping_timeout is None
    monkeypatch.setenv(utils.ENV_PING_TIMEOUT, '0')
    assert make_broker(ping_timeout=None)._ping_timeout is None


@pytest.mark.parametrize('raw', ['-1', 'soon', 'nan', 'inf'])
def test_ping_timeout_env_rejects_bad_values(make_broker, monkeypatch, raw):
    from radical.orbit import utils
    monkeypatch.setenv(utils.ENV_PING_TIMEOUT, raw)
    with pytest.raises(ValueError, match='RADICAL_ORBIT_PING_TIMEOUT'):
        make_broker(ping_timeout=None)


class SlowWS(FakeWS):
    """A socket whose sends take time, as a busy participant's do."""

    inflight = 0
    peak = 0

    async def send_bytes(self, data: bytes) -> None:
        SlowWS.inflight += 1
        SlowWS.peak = max(SlowWS.peak, SlowWS.inflight)
        try:
            await asyncio.sleep(0.02)
            self.sent.append(data)
        finally:
            SlowWS.inflight -= 1


@pytest.mark.asyncio
async def test_changes_during_a_broadcast_wait_for_it(make_broker):
    """One broadcast in flight at a time: changes made while one is being
    sent share the next one (the suspect/drop storm of a stalled broker)."""
    broker = make_broker()
    broker._topo_window = 0.05
    await broker.startup()
    try:
        socks = [SlowWS() for _ in range(5)]
        for i, ws in enumerate(socks):
            ok, _ = await _register(broker, f'e{i}', ws)
            assert ok is True
        await asyncio.sleep(0.5)               # registrations' broadcasts done
        SlowWS.peak = 0
        sent = _count_broadcasts(broker)
        for _ in range(20):                    # a burst of liveness changes
            await broker._request_topology()
            await asyncio.sleep(0.005)
        await _until(lambda: broker._topo_task is None)
        # each broadcast takes about 0.1 s: far fewer broadcasts than
        # changes, and never two at once
        assert 1 <= len(sent) <= 10
        assert SlowWS.peak == 1
    finally:
        await broker.shutdown()


@pytest.mark.asyncio
async def test_shutdown_delivers_no_lost_to_hosted_plugins(make_broker):
    '''Shutdown closes each socket cleanly (1001), and the clean-close path
    removes the participant and broadcasts; hosted plugins must not see
    those children as ``lost`` (the dispatcher would fail its pilots).'''
    broker = make_broker()
    await broker.startup()
    seen = []

    class _Host:
        # recorded when the delivery is built, not when the host loop runs
        # it: shutdown stops that loop right after, so a run may never come
        def on_topology_change(self, participants):
            seen.append({n: (i or {}).get('liveness')
                         for n, i in participants.items()})
            return asyncio.sleep(0)

        def get_topology_info(self):
            return {'plugins': {}}

        def __getattr__(self, name):            # anything else: a no-op
            return lambda *a, **kw: None

    class _DroppingWS(FakeWS):
        async def close(self, code: int = 1000) -> None:
            self.closed = code
            await broker._on_socket_drop('e1', self, clean=True)

    real_host = broker._plugin_host
    broker._plugin_host = _Host()
    try:
        ws = _DroppingWS()
        await _register(broker, 'e1', ws)
        broker._deliver_topology_to_host()             # e1 now 'present'
        await asyncio.sleep(0.05)
        assert seen and seen[-1].get('e1') == 'present'
        seen.clear()
        await broker.shutdown()
        await asyncio.sleep(0.05)
        assert ws.closed == 1001
        assert not any(v.get('e1') == 'lost' for v in seen), seen
    finally:
        broker._plugin_host = real_host
