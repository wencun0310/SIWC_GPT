"""Loopback tests for the optional wsproto adapter. No account state or upstream calls."""
import contextlib
import http.client
import json
import socket
import threading
import unittest
from http.server import ThreadingHTTPServer
from unittest.mock import Mock, patch

import siwc_gateway as gw

try:
    import siwc_ws as transport
    from wsproto import ConnectionType, events as ws
except ModuleNotFoundError as error:
    if error.name not in ('wsproto', 'h11'):
        raise
    transport = None


def pair():
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        listener.listen()
        a = socket.create_connection(listener.getsockname(), timeout=4)
        b, _ = listener.accept()
    return a, b


def handshake(peer):
    peer.sock.settimeout(5)
    peer.proto.receive_data(peer.sock.recv(8192))
    return next(peer.proto.events())


def open_client(port, route='codex'):
    sock = socket.create_connection(('127.0.0.1', port), timeout=4)
    peer = transport.Socket(sock, ConnectionType.CLIENT)
    try:
        peer.send(ws.Request(host='127.0.0.1', target='/v1/responses', extra_headers=[
            (b'Authorization', b'Bearer test'), (b'X-SIWC-Upstream', route.encode()), (b'session-id', b'x')]))
        if not isinstance(handshake(peer), ws.AcceptConnection):
            raise RuntimeError('handshake denied')
        return peer
    except BaseException:
        sock.close()
        raise


def messages(peer):
    while True:
        yield from peer.receive()


def body(**extra):
    return {**dict(type='response.create', model='gpt-6.3-astra', input=[{'role': 'user', 'content': 'short'}],
                   prompt_cache_key='x', store=False, stream=True), **extra}


class Provider:
    """Real framed duplex TCP without external TLS, including a synthetic Pi read call."""
    def __init__(self):
        self.requests = []
        self.connections = []
        self.wire = []
        self.errors = []
        self.refuse = False
        self.events = {}
        self.break_after_send = False
        self.disconnected = threading.Event()

    def connect(self, base, headers):
        self.connections.append((base, headers))
        if self.refuse:
            raise transport.Refused(404)
        a, b = pair()
        client = transport.Socket(a, ConnectionType.CLIENT)
        server = transport.Socket(b, ConnectionType.SERVER)
        client.send(ws.Request(host='127.0.0.1', target='/v1/responses'))
        assert isinstance(handshake(server), ws.Request)
        server.send(ws.AcceptConnection())
        assert isinstance(handshake(client), ws.AcceptConnection)
        threading.Thread(target=self.respond, args=(server,), daemon=True).start()
        return client

    def respond(self, peer):
        try:
            for data in messages(peer):
                self.requests.append(data)
                n = len(self.requests)
                self.wire.append((len(transport.encode(data).encode()), bool(data.get('previous_response_id'))))
                if self.break_after_send:
                    return
                peer.send(ws.Ping(payload=b'ok'))
                frames = self.events.get(n, ())
                for event in frames:
                    peer.send_json(event)
                if frames and frames[-1]['type'] in transport.TERMINAL:
                    # Drain the pong and wait for gateway close, not a TCP reset.
                    continue
                rid = 'resp_' + str(n)
                peer.send_json({'type': 'response.created', 'response': {'id': rid, 'status': 'in_progress'}})
                if n == 1:
                    item = {'type': 'function_call', 'name': 'read', 'call_id': 'call_1', 'id': 'fc_1',
                            'arguments': '{"path":"note.txt"}', 'status': 'completed'}
                else:
                    item = {'type': 'message', 'role': 'assistant', 'id': 'msg_' + str(n), 'phase': 'final_answer',
                            'status': 'completed', 'content': [{'type': 'output_text', 'text': 'OK', 'annotations': []}]}
                for kind in ('added', 'done'):
                    peer.send_json({'type': 'response.output_item.' + kind, 'output_index': 0, 'item': item})
                peer.send_json({'type': 'response.completed', 'response': {'id': rid, 'status': 'completed',
                                'output': [item], 'usage': {'input_tokens': 1200, 'output_tokens': 3,
                                'input_tokens_details': {'cached_tokens': 1024}, 'total_tokens': 1203}}})
        except (transport.Closed, OSError):
            pass
        except Exception as exc:
            self.errors.append(type(exc).__name__)
        finally:
            peer.close()
            self.disconnected.set()


class LoopbackHandler(gw.Handler):
    def end_headers(self):
        # Don't leave the mock capability probe on keep-alive when the Pi subprocess exits.
        if self.path.partition('?')[0] == '/v1/capabilities':
            self.send_header('Connection', 'close')
        super().end_headers()


@contextlib.contextmanager
def fixture(codex_count=1):
    if transport is None:
        raise RuntimeError('requires requirements-ws.txt')
    accounts = [dict(id=k, type=k, account_id='fixture', tokens={'access_token': 'fake'},
                     expires_at=gw.now()+3600, models=[]) for k in ('codex', 'siwc')]
    for i in range(1, codex_count):
        accounts.insert(i, dict(accounts[0], id=f'codex-{i}', account_id=f'fixture-{i}'))
    state = {'accounts': accounts, 'api_key': 'test', 'rr_index': 0}
    mock = Provider()
    with patch.multiple(gw, WS=transport, STATE=state, ROUTES=gw.SessionRoutes(), save_state=Mock()), \
            patch.object(transport, 'connect', side_effect=mock.connect), \
            patch.object(gw, 'upstream_open', side_effect=AssertionError('no live upstream allowed')), \
            ThreadingHTTPServer(('127.0.0.1', 0), LoopbackHandler) as server:
        runner = threading.Thread(target=server.serve_forever, args=(0.02,), daemon=True)
        runner.start()
        try:
            yield server.server_port, mock, accounts
        finally:
            server.shutdown()
            runner.join(3)


@unittest.skipUnless(transport, 'optional wsproto not installed')
class WebSocketTests(unittest.TestCase):
    def setUp(self):
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        self.port, self.mock, self.accounts = stack.enter_context(fixture())

    def client(self, route='codex'):
        c = open_client(self.port, route)
        self.addCleanup(c.close)
        return c

    def test_upgrade_gate(self):
        for path, kwargs, expected in [('/v1/responses', {}, 401),
                ('/v1/responses?key=test', {}, 400), ('/v1/responses', {'Origin': 'https://invalid.invalid'}, 400),
                ('/v1/responses', {'Authorization': 'Bearer test', 'X-SIWC-Upstream': 'bad'}, 400)]:
            conn = http.client.HTTPConnection('127.0.0.1', self.port, timeout=3)
            try:
                conn.request('GET', path, headers={'Upgrade': 'websocket', 'Connection': 'Upgrade', **kwargs})
                self.assertEqual(conn.getresponse().status, expected)
            finally:
                conn.close()
        self.assertFalse(self.mock.connections)

    @staticmethod
    def roundtrip(peer, req):
        peer.send_json(req)
        return next(e for e in messages(peer) if e['type'] in transport.TERMINAL)

    def test_two_turns_same_account_and_connection(self):
        c = self.client('siwc')
        first = self.roundtrip(c, body())
        self.assertEqual(first['response']['usage']['input_tokens_details']['cached_tokens'], 1024)
        output = [{'type': 'function_call_output', 'call_id': 'call_1', 'output': '你好'}]
        second = self.roundtrip(c, body(previous_response_id='resp_1', input=output))
        self.assertEqual(second['response']['id'], 'resp_2')
        self.assertEqual(len(self.mock.connections), 1)
        base, headers = self.mock.connections[0]
        self.assertEqual(base, gw.API_BASE)
        self.assertEqual(headers, {'Authorization': 'Bearer fake',
                                   'session_id': gw.upstream_headers(self.accounts[1])['session_id']})
        self.assertEqual(self.mock.requests[-1]['input'], output)
        self.assertNotIn('stream', self.mock.requests[-1])
        self.assertEqual(self.accounts[1]['successes'], 2)
        self.assertEqual(self.accounts[1]['requests'], 2)
        self.assertFalse(self.mock.errors)

    def test_continuations_are_socket_local(self):
        c = self.client()
        self.roundtrip(c, body())
        other = self.client()
        other.send_json(body(previous_response_id='resp_1'))
        with self.assertRaises(transport.Closed):
            next(messages(other))
        self.assertEqual(len(self.mock.requests), 1)
        self.assertEqual(len(self.mock.connections), 1)

    def test_rotation_or_disabled_account_cannot_receive_delta(self):
        c = self.client()
        self.roundtrip(c, body())
        self.accounts[0]['tokens']['access_token'] = 'replaced'
        c.send_json(body(previous_response_id='resp_1'))
        self.assertEqual(next(messages(c)), {'type': 'siwc.ws.unavailable'})
        self.assertEqual(len(self.mock.requests), 1)

    def test_fragmented_message_and_limit(self):
        with patch.object(gw, 'MAX_REQUEST_MIB', 1):
            c = self.client()
            data = transport.encode(body())
            c.send(ws.TextMessage(data=data[:23],message_finished=False))
            c.send(ws.TextMessage(data=data[23:]))
            next(e for e in messages(c) if e['type']=='response.completed')
            c.send(ws.TextMessage(data='a' * 600000,message_finished=False))
            c.send(ws.TextMessage(data='b' * 600000))
            with self.assertRaises((transport.Closed, ConnectionResetError)):
                next(messages(c))
            self.assertEqual(len(self.mock.requests), 1)

    def test_disallowed_changes(self):
        digest = transport.validate_create(body(), None, None)
        for change in ({'previous_response_id':'older'}, {'previous_response_id':'last','tools':[{}]},
                       {'input':[]}, {'store':True}, {'background':True}, {'stream_id':'other'},
                       {'model':'other'}, {'prompt_cache_key':''}, {'type':'response.cancel'}):
            with self.assertRaises(ValueError):
                transport.validate_create(body(**change), 'last', digest)

    def add_alternative(self):
        second = dict(self.accounts[0], id='alternate', account_id='fixture-2')
        self.accounts.append(second)
        return second

    def test_early_limit_cools_then_next_connection_switches_and_sticks(self):
        second = self.add_alternative()
        first = self.accounts[0]
        self.mock.events[1] = [{'type': 'error', 'status_code': 429, 'headers': {'Retry-After': '120'},
                                'error': {'type': 'usage_limit_reached', 'resets_in_seconds': 7200,
                                          'message': 'private'}}]
        message = self.roundtrip(self.client(), body())
        self.assertTrue(message['retryable'])
        self.assertNotIn('private', str(message))
        self.assertGreater(first['cooldown_until'], gw.now() + 7190)
        self.assertEqual(len(self.mock.requests), 1)
        self.assertEqual(self.roundtrip(self.client(), body())['type'], 'response.completed')
        first['cooldown_until'] = 0
        self.assertEqual(self.roundtrip(self.client(), body())['type'], 'response.completed')
        self.assertEqual(second['successes'], 2)
        self.assertEqual([h['chatgpt-account-id'] for _, h in self.mock.connections],
                         ['fixture', 'fixture-2', 'fixture-2'])

    def test_late_rejection_does_not_move_new_owner_or_retry(self):
        self.add_alternative()
        old, new = (gw.session_route(body()) for _ in range(2))
        account = gw.account_order(old)[0]
        gw.account_order(new)
        client = Mock()
        transport.reject(client, gw, account, old, {'status_code': 429}, before_response=True)
        self.assertFalse(client.send_json.call_args.args[0]['retryable'])
        self.assertTrue(gw.ROUTES.owns(new))
        self.assertEqual(new.account_id, account['id'])

    def test_exhausted_quota_does_not_send_delta_or_contact_upstream_again(self):
        self.add_alternative()
        c = self.client()
        self.roundtrip(c, body())
        self.accounts[0]['quota'] = {'checked_at': gw.now(), 'summary': {
            'limit_reached': True, 'primary': {'reset_at': gw.now() + 300, 'used_percent': 100}}}
        c.send_json(body(previous_response_id='resp_1'))
        self.assertEqual(next(messages(c))['type'], 'siwc.ws.unavailable')
        self.assertEqual(len(self.mock.requests), 1)
        self.roundtrip(self.client(), body())
        self.assertEqual(self.mock.connections[-1][1]['chatgpt-account-id'], 'fixture-2')
        self.assertNotIn('previous_response_id', self.mock.requests[-1])

    def test_handshake_limit_retires_pin_without_submitting(self):
        self.add_alternative()
        with patch.object(transport, 'connect', side_effect=transport.Refused(429, '123')):
            message = self.roundtrip(self.client(), body())
        self.assertTrue(message['retryable'])
        self.assertGreater(self.accounts[0]['cooldown_until'], gw.now() + 120)
        self.assertFalse(self.mock.requests)
        # Retry-After can expire before Pi's backoff. Keep the new binding.
        self.accounts[0]['cooldown_until'] = 0
        self.roundtrip(self.client(), body())
        self.assertEqual(self.mock.connections[0][1]['chatgpt-account-id'], 'fixture-2')

    def test_rate_event_blocks_only_the_next_create_and_preserves_strict_route(self):
        until = gw.now() + 3600
        self.mock.events[1] = [{'type': 'codex.rate_limits', 'rate_limits': {'allowed': False,
                                'primary': {'used_percent': 100, 'reset_at': until}}}]
        peer = self.client()
        self.assertEqual(self.roundtrip(peer, body())['type'], 'response.completed')
        self.assertEqual(self.accounts[0]['cooldown_until'], until)
        self.assertEqual(self.accounts[0].get('failures', 0), 0)
        peer.send_json(body(previous_response_id='resp_1'))
        self.assertEqual(next(messages(peer))['type'], 'siwc.ws.unavailable')
        self.assertEqual(self.roundtrip(self.client(), body())['code'], 'siwc_ws_unavailable')
        self.assertEqual(len(self.mock.requests), 1)

    def test_created_or_failed_response_is_not_a_pre_generation_rejection(self):
        self.add_alternative()
        self.mock.events[1] = [{'type': 'response.created', 'response': {'id': 'started'}},
                               {'type': 'error', 'status_code': 429}]
        self.mock.events[2] = [{'type': 'response.failed', 'response': {'status': 'failed',
                                'error': {'code': 'rate_limit_exceeded'}}}]
        for _ in range(2):
            message = self.roundtrip(self.client(), body())
            self.assertFalse(message['retryable'])
            self.accounts[0]['cooldown_until'] = 0
        self.assertEqual(len(self.mock.requests), 2)

    def test_application_limit_redacted_and_not_replayed(self):
        event = {'type':'error', 'status_code':429, 'headers':{'x-info':'private'},
                 'error':{'type':'usage_limit', 'message':'private'}}
        account = self.accounts[0]
        self.assertFalse(transport.record(gw, account, None, event))
        self.assertGreater(account['cooldown_until'], gw.now())
        self.assertNotIn('private', str(account))
        message = transport.client_error(event)
        self.assertEqual(message['code'], 'siwc_ws_busy')
        self.assertEqual(message['status_code'], 429)
        # Only the transport may convert a confirmed early rejection to HTTP 429.
        self.assertNotIn('429', message['message'])
        self.assertNotIn('private', str(message))
        with patch.object(transport, 'connect', side_effect=transport.Refused(429)):
            c = self.client('siwc')
            c.send_json(body())
            message = next(messages(c))
            self.assertEqual(message['type'], 'error')
            self.assertFalse(message['retryable'])
            self.assertFalse(self.mock.requests)

    def test_failure_boundary(self):
        self.mock.refuse = True
        c = self.client()
        c.send_json(body())
        self.assertEqual(next(messages(c)), {'type': 'siwc.ws.unavailable'})
        self.assertEqual(len(self.mock.requests), 0)
        self.mock.refuse = False
        self.mock.break_after_send = True
        c = self.client()
        c.send_json(body())
        with self.assertRaises(transport.Closed):
            next(messages(c))
        self.assertEqual(len(self.mock.requests), 1)
        self.assertNotIn('successes', self.accounts[0])


if __name__ == '__main__':
    # End-to-end Pi RPC fixture on loopback; no production configuration.
    import os
    import subprocess
    with fixture() as (port, mock, _):
        subprocess.run(['node', 'pi/test/rpc-smoke.mjs'], check=True, timeout=35,
                       env={**os.environ, 'SIWC_WS_TEST_PORT': str(port)})
        print('upstream wire (bytes, delta)', mock.wire, 'connections', len(mock.connections))
        assert [w[1] for w in mock.wire] == [False, True, True, False, False]
        assert all(req.get('service_tier') == 'priority' for req in mock.requests)
        assert len(mock.connections) == 2 and not mock.errors
        assert mock.connections[0][0] == gw.CODEX_API and mock.connections[1][0] == gw.API_BASE
        assert mock.requests[1]['input'][0]['type'] == 'function_call_output'
        assert len(mock.requests[1]['input']) == 1
        assert mock.requests[1]['previous_response_id'] == 'resp_1'
        assert mock.requests[2]['previous_response_id'] == 'resp_2'
        assert mock.requests[3]['text']['verbosity'] == 'high'

    with fixture(codex_count=8) as (port, mock, accounts):
        # A tool result delta is rejected three times; only Pi may retry. Then
        # reject four attempts with a spare account to test the hard budget.
        for n in (2, 3, 4, 7, 8, 9, 10):
            mock.events[n] = [{'type': 'error', 'status_code': 429, 'error': {'type': 'usage_limit_reached'}}]
        mock.events[11] = [{'type': 'response.created', 'response': {'id': 'started', 'status': 'in_progress'}},
                           {'type': 'error', 'status_code': 429}]
        subprocess.run(['node', 'pi/test/rpc-smoke.mjs'], check=True, timeout=35,
                       env={**os.environ, 'SIWC_WS_TEST_PORT': str(port), 'SIWC_WS_TEST_RETRY': '1'})
        assert not mock.errors and len(mock.requests) == 11
        assert [i for i, (_, delta) in enumerate(mock.wire, 1) if delta] == [2, 6, 7]
        assert len({h['chatgpt-account-id'] for _, h in mock.connections}) == 8
        assert all(r['input'] == mock.requests[4]['input'] for r in mock.requests[2:4])
        assert mock.requests[4]['input'][-1]['type'] == 'function_call_output'
        assert mock.requests[5]['previous_response_id'] == 'resp_5'
        assert len({r['prompt_cache_key'] for r in mock.requests}) == 1
