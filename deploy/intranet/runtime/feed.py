"""HTTP helpers for the bank's configured service endpoints."""
import base64
import hashlib
import http.server
import json
import os
import queue
import re
import ssl
import socketserver
import threading
import time
from datetime import datetime, timedelta
import urllib.parse
import urllib.request

from runtime.obs_log import log_error, log_info, log_warn, preview_text


class ContractError(ValueError):
    """Only fixed public error codes may be passed to this exception."""


def required(key):
    value = os.environ.get(key, '')
    if not value or not value.strip():
        raise ContractError(key + '_REQUIRED')
    return value


def integer(key, default, minimum, maximum):
    try:
        value = int(os.environ.get(key, str(default)))
    except ValueError:
        raise ContractError(key + '_INVALID') from None
    if not minimum <= value <= maximum:
        raise ContractError(key + '_INVALID')
    return value


def endpoint(key):
    url = required(key)
    parts = urllib.parse.urlsplit(url)
    if (parts.scheme not in ('https', 'http') or not parts.hostname or parts.username is not None
            or parts.password is not None or parts.fragment or re.search(r'[\x00-\x20\x7f]', url)):
        raise ContractError(key + '_INVALID')
    try:
        parts.port
    except ValueError:
        raise ContractError(key + '_INVALID') from None
    return url


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def make_opener():
    ca_file = os.environ.get('HTTP_CA_FILE') or None
    context = ssl.create_default_context(cafile=ca_file)
    return urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect(),
                                       urllib.request.HTTPSHandler(context=context))


def fetch_json(opener, request, timeout):
    limit = 64 * 1024 * 1024
    with opener.open(request, timeout=timeout) as stream:
        raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise ContractError('HTTP_RESPONSE_TOO_LARGE')
    try:
        value = json.loads(raw)
    except (UnicodeDecodeError, ValueError):
        raise ContractError('HTTP_JSON_INVALID') from None
    if not isinstance(value, dict):
        raise ContractError('HTTP_OBJECT_REQUIRED')
    return value


def wire_message(message):
    from huaxia.context_engine import validate_message
    validate_message(message)
    if 'source_sequence' in message and (
            type(message['source_sequence']) is not int or not -(2**63) <= message['source_sequence'] < 2**63):
        raise ContractError('SOURCE_SEQUENCE_INVALID')
    if type(message.get('source_text_complete')) is not bool:
        raise ContractError('SOURCE_QUALITY_NOT_BOOLEAN')
    if message.get('content_type', 'text') not in ('text', 'image', 'mixed'):
        raise ContractError('MESSAGE_CONTENT_TYPE_INVALID')
    attachments = message.get('original_images', [])
    if not isinstance(attachments, list) or len(attachments) > 16:
        raise ContractError('IMAGE_LIST_INVALID')
    for image in attachments:
        if not isinstance(image, dict) or not isinstance(image.get('status'), str) or not image['status']:
            raise ContractError('IMAGE_STATUS_INVALID')
        if image['status'] == 'available':
            decode_image(image)
    # The workflow interprets missing image evidence explicitly when image/mixed is selected.
    if attachments and message.get('content_type', 'text') == 'text':
        message = {**message, 'content_type': 'mixed' if message['raw_text'] else 'image'}
    return message


def decode_image(image):
    try:
        data = base64.b64decode(image['data_base64'], validate=True)
    except (KeyError, TypeError, ValueError):
        raise ContractError('IMAGE_BYTES_INVALID') from None
    if (not data or type(image.get('size_bytes')) is not int or len(data) != image['size_bytes']
            or hashlib.sha256(data).hexdigest() != image.get('sha256')):
        raise ContractError('IMAGE_IDENTITY_MISMATCH')
    return {'bytes': data, 'sha256': image['sha256']}


def api_token(variable, token=None):
    token = required(variable) if token is None else token
    if not isinstance(token, str) or not token or any(ord(ch) < 33 or ord(ch) > 126 for ch in token):
        raise ContractError(variable + '_INVALID')
    return token


class ReceiverConfig:
    def __init__(self):
        encoded = os.environ.get('QIDIAN_SOURCE_KEYS_JSON')
        if encoded:
            try:
                sources = json.loads(encoded)
            except ValueError:
                raise ContractError('QIDIAN_SOURCE_KEYS_JSON_INVALID') from None
            if not isinstance(sources, dict) or not sources:
                raise ContractError('QIDIAN_SOURCE_KEYS_JSON_INVALID')
        else:
            sources = {required('QIDIAN_SOURCE_ID'): required('QIDIAN_API_KEY')}
        self.tokens = {}
        for source_id, token in sources.items():
            if not source_id.strip() or len(source_id) > 255 or not isinstance(token, str):
                raise ContractError('QIDIAN_SOURCE_KEYS_INVALID')
            fingerprint = hashlib.sha256(('Bearer ' + api_token('QIDIAN_API_KEY', token)).encode()).digest()
            if fingerprint in self.tokens:
                raise ContractError('QIDIAN_SOURCE_KEY_DUPLICATE')
            self.tokens[fingerprint] = source_id
        self.host = os.environ.get('QIDIAN_LISTEN_HOST', '127.0.0.1')
        self.port = integer('QIDIAN_LISTEN_PORT', 8080, 1, 65535)
        cert = os.environ.get('QIDIAN_TLS_CERT')
        key = os.environ.get('QIDIAN_TLS_KEY')
        if bool(cert) != bool(key):
            raise ContractError('QIDIAN_TLS_PAIR_REQUIRED')
        self.tls = None
        if cert:
            self.tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            self.tls.load_cert_chain(cert, key)


def receive_batch(body, store, source_id):
    from runtime import outbox
    if (not isinstance(body, dict) or body.get('protocol') != 'huaxia.qidian.v1'
            or body.get('source_id') != source_id):
        raise ContractError('QIDIAN_SOURCE_MISMATCH')
    batch_id = body.get('batch_id')
    if not isinstance(batch_id, str) or not re.fullmatch('[a-f0-9]{32}', batch_id):
        raise ContractError('BATCH_ID_INVALID')
    status = body.get('status')
    if not isinstance(status, dict) or any(
            k not in status or status[k] is not None and type(status[k]) is not bool
            for k in ('client_running', 'logged_in', 'online')):
        raise ContractError('CLIENT_STATUS_INVALID')
    if 'account_id' not in status or status['account_id'] is not None and (
            not isinstance(status['account_id'], str) or not status['account_id'].strip()):
        raise ContractError('CLIENT_ACCOUNT_INVALID')
    if not isinstance(status.get('capture_status'), str) or not re.fullmatch('[a-z][a-z0-9_]{0,63}', status['capture_status']):
        raise ContractError('CAPTURE_STATUS_INVALID')
    try:
        observed = datetime.fromisoformat(status['observed_at'].replace('Z', '+00:00'))
        if observed.utcoffset() != timedelta(0):
            raise ValueError
    except (AttributeError, KeyError, ValueError):
        raise ContractError('OBSERVED_AT_INVALID') from None
    messages = body.get('messages')
    if not isinstance(messages, list) or len(messages) > 100:
        raise ContractError('QIDIAN_BATCH_SIZE_INVALID')
    # Keep the wire identity stable for an exact replay, including captured heartbeat data.
    accepted = dict(body, messages=[wire_message(m) for m in messages])
    outbox.accept_batch(store, accepted)
    return {'protocol': 'huaxia.qidian.v1', 'source_id': source_id, 'batch_id': batch_id, 'accepted': True}


class StorePool:
    """Lightweight bounded LIFO connection pool for reusing MySQLStore instances across polls and HTTP POSTs."""

    def __init__(self, factory, max_idle=16):
        self._factory = factory
        self._max_idle = max(1, int(max_idle))
        self._idle = queue.LifoQueue(maxsize=self._max_idle)
        self._lock = threading.Lock()
        self._closed = False

    @staticmethod
    def _is_healthy(store):
        ping_store = getattr(store, 'ping', None)
        if callable(ping_store):
            try:
                return bool(ping_store(reconnect=True))
            except TypeError:
                try:
                    return bool(ping_store())
                except Exception:
                    return False
            except Exception:
                return False
        db = getattr(store, 'db', None)
        if db is None:
            return True
        if getattr(db, 'open', True) is False:
            return False
        ping_db = getattr(db, 'ping', None)
        if callable(ping_db):
            try:
                ping_db(reconnect=True)
            except TypeError:
                try:
                    ping_db()
                except Exception:
                    return False
            except Exception:
                return False
        return True

    @staticmethod
    def _close_quietly(store):
        try:
            store.close()
        except Exception:
            pass

    def acquire(self):
        """Return (store, reused_from_pool)."""
        while True:
            try:
                store = self._idle.get_nowait()
            except queue.Empty:
                return self._factory(), False
            if self._is_healthy(store):
                return store, True
            self._close_quietly(store)

    def release(self, store, *, healthy=True):
        if store is None:
            return
        should_close = not healthy
        if not should_close:
            db = getattr(store, 'db', None)
            if db is not None and getattr(db, 'open', True) is False:
                should_close = True
        if not should_close:
            with self._lock:
                if self._closed:
                    should_close = True
                else:
                    try:
                        self._idle.put_nowait(store)
                    except queue.Full:
                        should_close = True
        if should_close:
            self._close_quietly(store)

    def close(self):
        stores = []
        with self._lock:
            self._closed = True
            while True:
                try:
                    stores.append(self._idle.get_nowait())
                except queue.Empty:
                    break
        for store in stores:
            self._close_quietly(store)


def _is_transient_db_drop(exc):
    if isinstance(exc, (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, TimeoutError)):
        return True
    mod = type(exc).__module__.split('.', 1)[0]
    if mod == 'pymysql':
        name = type(exc).__name__
        if name in ('OperationalError', 'InterfaceError'):
            return True
    return False


class BatchHandler(http.server.BaseHTTPRequestHandler):
    server_version = 'HuaxiaIngress/1'
    sys_version = ''

    def log_message(self, fmt, *args):
        # Never write arbitrary request paths, headers or payloads to the service journal.
        pass

    def reply(self, status, body):
        encoded = json.dumps(body, ensure_ascii=True).encode('ascii')
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(encoded)))
        if status == 200 and body.get('accepted') is True and body.get('protocol') == 'huaxia.qidian.v1':
            self.send_header('X-Huaxia-Batch-ID', body['batch_id'])
        self.end_headers()
        self.wfile.write(encoded)

    def do_POST(self):
        started = time.monotonic()
        client_ip = self.client_address[0] if self.client_address else "-"
        if self.path == '/v1/entities/fuzzy-match':
            return self.fuzzy_match()
        if self.path != '/v1/qidian/batches':
            log_warn("INGRESS", "http_route_not_found", client_ip=client_ip, path=preview_text(self.path, 80))
            return self.reply(404, {'error': 'NOT_FOUND'})
        source_id = self.authorized()
        if source_id is None:
            log_warn(
                "INGRESS",
                "batch_auth_rejected",
                client_ip=client_ip,
                has_auth=bool(self.headers.get('Authorization')),
                gateway_source=self.headers.get('X-Huaxia-Verified-Source'),
            )
            return self.reply(401, {'error': 'AUTH_REQUIRED'})
        body = self.read_json(64 * 1024 * 1024)
        if body is None:
            log_warn(
                "INGRESS",
                "batch_body_rejected",
                client_ip=client_ip,
                source_id=source_id,
                content_type=self.headers.get_content_type(),
                content_length=self.headers.get('Content-Length'),
            )
            return None
        messages = body.get('messages') if isinstance(body, dict) and isinstance(body.get('messages'), list) else []
        sessions = sorted({
            f"{m.get('source_account_id', '?')}->{m.get('conversation_id', '?')}"
            for m in messages if isinstance(m, dict)
        })
        image_msgs = sum(1 for m in messages if isinstance(m, dict) and m.get('original_images'))
        batch_id = body.get('batch_id') if isinstance(body, dict) else None
        status_meta = body.get('status') if isinstance(body, dict) and isinstance(body.get('status'), dict) else {}
        log_info(
            "INGRESS",
            "batch_received",
            client_ip=client_ip,
            source_id=source_id,
            batch_id=batch_id,
            kind="heartbeat" if not messages else "messages",
            messages=len(messages),
            sessions=sessions if sessions else None,
            image_messages=image_msgs,
            account_id=status_meta.get('account_id'),
            capture_status=status_meta.get('capture_status'),
            online=status_meta.get('online'),
        )
        try:
            pool = getattr(self.server, 'store_pool', None)
            use_pool = pool is not None and getattr(pool, '_factory', None) is self.server.store_factory
            if use_pool:
                for attempt in (1, 2):
                    store, reused = pool.acquire()
                    healthy = True
                    try:
                        ack = receive_batch(body, store, source_id)
                        break
                    except (ContractError, KeyError, TypeError, ValueError, RecursionError):
                        raise
                    except Exception as exc:
                        healthy = False
                        if attempt == 1 and reused and _is_transient_db_drop(exc):
                            continue
                        raise
                    finally:
                        pool.release(store, healthy=healthy)
            else:
                store = self.server.store_factory()
                try:
                    ack = receive_batch(body, store, source_id)
                finally:
                    store.close()
        except ContractError as exc:
            http_code = 409 if str(exc) == 'BATCH_ID_CONFLICT' else 422
            log_warn(
                "INGRESS",
                "batch_contract_error",
                client_ip=client_ip,
                source_id=source_id,
                batch_id=batch_id,
                status=http_code,
                reason=str(exc),
                elapsed_ms=(time.monotonic() - started) * 1000,
            )
            return self.reply(http_code, {'error': str(exc)})
        except (KeyError, TypeError, ValueError, RecursionError) as exc:
            if str(exc) == 'MESSAGE_ID_CONTENT_CONFLICT':
                log_warn("INGRESS", "batch_message_conflict", client_ip=client_ip, source_id=source_id, batch_id=batch_id)
                return self.reply(409, {'error': 'MESSAGE_ID_CONTENT_CONFLICT'})
            log_warn(
                "INGRESS",
                "batch_validation_failed",
                client_ip=client_ip,
                source_id=source_id,
                batch_id=batch_id,
                reason=str(exc) if type(exc) is ValueError else type(exc).__name__,
                elapsed_ms=(time.monotonic() - started) * 1000,
            )
            return self.reply(422, {'error': 'INVALID_BATCH'})
        except Exception as exc:
            log_error(
                "INGRESS",
                "batch_storage_unavailable",
                client_ip=client_ip,
                source_id=source_id,
                batch_id=batch_id,
                error_type=type(exc).__name__,
                elapsed_ms=(time.monotonic() - started) * 1000,
            )
            return self.reply(503, {'error': 'STORAGE_UNAVAILABLE'})
        redis_client = getattr(self.server, 'redis', None)
        if redis_client is not None and isinstance(status_meta, dict):
            redis_client.record_heartbeat(source_id, status_meta)
        has_msgs = bool(body.get('messages'))
        notify = getattr(self.server, 'on_batch_accepted', None)
        if callable(notify) and has_msgs:
            notify()
        self.reply(200, ack)
        log_info(
            "INGRESS",
            "batch_acknowledged",
            client_ip=client_ip,
            source_id=source_id,
            batch_id=batch_id,
            messages=len(messages),
            woke_parse_workers=bool(callable(notify) and has_msgs),
            elapsed_ms=(time.monotonic() - started) * 1000,
        )

    def authorized(self):
        auth = self.headers.get_all('Authorization', [])
        if len(auth) != 1:
            return None
        source_id = self.server.config.tokens.get(hashlib.sha256(auth[0].encode('utf-8')).digest())
        # The DMZ gateway overwrites this header with its client-certificate mapping.
        # Direct intranet connections retain bearer authentication without the header.
        gateway = self.headers.get_all('X-Huaxia-Verified-Source', [])
        if gateway and gateway != [source_id]:
            return None
        return source_id

    def read_json(self, limit):
        if self.headers.get_content_type() != 'application/json':
            self.reply(415, {'error': 'JSON_REQUIRED'})
            return None
        lengths = self.headers.get_all('Content-Length', [])
        if len(lengths) != 1 or self.headers.get('Transfer-Encoding') or not re.fullmatch('[0-9]{1,10}', lengths[0]):
            self.reply(400, {'error': 'CONTENT_LENGTH_REQUIRED'})
            return None
        length = int(lengths[0])
        if not 0 < length <= limit:
            self.reply(413, {'error': 'BODY_SIZE_INVALID'})
            return None
        try:
            raw = self.rfile.read(length)
            if len(raw) != length:
                raise ValueError
            body = json.loads(raw, parse_constant=lambda _c: (_ for _ in ()).throw(ValueError("NON_STANDARD_JSON")))
            if body is None:
                raise ValueError
            return body
        except (ValueError, UnicodeError, OSError, RecursionError):
            self.reply(400, {'error': 'INVALID_JSON'})
            return None

    def fuzzy_match(self):
        started = time.monotonic()
        client_ip = self.client_address[0] if self.client_address else "-"
        source_id = self.authorized()
        if source_id is None:
            log_warn("INGRESS", "fuzzy_match_auth_rejected", client_ip=client_ip)
            return self.reply(401, {'error': 'AUTH_REQUIRED'})
        body = self.read_json(64 * 1024)
        if body is None:
            log_warn("INGRESS", "fuzzy_match_body_rejected", client_ip=client_ip, source_id=source_id)
            return None
        catalog = getattr(self.server, 'es', None)
        if catalog is None:
            log_warn("INGRESS", "fuzzy_match_es_not_configured", client_ip=client_ip, source_id=source_id)
            return self.reply(503, {'error': 'ELASTICSEARCH_NOT_CONFIGURED'})
        from runtime.es_search import EsLookupError
        if not self.server.search_slots.acquire(blocking=False):
            log_warn("INGRESS", "fuzzy_match_busy", client_ip=client_ip, source_id=source_id)
            return self.reply(503, {'error': 'SEARCH_BUSY'})
        try:
            redis_client = getattr(self.server, 'redis', None)
            result = catalog.match(body, redis_client=redis_client)
            log_info(
                "INGRESS",
                "fuzzy_match_completed",
                client_ip=client_ip,
                source_id=source_id,
                types=body.get('entity_types') if isinstance(body, dict) else None,
                matches=len(result.get('matches', [])),
                truncated=result.get('truncated'),
                elapsed_ms=(time.monotonic() - started) * 1000,
            )
            return self.reply(200, result)
        except ContractError as exc:
            log_warn(
                "INGRESS",
                "fuzzy_match_contract_error",
                client_ip=client_ip,
                source_id=source_id,
                reason=str(exc),
                elapsed_ms=(time.monotonic() - started) * 1000,
            )
            return self.reply(422, {'error': str(exc)})
        except EsLookupError as exc:
            log_error(
                "INGRESS",
                "fuzzy_match_es_failed",
                client_ip=client_ip,
                source_id=source_id,
                reason=str(exc),
                elapsed_ms=(time.monotonic() - started) * 1000,
            )
            return self.reply(503, {'error': str(exc)})
        finally:
            self.server.search_slots.release()


class BatchServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    request_queue_size = 256

    def __init__(self, address, handler, *, search_max_concurrency=None):
        # Limit memory-intensive bodies and keep capacity for concurrent session batch receipts while ES is slow.
        search_limit = (
            max(1, int(search_max_concurrency))
            if search_max_concurrency is not None
            else integer('SEARCH_MAX_CONCURRENCY', 8, 1, 128)
        )
        work_limit = max(integer('INGRESS_MAX_CONCURRENCY', 16, 1, 256), search_limit)
        self.work_slots = threading.BoundedSemaphore(work_limit)
        self.search_slots = threading.BoundedSemaphore(search_limit)
        self.store_pool = None
        super().__init__(address, handler)

    def server_close(self):
        pool = getattr(self, 'store_pool', None)
        if pool is not None:
            pool.close()
        super().server_close()

    def process_request(self, request, client_address):
        if not self.work_slots.acquire(blocking=False):
            # No request thread available; let the gateway and persistent sender handle backpressure.
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self.work_slots.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.work_slots.release()

    def get_request(self):
        conn, address = super().get_request()
        conn.settimeout(30)
        return conn, address

    def handle_error(self, request, client_address):
        # BaseServer otherwise emits a traceback with untrusted exception details.
        pass


def make_server(config, store_factory):
    server = BatchServer((config.host, config.port), BatchHandler)
    server.config = config
    server.store_factory = store_factory
    server.store_pool = StorePool(store_factory, max_idle=integer('MYSQL_POOL_MAX_IDLE', 16, 1, 128))
    if config.tls:
        server.socket = config.tls.wrap_socket(server.socket, server_side=True, do_handshake_on_connect=False)
    server.timeout = 0.5
    return server
