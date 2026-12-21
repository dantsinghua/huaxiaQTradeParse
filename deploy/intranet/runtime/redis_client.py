"""Pure-stdlib RESP2 Redis client for optional intranet Redis coordination, caching, and health telemetry."""
import hashlib
import json
import os
import queue
import socket
import ssl
import threading
import time
import urllib.parse

from runtime.feed import ContractError, integer
from runtime.obs_log import log_debug, log_error, log_info, log_warn, redact_url, short_id


class RedisError(Exception):
    def __init__(self, code="REDIS_UNAVAILABLE"):
        self.code = code
        super().__init__(code)


def _env_bool(name, default=False):
    raw = os.environ.get(name, "").strip().lower()
    if not raw:
        return default
    if raw in ("1", "true", "yes", "on"):
        return True
    if raw in ("0", "false", "no", "off"):
        return False
    raise ContractError(name + "_INVALID")


class _RespSocket:
    """Minimal synchronous RESP2 wire connection over TCP or TLS."""

    def __init__(self, host, port, timeout, tls=False, ca_file=None):
        raw_sock = socket.create_connection((host, port), timeout=timeout)
        raw_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        if tls:
            ctx = ssl.create_default_context(cafile=ca_file or None)
            self.sock = ctx.wrap_socket(raw_sock, server_hostname=host)
        else:
            self.sock = raw_sock
        self.sock.settimeout(timeout)
        self.reader = self.sock.makefile("rb")

    def close(self):
        try:
            self.reader.close()
        except Exception:
            pass
        try:
            self.sock.close()
        except Exception:
            pass

    def execute(self, *parts):
        chunks = [f"*{len(parts)}\r\n".encode("ascii")]
        for part in parts:
            if isinstance(part, bytes):
                raw = part
            else:
                raw = str(part).encode("utf-8")
            chunks.append(f"${len(raw)}\r\n".encode("ascii"))
            chunks.append(raw)
            chunks.append(b"\r\n")
        self.sock.sendall(b"".join(chunks))
        return self._read_reply()

    def _readline(self):
        line = self.reader.readline()
        if not line or not line.endswith(b"\r\n"):
            raise RedisError("REDIS_EOF")
        return line[:-2]

    def _read_exact(self, size):
        data = self.reader.read(size)
        if data is None or len(data) != size:
            raise RedisError("REDIS_EOF")
        return data

    def _read_reply(self):
        head = self._readline()
        if not head:
            raise RedisError("REDIS_PROTOCOL_ERROR")
        prefix = head[:1]
        body = head[1:]
        if prefix == b"+":
            return body.decode("utf-8", errors="replace")
        if prefix == b"-":
            err_msg = body.decode("utf-8", errors="replace")
            code = err_msg.split(" ", 1)[0].upper() if err_msg else "ERR"
            raise RedisError(f"REDIS_SERVER_{code}")
        if prefix == b":":
            return int(body)
        if prefix == b"$":
            length = int(body)
            if length < 0:
                return None
            payload = self._read_exact(length)
            if self._read_exact(2) != b"\r\n":
                raise RedisError("REDIS_PROTOCOL_ERROR")
            return payload.decode("utf-8", errors="replace")
        if prefix == b"*":
            count = int(body)
            if count < 0:
                return None
            return [self._read_reply() for _ in range(count)]
        raise RedisError("REDIS_PROTOCOL_ERROR")


class RedisClient:
    """Thread-safe Redis helper with bounded connection pooling, circuit breaker, and non-fatal degradation."""

    def __init__(self, host, port=6379, db=0, username=None, password=None, tls=False,
                 ca_file=None, timeout=3, key_prefix="huaxia", cache_ttl=60, display_url=None,
                 max_connections=None, cb_failure_threshold=None, cb_open_seconds=None):
        self.host = host
        self.port = port
        self.db = db
        self.username = username or None
        self.password = password or None
        self.tls = tls
        self.ca_file = ca_file
        self.timeout = timeout
        self.key_prefix = key_prefix.strip(":") or "huaxia"
        self.cache_ttl = cache_ttl
        self.display_url = display_url or f"{'rediss' if tls else 'redis'}://{host}:{port}/{db}"
        self.max_connections = max(
            1,
            int(max_connections) if max_connections is not None else integer("REDIS_MAX_CONNECTIONS", 16, 1, 128),
        )
        self.cb_failure_threshold = max(
            1,
            int(cb_failure_threshold)
            if cb_failure_threshold is not None
            else integer("REDIS_CB_FAILURE_THRESHOLD", 3, 1, 50),
        )
        self.cb_open_seconds = max(
            0.1,
            float(cb_open_seconds)
            if cb_open_seconds is not None
            else float(integer("REDIS_CB_OPEN_SECONDS", 15, 1, 300)),
        )
        self._pool = queue.LifoQueue(maxsize=self.max_connections)
        self._pool_lock = threading.Lock()
        self._pool_gen = 0
        self._cb_lock = threading.Lock()
        self._cb_failures = 0
        self._cb_opened_until = 0.0
        self._cb_half_open_probe = False

    def _key(self, *segments):
        return ":".join((self.key_prefix, *(str(s) for s in segments)))

    def _cb_acquire(self):
        with self._cb_lock:
            if self._cb_opened_until <= 0.0:
                return False
            if time.monotonic() < self._cb_opened_until:
                raise RedisError("REDIS_CIRCUIT_OPEN")
            if self._cb_half_open_probe:
                raise RedisError("REDIS_CIRCUIT_OPEN")
            self._cb_half_open_probe = True
            return True

    def _cb_record_success(self, is_probe):
        with self._cb_lock:
            self._cb_failures = 0
            self._cb_opened_until = 0.0
            if is_probe:
                self._cb_half_open_probe = False

    def _cb_record_transport_failure(self, is_probe):
        with self._cb_lock:
            self._cb_failures += 1
            if is_probe or self._cb_failures >= self.cb_failure_threshold:
                self._cb_opened_until = time.monotonic() + self.cb_open_seconds
                self._cb_half_open_probe = False

    def _cb_release_probe(self, is_probe):
        if not is_probe:
            return
        with self._cb_lock:
            if self._cb_half_open_probe:
                self._cb_half_open_probe = False

    def circuit_state(self):
        now = time.monotonic()
        with self._cb_lock:
            rem = max(0.0, self._cb_opened_until - now) if self._cb_opened_until > 0.0 else 0.0
            if rem > 0.0:
                state = "open"
            elif self._cb_half_open_probe:
                state = "half_open"
            else:
                state = "closed"
            return {
                "state": state,
                "consecutive_failures": self._cb_failures,
                "remaining_open_seconds": round(rem, 2),
            }

    def _connect(self):
        started = time.monotonic()
        conn = _RespSocket(self.host, self.port, timeout=self.timeout, tls=self.tls, ca_file=self.ca_file)
        try:
            if self.password is not None:
                if self.username:
                    conn.execute("AUTH", self.username, self.password)
                else:
                    conn.execute("AUTH", self.password)
            if self.db:
                conn.execute("SELECT", self.db)
            elapsed_ms = (time.monotonic() - started) * 1000
            log_info(
                "REDIS",
                "redis_connection_opened",
                endpoint=self.display_url,
                db=self.db,
                tls=self.tls,
                auth=bool(self.password),
                elapsed_ms=elapsed_ms,
            )
            return conn
        except Exception:
            conn.close()
            raise

    def _acquire_conn(self):
        with self._pool_lock:
            gen = self._pool_gen
        try:
            conn = self._pool.get_nowait()
            return conn, True, gen
        except queue.Empty:
            return self._connect(), False, gen

    def _release_conn(self, conn, gen):
        if conn is None:
            return
        should_close = False
        with self._pool_lock:
            if gen != self._pool_gen:
                should_close = True
            else:
                try:
                    self._pool.put_nowait(conn)
                except queue.Full:
                    should_close = True
        if should_close:
            conn.close()

    def _drain_pool(self):
        conns = []
        with self._pool_lock:
            self._pool_gen += 1
            while True:
                try:
                    conns.append(self._pool.get_nowait())
                except queue.Empty:
                    break
        for conn in conns:
            conn.close()

    def command(self, *parts):
        started = time.monotonic()
        op = str(parts[0]).upper() if parts else "UNKNOWN"
        is_probe = self._cb_acquire()
        settled = False
        try:
            for attempt in (1, 2):
                conn = None
                reused = False
                gen = self._pool_gen
                try:
                    conn, reused, gen = self._acquire_conn()
                    reply = conn.execute(*parts)
                    self._release_conn(conn, gen)
                    conn = None
                    self._cb_record_success(is_probe)
                    settled = True
                    log_debug(
                        "REDIS",
                        "redis_cmd_ok",
                        op=op,
                        key=parts[1] if len(parts) > 1 else None,
                        attempt=attempt,
                        reused=reused,
                        elapsed_ms=(time.monotonic() - started) * 1000,
                    )
                    return reply
                except RedisError as exc:
                    if conn is not None:
                        conn.close()
                    if exc.code == "REDIS_EOF":
                        if attempt == 1 and reused:
                            continue
                        self._cb_record_transport_failure(is_probe)
                        settled = True
                    else:
                        # Server-level error (e.g. NOSCRIPT/ERR) proves Redis is reachable; do not trip circuit.
                        self._cb_record_success(is_probe)
                        settled = True
                    log_warn(
                        "REDIS",
                        "redis_cmd_failed",
                        op=op,
                        key=parts[1] if len(parts) > 1 else None,
                        reason=exc.code,
                        elapsed_ms=(time.monotonic() - started) * 1000,
                    )
                    raise
                except (OSError, ssl.SSLError, ValueError) as exc:
                    if conn is not None:
                        conn.close()
                    if attempt == 1 and reused:
                        continue
                    self._cb_record_transport_failure(is_probe)
                    settled = True
                    log_warn(
                        "REDIS",
                        "redis_transport_error",
                        op=op,
                        key=parts[1] if len(parts) > 1 else None,
                        error_type=type(exc).__name__,
                        elapsed_ms=(time.monotonic() - started) * 1000,
                    )
                    raise RedisError("REDIS_UNAVAILABLE") from None
        finally:
            if is_probe and not settled:
                self._cb_release_probe(is_probe)

    def close(self):
        self._drain_pool()

    def ping_info(self):
        started = time.monotonic()
        pong = self.command("PING")
        if pong != "PONG":
            raise RedisError("REDIS_PING_INVALID")
        info_raw = self.command("INFO")
        parsed = {}
        if isinstance(info_raw, str):
            for line in info_raw.splitlines():
                if ":" in line and not line.startswith("#"):
                    k, v = line.split(":", 1)
                    parsed[k.strip()] = v.strip()
        elapsed_ms = (time.monotonic() - started) * 1000
        summary = {
            "endpoint": self.display_url,
            "db": self.db,
            "tls": self.tls,
            "redis_version": parsed.get("redis_version", "unknown"),
            "role": parsed.get("role", "unknown"),
            "connected_clients": parsed.get("connected_clients", "?"),
            "used_memory_human": parsed.get("used_memory_human", "?"),
            "uptime_in_seconds": parsed.get("uptime_in_seconds", "?"),
            "latency_ms": round(elapsed_ms, 2),
        }
        log_info("REDIS", "redis_health_ok", **summary)
        return summary

    def acquire_session_lock(self, lane, scope_key, token, ttl_seconds):
        """Mirror session lock into Redis (non-fatal fallback if Redis is unreachable)."""
        key = self._key("lock", lane, scope_key)
        ttl_ms = max(1000, int(ttl_seconds * 1000))
        started = time.monotonic()
        try:
            res = self.command("SET", key, token, "NX", "PX", ttl_ms)
            acquired = res == "OK"
            elapsed_ms = (time.monotonic() - started) * 1000
            if acquired:
                log_info(
                    "REDIS",
                    "session_lock_acquired",
                    lane=lane,
                    scope=short_id(scope_key),
                    lease=short_id(token, 8),
                    ttl_s=ttl_seconds,
                    elapsed_ms=elapsed_ms,
                )
            else:
                log_info(
                    "REDIS",
                    "session_lock_busy",
                    lane=lane,
                    scope=short_id(scope_key),
                    elapsed_ms=elapsed_ms,
                )
            return acquired
        except RedisError as exc:
            log_warn(
                "REDIS",
                "session_lock_fallback_mysql",
                lane=lane,
                scope=short_id(scope_key),
                reason=exc.code,
                detail="Redis 不可达，自动降级为 MySQL InnoDB 会话租约锁继续处理",
            )
            return True

    def renew_session_lock(self, lane, scope_key, token, ttl_seconds):
        key = self._key("lock", lane, scope_key)
        lua = ("if redis.call('get',KEYS[1])==ARGV[1] then "
               "return redis.call('pexpire',KEYS[1],ARGV[2]) else return 0 end")
        try:
            return bool(self.command("EVAL", lua, 1, key, token, max(1000, int(ttl_seconds * 1000))))
        except RedisError as exc:
            log_warn("REDIS", "session_renew_fallback_mysql", lane=lane,
                     scope=short_id(scope_key), reason=exc.code)
            return False

    def release_session_lock(self, lane, scope_key, token):
        key = self._key("lock", lane, scope_key)
        started = time.monotonic()
        lua = "if redis.call('get',KEYS[1])==ARGV[1] then return redis.call('del',KEYS[1]) else return 0 end"
        try:
            # 不能把验证和释放拆成两次请求。无法执行原子释放时，让已有 TTL 自然到期。
            removed = self.command("EVAL", lua, 1, key, token)
            log_debug(
                "REDIS",
                "session_lock_released",
                lane=lane,
                scope=short_id(scope_key),
                lease=short_id(token, 8),
                removed=bool(removed),
                elapsed_ms=(time.monotonic() - started) * 1000,
            )
        except RedisError as exc:
            log_warn(
                "REDIS",
                "session_lock_release_skipped",
                lane=lane,
                scope=short_id(scope_key),
                reason=exc.code,
            )

    def record_heartbeat(self, source_id, status_dict, ttl_seconds=300):
        key = self._key("heartbeat", source_id)
        payload = json.dumps(status_dict, ensure_ascii=False, separators=(",", ":"))
        started = time.monotonic()
        try:
            self.command("SET", key, payload, "EX", max(10, int(ttl_seconds)))
            log_info(
                "REDIS",
                "heartbeat_mirrored",
                source_id=source_id,
                account_id=status_dict.get("account_id"),
                capture_status=status_dict.get("capture_status"),
                ttl_s=ttl_seconds,
                elapsed_ms=(time.monotonic() - started) * 1000,
            )
        except RedisError as exc:
            log_warn("REDIS", "heartbeat_mirror_failed", source_id=source_id, reason=exc.code)

    def _es_cache_key(self, index_name, query_body):
        epoch_key = self._key("es_epoch", index_name)
        epoch = self.command("GET", epoch_key) or "0"
        canonical = json.dumps(query_body, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:24]
        return self._key("es_match", index_name, f"v{epoch}", digest)

    def cache_get_es_match(self, index_name, query_body):
        if self.cache_ttl <= 0:
            return None
        started = time.monotonic()
        try:
            key = self._es_cache_key(index_name, query_body)
            cached = self.command("GET", key)
            elapsed_ms = (time.monotonic() - started) * 1000
            if cached:
                parsed = json.loads(cached)
                log_info(
                    "REDIS",
                    "es_cache_hit",
                    index=index_name,
                    key=key,
                    matches=len(parsed.get("matches", [])),
                    bytes=len(cached),
                    elapsed_ms=elapsed_ms,
                )
                return parsed
            log_info("REDIS", "es_cache_miss", index=index_name, key=key, elapsed_ms=elapsed_ms)
            return None
        except (RedisError, ValueError) as exc:
            log_warn(
                "REDIS",
                "es_cache_get_degraded",
                index=index_name,
                reason=getattr(exc, "code", type(exc).__name__),
            )
            return None

    def cache_set_es_match(self, index_name, query_body, response):
        if self.cache_ttl <= 0:
            return
        started = time.monotonic()
        try:
            key = self._es_cache_key(index_name, query_body)
            payload = json.dumps(response, ensure_ascii=False, separators=(",", ":"))
            self.command("SET", key, payload, "EX", self.cache_ttl)
            log_info(
                "REDIS",
                "es_cache_set",
                index=index_name,
                key=key,
                matches=len(response.get("matches", [])),
                bytes=len(payload),
                ttl_s=self.cache_ttl,
                elapsed_ms=(time.monotonic() - started) * 1000,
            )
        except RedisError as exc:
            log_warn("REDIS", "es_cache_set_degraded", index=index_name, reason=exc.code)

    def bump_es_index_epoch(self, index_name):
        epoch_key = self._key("es_epoch", index_name)
        started = time.monotonic()
        try:
            new_epoch = self.command("INCR", epoch_key)
            log_info(
                "REDIS",
                "es_cache_epoch_bumped",
                index=index_name,
                epoch_key=epoch_key,
                new_epoch=new_epoch,
                elapsed_ms=(time.monotonic() - started) * 1000,
            )
            return new_epoch
        except RedisError as exc:
            log_warn("REDIS", "es_cache_epoch_bump_failed", index=index_name, reason=exc.code)
            return None


def load_redis(log_when_disabled=False):
    """Build a RedisClient from REDIS_URL or REDIS_HOST, or return None if unconfigured."""
    raw_url = os.environ.get("REDIS_URL", "").strip()
    raw_host = os.environ.get("REDIS_HOST", "").strip()
    if not raw_url and not raw_host:
        if log_when_disabled:
            log_info(
                "REDIS",
                "redis_disabled",
                mode="mysql_innodb_native",
                detail="REDIS_URL/REDIS_HOST 未配置，会话并发锁与状态存储直接使用 MySQL InnoDB 与进程协调器",
            )
        return None

    timeout = integer("REDIS_TIMEOUT_SECONDS", 3, 1, 60)
    cache_ttl = integer("REDIS_CACHE_TTL_SECONDS", 60, 0, 86400)
    prefix = os.environ.get("REDIS_KEY_PREFIX", "huaxia").strip() or "huaxia"
    ca_file = os.environ.get("REDIS_SSL_CA", "").strip() or os.environ.get("HTTP_CA_FILE", "").strip() or None
    if ca_file and not os.path.isfile(ca_file):
        raise ContractError("REDIS_SSL_CA_UNAVAILABLE")

    if raw_url:
        parts = urllib.parse.urlsplit(raw_url)
        if parts.scheme not in ("redis", "rediss") or not parts.hostname:
            raise ContractError("REDIS_URL_INVALID")
        tls = parts.scheme == "rediss"
        try:
            port = parts.port or 6379
        except ValueError:
            raise ContractError("REDIS_URL_INVALID") from None
        if not 1 <= port <= 65535:
            raise ContractError("REDIS_URL_INVALID")
        db_text = parts.path.lstrip("/")
        if not db_text:
            db = integer("REDIS_DB", 0, 0, 64)
        else:
            try:
                db = int(db_text)
            except ValueError:
                raise ContractError("REDIS_DB_INVALID") from None
            if not 0 <= db <= 64:
                raise ContractError("REDIS_DB_INVALID")
        username = urllib.parse.unquote(parts.username) if parts.username else (os.environ.get("REDIS_USERNAME", "").strip() or None)
        password = urllib.parse.unquote(parts.password) if parts.password is not None else (os.environ.get("REDIS_PASSWORD") or None)
        display = redact_url(raw_url)
        host = parts.hostname
    else:
        host = raw_host
        port = integer("REDIS_PORT", 6379, 1, 65535)
        db = integer("REDIS_DB", 0, 0, 64)
        tls = _env_bool("REDIS_TLS", default=False)
        username = os.environ.get("REDIS_USERNAME", "").strip() or None
        password = os.environ.get("REDIS_PASSWORD") or None
        scheme = "rediss" if tls else "redis"
        auth_tag = f"{username or ''}:***@" if password else ""
        display = f"{scheme}://{auth_tag}{host}:{port}/{db}"

    return RedisClient(
        host=host,
        port=port,
        db=db,
        username=username,
        password=password,
        tls=tls,
        ca_file=ca_file,
        timeout=timeout,
        key_prefix=prefix,
        cache_ttl=cache_ttl,
        display_url=display,
    )
