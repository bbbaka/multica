#!/usr/bin/env python3
"""Run the Go clients against the packaged server using disposable local databases."""

import base64
from contextlib import ExitStack, contextmanager
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import time
from urllib.parse import urlsplit
from urllib.request import ProxyHandler, build_opener

SERVER = Path(__file__).resolve().parents[1]
JAR = SERVER / "bin/java/multica-server.jar"
HTTP = build_opener(ProxyHandler({}))


def local_database(name, schemes):
    value = os.environ[name]
    url = urlsplit(value)
    if url.scheme not in schemes or url.hostname not in ("localhost", "127.0.0.1", "::1") or not url.path[1:]:
        raise ValueError(f"{name} must point to a disposable loopback database")
    if url.scheme == "redis" and (not url.path[1:].isdigit() or int(url.path[1:]) == 0):
        raise ValueError(f"{name} must select a nonzero Redis database")
    return value


def ports(count):
    with ExitStack() as stack:
        listeners = [stack.enter_context(socket.socket()) for _ in range(count)]
        for listener in listeners:
            listener.bind(("127.0.0.1", 0))
        return [str(listener.getsockname()[1]) for listener in listeners]


def ready(process, port):
    base = f"http://127.0.0.1:{port}"
    deadline = time.monotonic() + 90
    while process.poll() is None and time.monotonic() < deadline:
        try:
            with HTTP.open(base + "/health", timeout=3) as response:
                if json.load(response)["pid"] != process.pid:
                    raise RuntimeError(f"Port {port} belongs to another process")
            with HTTP.open(base + "/readyz", timeout=3) as response:
                if json.load(response)["status"] == "ok":
                    return
        except OSError:
            time.sleep(0.25)
    raise RuntimeError(f"Java server on port {port} did not become ready")


@contextmanager
def server(env, port, **settings):
    child = dict(env, PORT=port, SERVER_ADDRESS="127.0.0.1", **settings)
    process = subprocess.Popen(["java", "-Xmx384m", "-jar", str(JAR)], cwd=SERVER, env=child)
    try:
        ready(process, port)
        yield
        if process.poll() is not None:
            raise RuntimeError(f"Java server on port {port} exited early")
    finally:
        if process.poll() is None:
            process.terminate()
        try:
            process.wait(timeout=40)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            raise


def check(env, package, pattern, required):
    command = ["bash", "../scripts/go-test-with-agent-cli-guard.sh", "--",
               "go", "test", "-race", "-json", "-count=1", "-run", pattern, package]
    result = subprocess.run(command, cwd=SERVER, env=env, stdout=subprocess.PIPE, text=True)
    passed, skipped = set(), set()
    for line in result.stdout.splitlines():
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            print(line)
            continue
        if "Test" in event and event["Action"] in ("pass", "skip"):
            (passed if event["Action"] == "pass" else skipped).add(event["Test"])
        if result.returncode and "Output" in event:
            print(event["Output"], end="")
    result.check_returncode()
    # TestMain can exit successfully before running any tests if PostgreSQL is unreachable.
    missing = required - passed
    if missing or skipped:
        raise RuntimeError(f"{package} missing {sorted(missing)}, skipped {sorted(skipped)}")
    print(f"{package} passed {len(passed)} tests including subtests", flush=True)


def compare_router(env, redis, enabled):
    api, mail, provider = ports(3)
    flag = str(enabled).lower()
    common = dict(env, MULTICA_TEST_JAVA_PORT=api, MULTICA_TEST_MAIL_PORT=mail,
                  MULTICA_TEST_JAVA_RELAY_REDIS_URL=redis, MULTICA_JAVA_PREFERENCE_WRITES="true",
                  FF_COMPOSIO_MCP_APPS=flag, FF_PLUGINS_V1=flag)
    required = {"TestJavaBackendParity", "TestJavaBackendParity/plugins", "TestJavaBackendPrivateRelay",
                "TestJavaBackendRouteInventory", "TestJavaBackendVerificationDelivery",
                "TestJavaAppsParity", "TestJavaDaemonLiveClient"}
    if enabled:
        for name in ("MULTICA_APPS_SECRET_KEY", "COMPOSIO_API_KEY", "COMPOSIO_STATE_SECRET", "MULTICA_PLUGIN_SECRET_KEY"):
            common[name] = base64.b64encode(secrets.token_bytes(32)).decode()
        common["COMPOSIO_BASE_URL"] = f"http://127.0.0.1:{provider}"
        common["COMPOSIO_CALLBACK_BASE_URL"] = f"http://127.0.0.1:{api}"
        required.add("TestJavaAppsParity/LoopbackProvider")
    print(f"Comparing HTTP handlers with feature switches set to {flag}", flush=True)
    with server(common, api, REDIS_URL=redis, MULTICA_JAVA_REALTIME_RELAY="true",
                RESEND_API_KEY="local-test", RESEND_BASE_URL=f"http://127.0.0.1:{mail}/"):
        check(common, "./cmd/server", "^TestJava(Backend|AppsParity|DaemonLiveClient)", required)
        if not enabled:
            check(common, "./internal/daemon", "^TestJavaServerWebSocketClient$", {"TestJavaServerWebSocketClient"})


def compare_realtime(env, redis):
    api, peer, legacy, collab, callback, model = ports(6)
    # The Go test owns this loopback responder and compares both servers' complete prompts.
    env = dict(env, MULTICA_LLM_BASE_URL=f"http://127.0.0.1:{model}/v1", MULTICA_LLM_DEFAULT_MODEL="fixture")
    java = dict(env, MULTICA_JAVA_PRIMARY="true", REDIS_URL=redis)
    client = dict(env, REDIS_TEST_URL=redis, MULTICA_TEST_REALTIME_JAVA_PORT=api,
                  MULTICA_TEST_REALTIME_PEER_PORT=peer, MULTICA_TEST_REALTIME_LEGACY_PORT=legacy,
                  MULTICA_TEST_REALTIME_COLLAB_PORT=collab, MULTICA_TEST_REALTIME_MODEL_PORT=model)
    print("Comparing WebSocket and collaboration traffic across three JVMs", flush=True)
    with ExitStack() as stack:
        stack.enter_context(server(java, api, REALTIME_RELAY_MODE="sharded",
                                   COLLAB_INTERNAL_URL=f"http://127.0.0.1:{collab}",
                                   COLLAB_CALLBACK_ADDR=f"127.0.0.1:{callback}", COLLAB_SECRET=secrets.token_hex(32)))
        stack.enter_context(server(java, peer, REALTIME_RELAY_MODE="dual", MULTICA_JAVA_REALTIME_RELAY="true"))
        stack.enter_context(server(java, legacy, REALTIME_RELAY_MODE="legacy"))
        scenarios = ("Go", "Java", "ShardedRelay", "DaemonRelay", "LegacyRelay", "Collab",
                     "ChatSuggestions/Go", "ChatSuggestions/Java")
        check(client, "./cmd/server", "^TestJavaRealtimeLive$", {"TestJavaRealtimeLive/" + s for s in scenarios})


def main():
    routes = Path(os.environ["MULTICA_TEST_JAVA_ROUTES"]).resolve(strict=True)
    database = local_database("MULTICA_TEST_DATABASE_URL", ("postgres", "postgresql"))
    relay = local_database("MULTICA_TEST_JAVA_RELAY_REDIS_URL", ("redis",))
    realtime = local_database("MULTICA_TEST_REALTIME_REDIS_URL", ("redis",))
    if relay == realtime:
        raise ValueError("Use separate Redis databases for the two comparisons")
    # Inherit the toolchain only. Never connect the fixture servers to configured mail or cloud providers.
    keys = ("PATH", "HOME", "USER", "JAVA_HOME", "TMPDIR", "LANG", "TZ", "GOPATH", "GOROOT", "GOFLAGS",
            "GOMAXPROCS", "GOTMPDIR", "GOMODCACHE", "GOCACHE", "GOTOOLCHAIN")
    env = {key: os.environ[key] for key in keys if key in os.environ}
    env.update(APP_ENV="test", DO_NOT_TRACK="1", ANALYTICS_DISABLED="true", DATABASE_URL=database,
               MULTICA_TEST_JAVA_ROUTES=str(routes), MULTICA_JAVA_WORKERS="false",
               MULTICA_JAVA_DOMAIN_LISTENERS="false", REALTIME_RELAY_SHARDS="1",
               JWT_SECRET=secrets.token_hex(32), MULTICA_JAVA_SECRET=secrets.token_hex(32),
               MULTICA_VERIFICATION_CODE_SECRET=secrets.token_hex(32))
    compare_router(env, relay, False)
    compare_router(env, relay, True)
    compare_realtime(env, realtime)


if __name__ == "__main__":
    main()
