"""Options, credentials and local files: no server needed.

A tiny HTTP server stands in for S3 where the request itself is of interest.
"""

import asyncio
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

import osi_driver_manager as odm

KEYS = dict(access_key_id="AK", secret_access_key="SK")


@pytest.fixture
def server():
    """Answers every GET with "body" and records the request headers."""
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append((self.path, dict(self.headers.items())))
            self.send_response(200)
            self.send_header("Content-Length", "4")
            self.send_header("Last-Modified", "Wed, 30 Dec 2026 00:00:00 GMT")
            self.send_header("ETag", '"e"')
            self.end_headers()
            self.wfile.write(b"body")

        def log_message(self, *args):
            pass

    httpd = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    httpd.requests = requests
    httpd.url = f"http://127.0.0.1:{httpd.server_port}"
    yield httpd
    httpd.shutdown()
    httpd.server_close()


def get(store, key="k"):
    async def main():
        return await store.get(key)

    return asyncio.run(main())


def headers(server):
    path, h = server.requests[-1]
    return path, {k.lower(): v for k, v in h.items()}


def test_unknown_options_are_errors(driver):
    for url in ["s3://b", "gs://b", "http://localhost"]:
        with pytest.raises(OSError, match="unknown option \"regoin\""):
            odm.connect(url, driver=driver, regoin="x", anonymous=None)
    # Names of the wrapped crate are not part of the interface.
    with pytest.raises(OSError, match="unknown option"):
        odm.connect("s3://b", driver=driver, aws_region="x")


def test_errors_do_not_repeat_values(driver):
    for url, options in [
        ("s3://AK:hunter2@bucket", {}),
        ("s3://bucket?sig=hunter2", {}),
        ("s3://bucket", dict(max_retries="hunter2")),
        ("s3://bucket", dict(path_style="hunter2")),
        ("s3://bucket", dict(anonymous="hunter2")),
    ]:
        with pytest.raises(OSError) as e:
            odm.connect(url, driver=driver, **options)
        assert "hunter2" not in str(e.value)


def test_plain_http_needs_permission(driver, monkeypatch):
    with pytest.raises(OSError, match="allow_http=true"):
        odm.connect("s3://b", driver=driver, endpoint="http://localhost:1", **KEYS)
    monkeypatch.setenv("AWS_ENDPOINT_URL", "http://localhost:1")
    with pytest.raises(OSError, match="allow_http=true"):
        odm.connect("s3://b", driver=driver, **KEYS)


def test_capabilities(driver, tmp_path):
    def caps(url, **options):
        return set(odm.connect(url, driver=driver, **options).capabilities())

    custom = dict(endpoint="https://minio.example", **KEYS)
    assert caps("s3://b", **KEYS) == {"put_create", "put_update", "read_after_write", "list_sorted"}
    assert caps("s3://b", conditional_put=False, **KEYS) == {"read_after_write", "list_sorted"}
    assert caps("s3://b", **custom) == set()
    assert caps("s3://b", conditional_put=True, **custom) == {"put_create", "put_update"}
    assert "put_create" in caps("gs://b", anonymous=True)
    assert "put_create" in caps("az://c", account_name="a", anonymous=True)
    assert "put_create" in caps("abfss://c@a.dfs.core.windows.net", anonymous=True)
    assert caps(tmp_path.as_uri()) == {"put_create", "copy_create", "atomic_rename", "read_after_write"}


def test_explicit_credentials_ignore_the_environment(driver, server, monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "ENVKEY")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "ENVSECRET")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "ENVTOKEN")
    monkeypatch.setenv("AWS_REGION", "eu-north-1")
    monkeypatch.setenv("AWS_ENDPOINT_URL_S3", "http://localhost:1")
    options = dict(endpoint=server.url, allow_http=True)

    assert get(odm.connect("s3://b/pre", driver=driver, **options)) == b"body"
    path, h = headers(server)
    assert path == "/b/pre/k"
    assert "ENVKEY/" in h["authorization"] and h["x-amz-security-token"] == "ENVTOKEN"

    get(odm.connect("s3://b", driver=driver, **options, **KEYS))
    _, h = headers(server)
    assert "AK/" in h["authorization"] and "x-amz-security-token" not in h
    assert "/eu-north-1/" in h["authorization"]  # not a credential, so still used

    get(odm.connect("s3://b", driver=driver, region="us-west-2", **options, **KEYS))
    assert "/us-west-2/" in headers(server)[1]["authorization"]

    get(odm.connect("s3://b", driver=driver, anonymous=True, **options))
    assert "authorization" not in headers(server)[1]

    get(odm.connect("s3://b", driver=driver, anonymous=False, **options))
    assert "ENVKEY/" in headers(server)[1]["authorization"]


def test_addressing_style(driver, server):
    port = server.server_port
    options = dict(allow_http=True, **KEYS)
    get(odm.connect("s3://b", driver=driver, endpoint=f"http://127.0.0.1:{port}", path_style=True, **options))
    assert headers(server)[0] == "/b/k"
    for host in ["localhost", "b.localhost"]:  # the bucket is added unless it is there
        get(odm.connect("s3://b", driver=driver, endpoint=f"http://{host}:{port}", path_style=False, **options))
        path, h = headers(server)
        assert path == "/k" and h["host"] == f"b.localhost:{port}"
    with pytest.raises(OSError, match="not an IP address"):
        odm.connect("s3://b", driver=driver, endpoint=f"http://127.0.0.1:{port}", path_style=False, **options)


def test_http(driver, server):
    assert get(odm.connect(f"{server.url}/some/dir", driver=driver)) == b"body"
    assert headers(server)[0] == "/some/dir/k"


def test_max_retries(driver):
    store = odm.connect("s3://b", driver=driver, endpoint="http://127.0.0.1:1", allow_http=True, max_retries=0, **KEYS)
    with pytest.raises(OSError):
        get(store)


def test_local_files(driver, tmp_path):
    root = tmp_path / "with space"
    with pytest.raises(OSError):
        odm.connect(root.as_uri(), driver=driver)
    root.mkdir()

    async def main():
        store = odm.connect(root.as_uri(), driver=driver)
        await store.put_if_absent("a/b", b"x")
        with pytest.raises(FileExistsError):
            await store.put_if_absent("a/b", b"y")
        assert (root / "a/b").read_bytes() == b"x"
        await store.delete("a/b")
        assert list(root.iterdir()) == []

    asyncio.run(main())
