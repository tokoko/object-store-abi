"""The driver against a real S3 server. Run through examples/rustfs/with-rustfs.sh."""

import asyncio
import os
import posixpath
import uuid

import fsspec.tests.abstract as abstract
import pytest

import osi_driver_manager as odm
from osi_driver_manager.fsspec import OSIFileSystem

if "RUSTFS_ENDPOINT" not in os.environ:
    pytest.skip("needs examples/rustfs/with-rustfs.sh", allow_module_level=True)


def open_store(driver, prefix, url=f"s3://{os.environ['RUSTFS_BUCKET']}", **overrides):
    options = dict(
        endpoint=os.environ["RUSTFS_ENDPOINT"],
        access_key_id=os.environ["RUSTFS_ACCESS_KEY"],
        secret_access_key=os.environ["RUSTFS_SECRET_KEY"],
        allow_http=True,
        conditional_put=True,
        max_retries=2,
    )
    return odm.connect(f"{url}/{prefix}", driver=driver, **{**options, **overrides})


@pytest.fixture
def store(driver):
    return open_store(driver, uuid.uuid4().hex)


def test_operations(store):
    async def main():
        etag = await store.put("a/x", b"hello")
        assert (await store.head("a/x"))["e_tag"] == etag
        assert await store.get("a/x") == b"hello"
        assert await store.get_range("a/x", 1, 3) == b"el"
        await store.put("a/empty", b"")
        assert await store.get("a/empty") == b""
        await store.copy("a/x", "b/y z+ü%20")
        assert [m["path"] for m in await store.list("b")] == ["b/y z+ü%20"]
        assert await store.get("b/y z+ü%20") == b"hello"
        assert (await store.list_dir())["common_prefixes"] == ["a", "b"]
        await store.delete("a/x")
        with pytest.raises(FileNotFoundError):
            await store.get("a/x")

    asyncio.run(main())


def test_only_one_concurrent_create_wins(store):
    async def main():
        for round in range(5):
            bodies = [f"writer {i}".encode() for i in range(16)]
            results = await asyncio.gather(
                *[store.put_if_absent(f"commit/{round}", b) for b in bodies], return_exceptions=True
            )
            winners = [b for b, r in zip(bodies, results) if not isinstance(r, Exception)]
            assert len(winners) == 1, results
            assert all(isinstance(r, (FileExistsError, str)) for r in results), results
            assert await store.get(f"commit/{round}") == winners[0]

    asyncio.run(main())


def test_multipart_and_stream(store):
    parts = [os.urandom(5 << 20), os.urandom(5 << 20), b"tail"]

    async def main():
        upload = await store.put_multipart("big")
        await asyncio.gather(*[upload.put_part(p) for p in parts])
        await upload.complete()
        assert b"".join([c async for c in store.get_stream("big")]) == b"".join(parts)

    asyncio.run(main())


def test_listing_spans_pages(store):
    async def main():
        keys = [f"p/{i:04}" for i in range(1100)]  # S3 pages hold 1000 keys
        for i in range(0, len(keys), 50):
            await asyncio.gather(*[store.put(k, b"x") for k in keys[i : i + 50]])
        assert [m["path"] for m in await store.list("p")] == keys

    asyncio.run(main())


def test_wrong_credentials_and_bucket(driver):
    async def main():
        with pytest.raises(PermissionError):
            await open_store(driver, "x", secret_access_key="wrong").get("k")
        with pytest.raises(PermissionError):
            await open_store(driver, "x", access_key_id=None, secret_access_key=None, anonymous=True).get("k")
        missing = f"s3://missing-{uuid.uuid4().hex}"
        with pytest.raises(FileNotFoundError):
            await open_store(driver, "", url=missing).get("k")

    asyncio.run(main())


class Fixtures(abstract.AbstractFixtures):
    @pytest.fixture
    def fs(self, driver):
        return OSIFileSystem(open_store(driver, uuid.uuid4().hex))

    @pytest.fixture
    def fs_path(self):
        return "base"

    @pytest.fixture
    def fs_join(self):
        return posixpath.join

    @pytest.fixture
    def supports_empty_directories(self):
        return False


class TestCopy(abstract.AbstractCopyTests, Fixtures):
    pass


class TestGet(abstract.AbstractGetTests, Fixtures):
    pass


class TestPut(abstract.AbstractPutTests, Fixtures):
    pass


class TestOpen(abstract.AbstractOpenTests, Fixtures):
    pass


class TestPipe(abstract.AbstractPipeTests, Fixtures):
    pass
