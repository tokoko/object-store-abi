"""Drives native drivers from Python. Neither driver has any Python bindings.

RUST_DRIVER: examples/rust-plugin (rustc 1.85, object_store 0.13)
C_DRIVER:    examples/c-producer (plain C, read-only)
`scripts/check-all.sh` builds both and sets the variables.
"""

import asyncio
import gc
import os
import subprocess
import sys

import pytest

import osi_driver_manager

RUST_DRIVER = os.environ["RUST_DRIVER"]
C_DRIVER = os.environ["C_DRIVER"]


def run(coro):
    return asyncio.run(coro)


async def collect(stream):
    return [chunk async for chunk in stream]


def test_rust_driver(tmp_path):
    async def main():
        store = osi_driver_manager.connect(f"demofs://{tmp_path}", driver=RUST_DRIVER)
        assert "put_create" in store.capabilities()
        assert await store.put("a/x.txt", b"hello")
        assert (tmp_path / "a/x.txt").read_bytes() == b"hello"
        assert await store.get("a/x.txt") == b"hello"
        assert await store.get_range("a/x.txt", 1, 3) == b"el"
        assert (await store.head("a/x.txt"))["size"] == 5
        await store.put("ab.txt", b"")
        assert await store.get("ab.txt") == b""
        assert [m["path"] for m in await store.list("a")] == ["a/x.txt"]
        assert sorted(m["path"] for m in await store.list()) == ["a/x.txt", "ab.txt"]
        await store.delete("a/x.txt")
        with pytest.raises(FileNotFoundError):
            await store.get("a/x.txt")

    run(main())


def test_put_if_absent():
    async def main():
        store = osi_driver_manager.connect("demo://absent", driver=RUST_DRIVER)
        await store.put_if_absent("k", b"first")
        with pytest.raises(FileExistsError):
            await store.put_if_absent("k", b"second")
        assert await store.get("k") == b"first"

    run(main())


def test_stream(tmp_path):
    body = os.urandom(20 << 20)

    async def main():
        store = osi_driver_manager.connect(f"demofs://{tmp_path}", driver=RUST_DRIVER)
        await store.put("big", body)
        chunks = await collect(store.get_stream("big"))
        assert len(chunks) > 1 and b"".join(chunks) == body
        with pytest.raises(FileNotFoundError):
            await collect(store.get_stream("missing"))

    run(main())


def test_list_dir_copy_and_multipart(tmp_path):
    part = b"x" * (5 << 20)

    async def main():
        store = osi_driver_manager.connect(f"demofs://{tmp_path}", driver=RUST_DRIVER)
        upload = await store.put_multipart("a/big")
        await asyncio.gather(upload.put_part(part), upload.put_part(b"tail"))
        assert await store.list() == []
        await upload.complete()
        assert await store.get("a/big") == part + b"tail"
        await store.copy("a/big", "top")
        listing = await store.list_dir()
        assert [m["path"] for m in listing["objects"]] == ["top"]
        assert listing["common_prefixes"] == ["a"]
        upload = await store.put_multipart("never")
        await upload.put_part(b"x")
        await upload.abort()
        assert sorted(m["path"] for m in await store.list()) == ["a/big", "top"]

    run(main())


def test_c_driver():
    async def main():
        driver = osi_driver_manager.Driver(C_DRIVER)
        assert driver.schemes == ["cstatic"]
        store = driver.connect("cstatic://anything")
        assert "CStaticStore" in repr(store)
        assert await store.get("hello.txt") == b"hello from C"
        assert await store.get_range("hello.txt", 6, 10) == b"from"
        assert b"".join(await collect(store.get_stream("hello.txt"))) == b"hello from C"
        with pytest.raises(FileNotFoundError):
            await store.get("nope")
        with pytest.raises(NotImplementedError):
            await store.put("x", b"y")
        with pytest.raises(NotImplementedError):
            await store.list()

    run(main())


def test_store_outlives_driver_object():
    async def main():
        driver = osi_driver_manager.Driver(RUST_DRIVER)
        store = osi_driver_manager.connect("demo://lifetime", driver=driver)
        view = osi_driver_manager.Store(store)
        del driver, store
        gc.collect()
        await view.put("k", b"v")
        assert await view.get("k") == b"v"

    run(main())


def test_shared_with_an_independent_package():
    """A driver without bindings reaches any package that accepts capsules."""
    osi_reader = pytest.importorskip("osi_reader")

    async def main():
        c_store = osi_driver_manager.connect("cstatic://x", driver=C_DRIVER)
        assert await osi_reader.Store(c_store).get("hello.txt") == b"hello from C"

        ours = osi_driver_manager.connect("demo://shared", driver=RUST_DRIVER)
        theirs = osi_reader.Store(ours)
        await theirs.put("k", b"written by osi_reader")
        assert await ours.get("k") == b"written by osi_reader"

        assert osi_reader.register_factory(osi_driver_manager.Driver(RUST_DRIVER)) == ["demo", "demofs"]
        assert await (await osi_reader.open("demo://shared")).get("k") == b"written by osi_reader"

    run(main())


@pytest.mark.parametrize("bad", ["", "/k", "dir/", "a//b", "../k"])
def test_ambiguous_keys_are_rejected(bad):
    async def main():
        store = osi_driver_manager.connect("demo://keys", driver=RUST_DRIVER)
        await store.put("dir", b"keep me")
        with pytest.raises(ValueError):
            await store.delete(bad)
        assert await store.get("dir") == b"keep me"

    run(main())


def test_keys_are_not_reencoded():
    async def main():
        store = osi_driver_manager.connect("demo://encoding", driver=RUST_DRIVER)
        await store.put("a%20b", b"v")
        [meta] = await store.list()
        assert meta["path"] == "a%20b"
        assert await store.get(meta["path"]) == b"v"

    run(main())


def test_load_errors(tmp_path):
    with pytest.raises(FileNotFoundError):
        osi_driver_manager.Driver(tmp_path / "missing.so")
    junk = tmp_path / "junk.so"
    junk.write_bytes(b"not a library")
    with pytest.raises(ImportError):
        osi_driver_manager.Driver(junk)
    # A real library that is not a driver.
    with pytest.raises(ImportError, match="not an OSI driver"):
        osi_driver_manager.Driver(osi_driver_manager._lib.__file__)


def test_wrong_scheme_does_not_leak_the_url():
    with pytest.raises(ValueError, match="s3") as e:
        osi_driver_manager.connect("s3://user:secret@bucket", driver=RUST_DRIVER)
    assert "secret" not in str(e.value)


def test_option_types():
    osi_driver_manager.connect("demo://o", driver=RUST_DRIVER, region="eu", retries=3, tls=True, unset=None)
    with pytest.raises(TypeError):
        osi_driver_manager.connect("demo://o", driver=RUST_DRIVER, bad=[1])


def test_clean_interpreter_exit():
    code = (
        "import asyncio, osi_driver_manager\n"
        f"s = osi_driver_manager.connect('demo://x', driver={RUST_DRIVER!r})\n"
        "async def main():\n    await s.put('k', b'v')\n"
        "asyncio.run(main())\n"
    )
    subprocess.run([sys.executable, "-c", code], check=True, timeout=30)
