"""The fsspec adapter over native drivers, incl. fsspec's own conformance suite."""

import os
import posixpath

import fsspec.tests.abstract as abstract
import pytest

import osi_driver_manager
from osi_driver_manager.fsspec import PART_SIZE, OSIFileSystem, connect

RUST_DRIVER = os.environ["RUST_DRIVER"]
C_DRIVER = os.environ["C_DRIVER"]


@pytest.fixture(params=["demo", "demofs"])
def fs(request, tmp_path):
    name = request.node.name if request.param == "demo" else tmp_path / "root"
    return connect(f"{request.param}://{name}", driver=RUST_DRIVER)


class Fixtures(abstract.AbstractFixtures):
    @pytest.fixture(params=["demo", "demofs"])
    def fs(self, request, tmp_path):
        name = os.urandom(8).hex() if request.param == "demo" else tmp_path / "root"
        return connect(f"{request.param}://{name}", driver=RUST_DRIVER)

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


def test_metadata(fs):
    fs.pipe({"a/b/1": b"one", "a/2": b"", "top": b"xyz"})
    assert fs.ls("", detail=False) == ["a", "top"]
    assert fs.ls("a/", detail=False) == ["a/2", "a/b"]
    assert fs.ls("top", detail=False) == ["top"]
    assert fs.find("") == ["a/2", "a/b/1", "top"]
    assert fs.glob("a/**/1") == ["a/b/1"]
    assert fs.isdir("a") and fs.isdir("") and fs.isfile("/top")
    assert fs.info("top")["size"] == 3 and fs.modified("top").tzinfo
    assert not fs.exists("to")
    with pytest.raises(FileNotFoundError):
        fs.ls("missing")


def test_ranges(fs):
    fs.pipe("k", b"0123456789")
    for start, end in [(None, None), (2, 5), (-3, None), (None, -2), (4, None), (5, 100), (20, 30), (3, 3)]:
        assert fs.cat_file("k", start, end) == b"0123456789"[start:end], (start, end)
    with fs.open("k") as f:
        f.seek(-4, 2)
        assert f.read(2) == b"67"


def test_remove_and_move(fs):
    fs.pipe({"d/1": b"1", "d/e/2": b"2", "dx": b"keep"})
    fs.mv("d", "moved", recursive=True)
    assert fs.find("") == ["dx", "moved/1", "moved/e/2"]
    fs.rm("moved", recursive=True)
    assert fs.find("") == ["dx"]
    with pytest.raises(FileNotFoundError):
        fs.rm("moved", recursive=True)


@pytest.mark.parametrize("size", [0, 10, PART_SIZE, PART_SIZE + 1, 5 * PART_SIZE + 7])
@pytest.mark.parametrize("step", [1 << 20, 1 << 30])
def test_write_sizes(fs, size, step):
    data = os.urandom(size)
    with fs.open("f", "wb") as f:
        for i in range(0, size, step):
            f.write(data[i : i + step])
        assert f.tell() == size
    assert fs.cat_file("f") == data


def test_put_and_get_large_file(fs, tmp_path):
    data = os.urandom(3 * PART_SIZE + 5)
    (tmp_path / "in").write_bytes(data)
    fs.put_file(str(tmp_path / "in"), "big")
    fs.get_file("big", str(tmp_path / "out"))
    assert (tmp_path / "out").read_bytes() == data


def test_exclusive_create(fs):
    big = b"x" * (2 * PART_SIZE)
    with fs.open("k", "xb") as f:
        f.write(big)
    with pytest.raises(FileExistsError):
        fs.open("k", "xb")
    # The object appears after open: the write must still not replace it.
    with pytest.raises(FileExistsError):
        with fs.open("raced", "xb") as f:
            f.write(b"second")
            fs.pipe_file("raced", b"first")
    assert fs.cat_file("k") == big and fs.cat_file("raced") == b"first"


def test_failed_upload_leaves_nothing(fs, monkeypatch):
    async def fail(*args):
        raise OSError("part failed")

    monkeypatch.setattr(fs, "_put_parts", fail)
    with pytest.raises(OSError, match="part failed"):
        with fs.open("k", "wb") as f:
            f.write(b"x" * (PART_SIZE + 1))
    assert not fs.exists("k")


def test_transactions(fs):
    with pytest.raises(RuntimeError):
        with fs.transaction:
            for name, size in [("small", 1), ("large", PART_SIZE + 1)]:
                with fs.open(name, "wb") as f:
                    f.write(b"x" * size)
            raise RuntimeError
    assert fs.find("") == []
    with fs.transaction:
        with fs.open("large", "wb") as f:
            f.write(b"x" * (PART_SIZE + 1))
        assert not fs.exists("large")
    assert fs.size("large") == PART_SIZE + 1


def test_empty_local_directories(tmp_path):
    fs = connect(f"demofs://{tmp_path}", driver=RUST_DRIVER)
    (tmp_path / "empty/nested").mkdir(parents=True)
    fs.rm("empty", recursive=True)  # listed as a directory, but nothing to delete
    assert not fs.exists("empty/nested")
    fs.pipe_file("a/b/c", b"")
    fs.rm("a", recursive=True)
    assert not (tmp_path / "a").exists()


def test_c_driver():
    fs = connect("cstatic://x", driver=C_DRIVER)
    assert fs.cat_file("hello.txt") == b"hello from C"
    with fs.open("hello.txt", "r") as f:
        assert f.read() == "hello from C"
    assert not fs.exists("nope")
    with pytest.raises(NotImplementedError):
        fs.pipe_file("x", b"y")


def test_stores_are_not_mixed_up():
    a, b = (OSIFileSystem(osi_driver_manager.connect(f"demo://mix-{n}", driver=RUST_DRIVER)) for n in "ab")
    a.pipe_file("k", b"a")
    assert not b.exists("k")


def test_pandas_and_pyarrow(fs):
    pd = pytest.importorskip("pandas")
    pq = pytest.importorskip("pyarrow.parquet")
    df = pd.DataFrame({"id": range(1000), "part": [i % 2 for i in range(1000)]})
    df.to_parquet("t.parquet", filesystem=fs)
    pd.testing.assert_frame_equal(pd.read_parquet("t.parquet", filesystem=fs), df)
    df.to_parquet("ds", filesystem=fs, partition_cols=["part"])
    assert pq.read_table("ds", filesystem=fs, filters=[("part", "=", 1)]).num_rows == 500
