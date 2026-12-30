"""An fsspec filesystem over any store, for pandas, pyarrow, dask and others.

    from osi_driver_manager.fsspec import connect
    fs = connect("demo://bucket", driver="/path/to/driver.so")
    pandas.read_parquet("data/t.parquet", filesystem=fs)

Paths are keys relative to the root of the store, not URLs.
"""

import asyncio
import io
import os

from fsspec.asyn import AsyncFileSystem, sync
from fsspec.callbacks import DEFAULT_CALLBACK
from fsspec.spec import AbstractBufferedFile

from . import _lib

__all__ = ["OSIFile", "OSIFileSystem", "connect"]

# S3 needs parts of at least 5 MiB, and some stores need them equally sized.
PART_SIZE = 8 << 20
PARTS_IN_FLIGHT = 4


def connect(url, *, driver, **options):
    """Like `osi_driver_manager.connect`, but returns an `OSIFileSystem`."""
    return OSIFileSystem(_lib.connect(url, driver=driver, **options))


def _file_info(meta):
    return {
        "name": meta["path"],
        "size": meta["size"],
        "type": "file",
        "mtime": meta["last_modified"],
        "e_tag": meta["e_tag"],
    }


def _dir_info(path):
    return {"name": path, "size": 0, "type": "directory"}


class OSIFileSystem(AsyncFileSystem):
    """`store` is a `Store`, or any object implementing `__osi_object_store__`.

    Directories exist only while they contain objects, so `mkdir` does nothing.
    Instances wrap a live store and cannot be pickled.
    """

    protocol = "osi"
    root_marker = ""
    # fsspec caches instances by the repr of their arguments, which does not
    # identify a store: two in-memory stores would share one filesystem.
    cachable = False

    def __init__(self, store, **kwargs):
        super().__init__(**kwargs)
        self.store = store if isinstance(store, _lib.Store) else _lib.Store(store)

    @classmethod
    def _strip_protocol(cls, path):
        path = super()._strip_protocol(path)
        return path if isinstance(path, list) else path.lstrip("/")

    # -- metadata ----------------------------------------------------------

    async def _info(self, path, **kwargs):
        path = self._strip_protocol(path)
        if not path:
            return _dir_info("")
        try:
            return _file_info(await self.store.head(path))
        except FileNotFoundError:
            try:
                listing = await self.store.list_dir(path)
            except NotImplementedError:  # the driver cannot list
                listing = None
            if listing and (listing["objects"] or listing["common_prefixes"]):
                return _dir_info(path)
            raise

    async def _ls(self, path, detail=True, **kwargs):
        path = self._strip_protocol(path)
        listing = await self.store.list_dir(path or None)
        # The same name can be both an object and a prefix; the directory wins.
        out = {m["path"]: _file_info(m) for m in listing["objects"]}
        out.update((p, _dir_info(p)) for p in listing["common_prefixes"])
        if not out and path:
            out[path] = _file_info(await self.store.head(path))
        return [out[name] for name in sorted(out)] if detail else sorted(out)

    async def _find(self, path, maxdepth=None, withdirs=False, detail=False, **kwargs):
        path = self._strip_protocol(path)
        if maxdepth is not None or withdirs:
            return await super()._find(path, maxdepth=maxdepth, withdirs=withdirs, detail=detail, **kwargs)
        out = {m["path"]: _file_info(m) for m in await self.store.list(path or None)}
        if not out and path:
            try:
                out[path] = _file_info(await self.store.head(path))
            except FileNotFoundError:
                pass
        return {name: out[name] for name in sorted(out)} if detail else sorted(out)

    def modified(self, path):
        return self.info(path)["mtime"]

    # -- reading -----------------------------------------------------------

    async def _cat_file(self, path, start=None, end=None, **kwargs):
        path = self._strip_protocol(path)
        if not start and end is None:
            return await self.store.get(path)
        start = start or 0
        if start < 0 or end is None or end < 0:
            size = (await self.store.head(path))["size"]
            start = max(size + start, 0) if start < 0 else start
            end = size if end is None else size + end if end < 0 else end
            end = min(end, size)
        if start >= end:
            return b""
        try:
            return await self.store.get_range(path, start, end)
        except FileNotFoundError:
            raise
        except OSError:
            # Like a local file, reading past the end yields nothing.
            if start >= (await self.store.head(path))["size"]:
                return b""
            raise

    async def _get_file(self, rpath, lpath, callback=DEFAULT_CALLBACK, **kwargs):
        rpath = self._strip_protocol(rpath)
        info = await self._info(rpath)
        if info["type"] == "directory":
            os.makedirs(lpath, exist_ok=True)
            return
        os.makedirs(os.path.dirname(os.path.abspath(lpath)), exist_ok=True)
        callback.set_size(info["size"])
        with open(lpath, "wb") as f:
            async for chunk in self.store.get_stream(rpath):
                f.write(chunk)
                callback.relative_update(len(chunk))

    # -- writing -----------------------------------------------------------

    async def _pipe_file(self, path, value, mode="overwrite", **kwargs):
        put = self.store.put_if_absent if mode == "create" else self.store.put
        await put(self._strip_protocol(path), bytes(value))

    async def _put_file(self, lpath, rpath, callback=DEFAULT_CALLBACK, mode="overwrite", **kwargs):
        if os.path.isdir(lpath):
            return
        rpath = self._strip_protocol(rpath)
        size = os.path.getsize(lpath)
        callback.set_size(size)
        with open(lpath, "rb") as f:
            # Only a single put can be conditional.
            if size <= PART_SIZE or mode == "create":
                await self._pipe_file(rpath, f.read(), mode=mode)
                callback.relative_update(size)
                return
            upload = await self.store.put_multipart(rpath)
            try:
                while parts := [p for _ in range(PARTS_IN_FLIGHT) if (p := f.read(PART_SIZE))]:
                    await self._put_parts(upload, parts)
                    callback.relative_update(sum(map(len, parts)))
                await upload.complete()
            except BaseException:
                await self._abort(upload)
                raise

    async def _start_upload(self, path):
        return await self.store.put_multipart(path)

    async def _put_parts(self, upload, parts):
        # Part order is call order. Wait for all of them, even if one fails.
        results = await asyncio.gather(*[upload.put_part(p) for p in parts], return_exceptions=True)
        for r in results:
            if isinstance(r, BaseException):
                raise r

    async def _complete(self, upload):
        await upload.complete()

    async def _abort(self, upload):
        try:
            await upload.abort()
        except (OSError, NotImplementedError):
            pass  # best effort; the original error matters more

    async def _cp_file(self, path1, path2, **kwargs):
        path1, path2 = self._strip_protocol(path1), self._strip_protocol(path2)
        try:
            await self.store.copy(path1, path2)
        except OSError:
            if await self._isdir(path1):
                return  # recursive copies name directories, too
            raise

    async def _rm_file(self, path, **kwargs):
        await self.store.delete(self._strip_protocol(path))

    async def _rm(self, path, recursive=False, batch_size=None, maxdepth=None, **kwargs):
        paths = await self._expand_path(path, recursive=False)
        if recursive:
            found = [await self._find(p, maxdepth=maxdepth) for p in paths]
            for p, files in zip(paths, found):
                if not files and not await self._exists(p):
                    raise FileNotFoundError(p)
            paths = sorted({f for files in found for f in files})
        # Each delete is one request, so keep only a bounded number in flight.
        n = batch_size or self.batch_size or 64
        for i in range(0, len(paths), n):
            await asyncio.gather(*[self._rm_file(p) for p in paths[i : i + n]])

    async def _mkdir(self, path, create_parents=True, **kwargs):
        pass

    async def _makedirs(self, path, exist_ok=False):
        pass

    async def _rmdir(self, path):
        pass

    def _open(self, path, mode="rb", block_size=None, autocommit=True, cache_options=None, **kwargs):
        return OSIFile(self, path, mode, block_size or "default", autocommit, cache_options=cache_options, **kwargs)


class OSIFile(AbstractBufferedFile):
    """Small files are written with one put on close, larger ones in parts.

    "xb" fails if the object exists, on open or, if it appears later, on close.
    The final check is atomic if the store has `put_create`. It buffers the whole file, because
    multipart uploads cannot be conditional.
    """

    def __init__(self, fs, path, mode="rb", *args, **kwargs):
        if mode == "ab":
            raise NotImplementedError("object stores cannot append")
        super().__init__(fs, path, mode, *args, **kwargs)
        if mode == "rb" and self.details["type"] == "directory":
            raise IsADirectoryError(path)
        if mode == "xb" and fs.exists(path):
            self.closed = True
            raise FileExistsError(path)
        self._upload = None
        self._pending = None  # what commit() still has to do

    def _fetch_range(self, start, end):
        return self.fs.cat_file(self.path, start, end)

    def _run(self, func, *args):
        return sync(self.fs.loop, func, *args)

    def _upload_chunk(self, final=False):
        # False means that this method has taken care of the buffer.
        size = self.buffer.tell()
        if not final and (self.mode == "xb" or size < PART_SIZE):
            return False
        try:
            if size > PART_SIZE or self._upload or not final:
                if self.mode != "xb":
                    self._upload_parts(final)
                    return False
            data = self.buffer.getvalue()
            mode = "create" if self.mode == "xb" else "overwrite"
            self._finish(lambda: self.fs.pipe_file(self.path, data, mode=mode))
        except BaseException:
            self.discard()
            self.closed = True  # or close() would commit a partial file
            raise

    def _upload_parts(self, final):
        if self._upload is None:
            self._upload = self._run(self.fs._start_upload, self.path)
        view = self.buffer.getbuffer()[: self.buffer.tell()]
        end = len(view) if final else len(view) // PART_SIZE * PART_SIZE
        for i in range(0, end, PART_SIZE * PARTS_IN_FLIGHT):
            batch = range(i, min(i + PART_SIZE * PARTS_IN_FLIGHT, end), PART_SIZE)
            self._run(self.fs._put_parts, self._upload, [bytes(view[j : min(j + PART_SIZE, end)]) for j in batch])
        rest = bytes(view[end:])
        view.release()
        self.buffer = io.BytesIO()
        self.buffer.write(rest)
        self.offset += end
        if final:
            self._finish(lambda: self._run(self.fs._complete, self._upload))

    def _finish(self, action):
        self._pending = action
        if self.autocommit:
            self.commit()

    def commit(self):
        if self._pending:
            self._pending()
        self._pending = self._upload = None

    def discard(self):
        if self._upload:
            self._run(self.fs._abort, self._upload)
        self._pending = self._upload = None
