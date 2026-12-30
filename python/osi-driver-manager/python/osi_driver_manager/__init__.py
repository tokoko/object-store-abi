"""Loads object store drivers that implement the OSI C ABI.

`osi_driver_manager.fsspec` has an fsspec filesystem on top (needs `fsspec`).
"""

from ._lib import ByteStream, Driver, PreconditionError, Store, Upload, connect

__all__ = ["ByteStream", "Driver", "PreconditionError", "Store", "Upload", "connect"]
