import os

import pytest


@pytest.fixture(scope="session")
def driver():
    return os.environ["OBJECT_STORE_DRIVER"]


@pytest.fixture(autouse=True)
def no_ambient_configuration(monkeypatch):
    """The driver reads AWS_* and friends, so the developer's own must not leak in."""
    for name in list(os.environ):
        if name.startswith(("AWS_", "GOOGLE_", "AZURE_")):
            monkeypatch.delenv(name)
