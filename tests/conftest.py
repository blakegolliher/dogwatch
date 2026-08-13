import pytest

from dogwatch.config import Config
from dogwatch.mock import MockBackend
from dogwatch.queries import QueryService


@pytest.fixture(scope="session")
def backend():
    return MockBackend()


@pytest.fixture(scope="session")
def cfg():
    return Config(mock=True).validate()


@pytest.fixture(scope="session")
def service(backend, cfg):
    return QueryService(backend, cfg)


def ground_truth_files(backend, ts, prefix="/"):
    """Recompute the catalog state at ts directly from the mock timelines."""
    out = {}
    cat = backend.catalog
    for path in cat.tree:
        if not path.startswith(prefix):
            continue
        for fs in cat.dir_specs(path):
            state = fs.state_at(ts)
            if state is not None:
                size, mtime_ns = state
                out[(path, fs.name)] = {
                    "size": size,
                    "mtime_ns": mtime_ns,
                    "owner": fs.owner,
                    "ext": fs.ext,
                }
    return out
