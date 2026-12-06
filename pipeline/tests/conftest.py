import pytest
from moto.server import ThreadedMotoServer

from pipeline.config import Settings


@pytest.fixture(scope="session")
def moto_url():
    server = ThreadedMotoServer(port=0, verbose=False)
    server.start()
    host, port = server.get_host_and_port()
    yield f"http://{host}:{port}"
    server.stop()


@pytest.fixture
def settings(moto_url, monkeypatch):
    monkeypatch.setenv("AWS_ENDPOINT_URL", moto_url)
    monkeypatch.setenv("WAIT_TIMEOUT_S", "10")
    monkeypatch.setenv("WAIT_POLL_S", "0.2")
    return Settings()
