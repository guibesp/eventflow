import pytest

from eventflow.emulator import PubSubEmulator


@pytest.mark.parametrize(
    "endpoint",
    [
        "https://pubsub.googleapis.com",
        "http://example.org:8085",
        "http://127.0.0.1",
        "http://" + "user:password@" + "localhost:8085",
        "http://localhost:8085/path",
    ],
)
def test_adapter_refuses_nonlocal_or_credentialed_endpoints(endpoint):
    with pytest.raises(ValueError):
        PubSubEmulator(endpoint)


def test_adapter_only_allows_local_project_resource_namespace():
    client = PubSubEmulator("http://127.0.0.1:18085")
    with pytest.raises(ValueError):
        client.request("PUT", "projects/real-project/topics/cloud-resource")
