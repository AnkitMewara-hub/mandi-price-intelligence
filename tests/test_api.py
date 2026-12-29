from fastapi.testclient import TestClient

from mandi_pipeline.api.main import create_app


def test_api_endpoints_respond():
    app = create_app()
    client = TestClient(app)

    res = client.get("/api/health")
    assert res.status_code == 200
    assert res.json()["status"] == "ok"

    assert client.get("/api/filters").status_code == 200
    assert client.get("/api/overview").status_code == 200
    assert client.get("/api/trends?commodity=Onion").status_code == 200
    assert client.get("/api/alerts").status_code == 200
    assert client.get("/api/nearby").status_code == 200
    assert client.get("/api/quarantine").status_code == 200
    assert client.get("/api/pipeline/health").status_code == 200
    assert client.get("/").status_code == 200
