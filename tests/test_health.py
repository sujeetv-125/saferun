from fastapi.testclient import TestClient

from payments.main import app as payments_app
from saferun.api.main import app as api_app


def test_api_health() -> None:
    client = TestClient(api_app)
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "service": "api"}


def test_payments_health() -> None:
    client = TestClient(payments_app)
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "service": "payments"}
