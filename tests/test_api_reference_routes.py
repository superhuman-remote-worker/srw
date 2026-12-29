"""The orchestrator's API reference is served under /api.

/api is the only prefix every exposure mode routes to the orchestrator: the
cockpit host (sameOriginApi) and single-origin installs send the rest to the
cockpit. The Automations page links to <apiUrl>/api/docs, which 404'd while the
reference sat at FastAPI's /docs default.
"""

from fastapi.testclient import TestClient


def test_reference_routes_live_under_the_api_prefix() -> None:
    import orchestrator.main

    client = TestClient(orchestrator.main.app)

    spec = client.get("/api/openapi.json")
    assert spec.status_code == 200
    assert spec.json()["info"]["title"] == "SRW API"
    assert "/api/automations" in spec.json()["paths"]

    for path in ("/api/docs", "/api/redoc"):
        page = client.get(path)
        assert page.status_code == 200, path
        assert "/api/openapi.json" in page.text, path

    for old in ("/docs", "/redoc", "/openapi.json"):
        assert client.get(old).status_code == 404, old


def test_the_reference_can_send_a_token() -> None:
    """Swagger UI shows Authorize only when the document names a scheme.

    Without a token every write from the page failed: a signed-in browser sends
    its cookie, and the CSRF check refuses a cookie write without the header
    the Cockpit adds.
    """
    import orchestrator.main

    client = TestClient(orchestrator.main.app)
    # Twice: FastAPI caches the document, and the second read must not differ.
    for _ in range(2):
        spec = client.get("/api/openapi.json").json()
        assert spec["components"]["securitySchemes"] == {
            "accessToken": {
                "type": "http",
                "scheme": "bearer",
                "description": (
                    "A personal access token (`ak_…`) from Settings → API Keys."
                ),
            }
        }
        assert spec["security"] == [{"accessToken": []}, {}]
        assert "**Authorize**" in spec["info"]["description"]

    write = "/api/persistent/threads/preview"
    client.cookies.set("srw_session", "x")
    refused = client.post(write, json={})
    assert refused.status_code == 403
    assert refused.json() == {"detail": "CSRF check failed"}
    client.cookies.clear()


def test_a_token_passes_the_csrf_check_beside_the_cookie() -> None:
    from fastapi import FastAPI

    from orchestrator.security.csrf import CSRFMiddleware

    app = FastAPI()
    app.add_middleware(CSRFMiddleware)

    @app.post("/api/x")
    async def x() -> dict:
        return {"ok": True}

    client = TestClient(app, cookies={"srw_session": "x"})
    assert client.post("/api/x").status_code == 403
    headers = {"Authorization": "Bearer ak_x", "Sec-Fetch-Site": "same-origin"}
    assert client.post("/api/x", headers=headers).json() == {"ok": True}
