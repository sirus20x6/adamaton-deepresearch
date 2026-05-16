"""Smoke tests for the figure-renderer sidecar.

Three cases exercise the union: a line plot, a heatmap, and a subplot_grid
mixing two leaf kinds. Each asserts both PDF + SVG parts come back non-empty
with the correct magic bytes.
"""

from __future__ import annotations

import email
from email.policy import default as email_policy

import pytest
from fastapi.testclient import TestClient

from server import app

client = TestClient(app)


def _split_multipart(resp) -> dict[str, bytes]:
    """Parse a multipart/form-data response into {part_name: bytes}."""
    content_type = resp.headers["content-type"]
    # email.parser wants the Content-Type header to find the boundary.
    raw = b"Content-Type: " + content_type.encode() + b"\r\n\r\n" + resp.content
    msg = email.message_from_bytes(raw, policy=email_policy)
    out: dict[str, bytes] = {}
    for part in msg.iter_parts():
        cd = part.get("Content-Disposition", "")
        # crude name= extraction
        name = ""
        for tok in cd.split(";"):
            tok = tok.strip()
            if tok.startswith("name="):
                name = tok.split("=", 1)[1].strip().strip('"')
        if name:
            out[name] = part.get_payload(decode=True) or b""
    return out


def test_healthz():
    r = client.get("/healthz")
    assert r.status_code == 200
    assert r.json() == {"status": "ok"}


def test_render_line():
    spec = {
        "id": "fig1",
        "kind": "line",
        "title": "Line Plot",
        "xlabel": "step",
        "ylabel": "loss",
        "series": [
            {"name": "train", "xs": [1, 2, 3, 4], "ys": [1.0, 0.5, 0.25, 0.12]},
            {"name": "val", "xs": [1, 2, 3, 4], "ys": [1.1, 0.6, 0.35, 0.20]},
        ],
    }
    r = client.post("/render", json={"spec": spec})
    assert r.status_code == 200, r.text
    parts = _split_multipart(r)
    assert "pdf" in parts and "svg" in parts
    assert parts["pdf"].startswith(b"%PDF"), parts["pdf"][:10]
    assert parts["svg"].lstrip().startswith(b"<?xml") or parts["svg"].lstrip().startswith(b"<svg")
    assert len(parts["pdf"]) > 100
    assert len(parts["svg"]) > 100


def test_render_heatmap():
    spec = {
        "id": "fig2",
        "kind": "heatmap",
        "title": "Confusion",
        "matrix": [
            [10, 2, 1],
            [1, 15, 3],
            [0, 2, 12],
        ],
        "row_labels": ["A", "B", "C"],
        "col_labels": ["a", "b", "c"],
    }
    r = client.post("/render", json={"spec": spec})
    assert r.status_code == 200, r.text
    parts = _split_multipart(r)
    assert parts["pdf"].startswith(b"%PDF")
    assert parts["svg"].lstrip().startswith(b"<?xml") or parts["svg"].lstrip().startswith(b"<svg")
    assert len(parts["pdf"]) > 100
    assert len(parts["svg"]) > 100


def test_render_subplot_grid():
    spec = {
        "id": "fig3",
        "kind": "subplot_grid",
        "title": "Two panels",
        "rows": 1,
        "cols": 2,
        "panels": [
            {
                "id": "p1",
                "kind": "line",
                "title": "left",
                "series": [{"name": "a", "xs": [1, 2, 3], "ys": [1, 4, 9]}],
            },
            {
                "id": "p2",
                "kind": "bar",
                "title": "right",
                "series": [{"name": "b", "xs": [1, 2, 3], "ys": [3, 1, 2]}],
            },
        ],
    }
    r = client.post("/render", json={"spec": spec})
    assert r.status_code == 200, r.text
    parts = _split_multipart(r)
    assert parts["pdf"].startswith(b"%PDF")
    assert parts["svg"].lstrip().startswith(b"<?xml") or parts["svg"].lstrip().startswith(b"<svg")
    assert len(parts["pdf"]) > 100
    assert len(parts["svg"]) > 100


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
