"""Matplotlib + seaborn figure-renderer sidecar for nano-research.

Replaces the gnuplot subprocess path in `internal/figures` with a higher-quality
matplotlib/seaborn renderer. Accepts a FigureSpec via POST /render and returns
a multipart response with one `pdf` part (application/pdf) and one `svg` part
(image/svg+xml).

FigureSpec is a tagged union keyed by `kind`:
  - line | bar | scatter | errorbar  — uses Series[{name, xs, ys, errs?}]
  - heatmap                          — matrix + row_labels + col_labels
  - box                              — groups[{name, values}]
  - subplot_grid                     — rows, cols, panels[Spec]

Field names mirror the Go `figures.Spec` lowercase JSON tags so the same
struct can be marshaled directly into this service's body.
"""

from __future__ import annotations

import io
from typing import Any

import matplotlib

matplotlib.use("Agg")  # noqa: E402 — headless before pyplot import

import matplotlib.pyplot as plt  # noqa: E402
import seaborn as sns  # noqa: E402
from fastapi import FastAPI, HTTPException  # noqa: E402
from fastapi.responses import Response  # noqa: E402
from pydantic import BaseModel, Field  # noqa: E402

sns.set_theme(style="whitegrid", context="paper")

app = FastAPI(title="figure-renderer", version="1.0")


class Series(BaseModel):
    name: str = ""
    xs: list[float] = Field(default_factory=list)
    ys: list[float] = Field(default_factory=list)
    errs: list[float] = Field(default_factory=list)


class BoxGroup(BaseModel):
    name: str = ""
    values: list[float] = Field(default_factory=list)


class FigureSpec(BaseModel):
    id: str = ""
    kind: str = "line"
    title: str = ""
    xlabel: str = ""
    ylabel: str = ""
    caption: str = ""
    series: list[Series] = Field(default_factory=list)
    # heatmap
    matrix: list[list[float]] = Field(default_factory=list)
    row_labels: list[str] = Field(default_factory=list)
    col_labels: list[str] = Field(default_factory=list)
    # box
    groups: list[BoxGroup] = Field(default_factory=list)
    # subplot_grid
    rows: int = 0
    cols: int = 0
    panels: list["FigureSpec"] = Field(default_factory=list)


FigureSpec.model_rebuild()


class RenderRequest(BaseModel):
    spec: FigureSpec


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


def _plot_into_axes(spec: FigureSpec, ax: plt.Axes) -> None:
    """Render a single spec into the provided axes. Used both for top-level
    single-figure renders (when there's exactly one axes) and recursively for
    each panel of a subplot_grid."""
    kind = spec.kind
    if kind == "line":
        for ser in spec.series:
            sns.lineplot(x=ser.xs, y=ser.ys, ax=ax, label=ser.name or None, marker="o")
    elif kind == "bar":
        for ser in spec.series:
            sns.barplot(x=ser.xs, y=ser.ys, ax=ax, label=ser.name or None)
    elif kind == "scatter":
        for ser in spec.series:
            sns.scatterplot(x=ser.xs, y=ser.ys, ax=ax, label=ser.name or None)
    elif kind == "errorbar":
        for ser in spec.series:
            ax.errorbar(
                ser.xs,
                ser.ys,
                yerr=ser.errs if ser.errs else None,
                label=ser.name or None,
                fmt="o-",
                capsize=3,
            )
    elif kind == "heatmap":
        if not spec.matrix:
            raise ValueError(f"spec {spec.id}: heatmap requires non-empty matrix")
        sns.heatmap(
            spec.matrix,
            xticklabels=spec.col_labels if spec.col_labels else "auto",
            yticklabels=spec.row_labels if spec.row_labels else "auto",
            annot=False,
            cmap="viridis",
            ax=ax,
        )
    elif kind == "box":
        if not spec.groups:
            raise ValueError(f"spec {spec.id}: box requires non-empty groups")
        data: list[list[float]] = [g.values for g in spec.groups]
        labels: list[str] = [g.name for g in spec.groups]
        sns.boxplot(data=data, ax=ax)
        ax.set_xticks(range(len(labels)))
        ax.set_xticklabels(labels)
    elif kind == "subplot_grid":
        raise ValueError("subplot_grid handled at top level, not in _plot_into_axes")
    else:
        raise ValueError(f"spec {spec.id}: unknown kind {kind!r}")

    if spec.title:
        ax.set_title(spec.title)
    if spec.xlabel:
        ax.set_xlabel(spec.xlabel)
    if spec.ylabel:
        ax.set_ylabel(spec.ylabel)
    # Legend only if labels were set.
    handles, labels = ax.get_legend_handles_labels()
    if labels:
        ax.legend(loc="best", fontsize=8)


def _render_spec(spec: FigureSpec) -> tuple[bytes, bytes]:
    """Render the spec to a figure, then dump as both PDF and SVG bytes."""
    if spec.kind == "subplot_grid":
        rows = max(spec.rows, 1)
        cols = max(spec.cols, 1)
        fig, axes = plt.subplots(rows, cols, figsize=(5 * cols, 3.5 * rows))
        # Normalise axes to a flat list regardless of subplots return shape.
        if rows == 1 and cols == 1:
            axes_list = [axes]
        else:
            axes_list = list(axes.flat) if hasattr(axes, "flat") else list(axes)
        for i, panel in enumerate(spec.panels):
            if i >= len(axes_list):
                break
            ax = axes_list[i]
            if panel.kind == "subplot_grid":
                # Don't recurse infinitely; render a placeholder.
                ax.text(0.5, 0.5, "[nested subplot_grid unsupported]", ha="center", va="center")
                ax.set_axis_off()
            else:
                _plot_into_axes(panel, ax)
        # Blank out any unused axes.
        for j in range(len(spec.panels), len(axes_list)):
            axes_list[j].set_axis_off()
        if spec.title:
            fig.suptitle(spec.title)
    else:
        fig, ax = plt.subplots(figsize=(5, 3.5))
        _plot_into_axes(spec, ax)

    fig.tight_layout()

    pdf_buf = io.BytesIO()
    fig.savefig(pdf_buf, format="pdf", bbox_inches="tight")
    pdf_bytes = pdf_buf.getvalue()

    svg_buf = io.BytesIO()
    fig.savefig(svg_buf, format="svg", bbox_inches="tight")
    svg_bytes = svg_buf.getvalue()

    plt.close(fig)
    return pdf_bytes, svg_bytes


def _multipart_response(pdf_bytes: bytes, svg_bytes: bytes) -> Response:
    """Build a multipart/mixed response with named `pdf` and `svg` parts.

    Go's `mime/multipart` will read the parts via the boundary; the part name
    lives in the Content-Disposition header, so the client looks for
    `name="pdf"` / `name="svg"`.
    """
    boundary = "----figure-renderer-boundary"
    parts: list[bytes] = []
    parts.append(f"--{boundary}\r\n".encode())
    parts.append(
        b'Content-Type: application/pdf\r\n'
        b'Content-Disposition: form-data; name="pdf"; filename="figure.pdf"\r\n\r\n'
    )
    parts.append(pdf_bytes)
    parts.append(b"\r\n")
    parts.append(f"--{boundary}\r\n".encode())
    parts.append(
        b'Content-Type: image/svg+xml\r\n'
        b'Content-Disposition: form-data; name="svg"; filename="figure.svg"\r\n\r\n'
    )
    parts.append(svg_bytes)
    parts.append(b"\r\n")
    parts.append(f"--{boundary}--\r\n".encode())

    body = b"".join(parts)
    return Response(
        content=body,
        media_type=f'multipart/form-data; boundary="{boundary}"',
    )


@app.post("/render")
def render(req: RenderRequest) -> Response:
    try:
        pdf_bytes, svg_bytes = _render_spec(req.spec)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    except Exception as e:  # pragma: no cover — defensive
        raise HTTPException(status_code=500, detail=f"render failed: {e}") from e
    return _multipart_response(pdf_bytes, svg_bytes)
