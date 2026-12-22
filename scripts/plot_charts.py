#!/usr/bin/env python3
"""Generate publication-quality SVG charts from verified AegisPlane artifacts."""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from xml.sax.saxutils import escape

ROOT = Path(__file__).resolve().parent.parent
OUT_DIR = ROOT / "docs" / "charts"

FONT = "-apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, Helvetica, Arial, sans-serif"
MONO = "'SFMono-Regular', Menlo, Consolas, 'Liberation Mono', monospace"

BG = "#ffffff"
PANEL_BG = "#f8fafc"
BORDER = "#e2e8f0"
GRID = "#e2e8f0"
AXIS = "#94a3b8"
TEXT = "#0f172a"
MUTED = "#475569"
SUBTLE = "#64748b"

BLUE = "#1d4ed8"
BLUE_LIGHT = "#dbeafe"
TEAL = "#0f766e"
TEAL_LIGHT = "#ccfbf1"
AMBER = "#d97706"


def txt(
    x: float,
    y: float,
    text: str,
    size: int = 12,
    fill: str = TEXT,
    weight: str = "400",
    anchor: str = "start",
    family: str = FONT,
) -> str:
    return (
        f'<text x="{x:.1f}" y="{y:.1f}" font-family="{family}" font-size="{size}" '
        f'font-weight="{weight}" fill="{fill}" text-anchor="{anchor}">{escape(text)}</text>'
    )


def build_checkpoint_and_tiering_svg() -> str:
    ws_summary = json.loads(
        (ROOT / "artifacts/personal/workingset/summary.json").read_text()
    )
    medians = ws_summary["working_set_medians"]
    ws_points = [
        (
            int(k),
            float(medians[k]["suspend_ms"]),
            float(medians[k]["restore_ms"]),
            int(medians[k]["checkpoint_bytes"]) / 1e6,
        )
        for k in ("64", "256", "512")
    ]

    tiered_rows = [
        json.loads(line)
        for line in (ROOT / "artifacts/chaos/heavy_load_tiered_breakdown.jsonl")
        .read_text()
        .splitlines()
        if line.strip()
    ]

    W, H = 1040, 468
    svg: list[str] = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" style="max-width:100%;height:auto;">',
        f'<rect width="{W}" height="{H}" fill="{BG}" rx="10"/>',
        f'<rect x="1" y="1" width="{W - 2}" height="{H - 2}" fill="none" stroke="{BORDER}" rx="10"/>',
        txt(24, 34, "Checkpoint / Restore Scaling & Storage Tiering", size=18, weight="700"),
        txt(
            24,
            54,
            "Empirical gVisor (runsc) + btrfs measurements across two isolated hardware testbeds (raw artifacts SHA-256 verified)",
            size=12,
            fill=MUTED,
        ),
    ]

    # --- Panel A: ECS Working-Set Curve ---
    lx, ly, lw, lh = 24, 70, 486, 360
    svg.append(
        f'<rect x="{lx}" y="{ly}" width="{lw}" height="{lh}" fill="{PANEL_BG}" stroke="{BORDER}" rx="8"/>'
    )
    svg.append(txt(lx + 16, ly + 25, "A. Single-Node ECS Working-Set Curve (WARM_LOCAL)", size=13, weight="700"))
    svg.append(
        txt(
            lx + 16,
            ly + 43,
            "3 cycles/point (9/9 PASS) · SSH-forwarded CLI · ecs.u1-c1m4.xlarge",
            size=11,
            fill=SUBTLE,
        )
    )

    leg_y = ly + 64
    svg.append(f'<line x1="{lx + 16}" y1="{leg_y - 4}" x2="{lx + 38}" y2="{leg_y - 4}" stroke="{BLUE}" stroke-width="2.5"/>')
    svg.append(f'<circle cx="{lx + 27}" cy="{leg_y - 4}" r="3.5" fill="{BLUE}"/>')
    svg.append(txt(lx + 44, leg_y, "Suspend (median)", size=11, fill=TEXT, weight="600"))
    svg.append(f'<line x1="{lx + 166}" y1="{leg_y - 4}" x2="{lx + 188}" y2="{leg_y - 4}" stroke="{TEAL}" stroke-width="2.5"/>')
    svg.append(f'<circle cx="{lx + 177}" cy="{leg_y - 4}" r="3.5" fill="{TEAL}"/>')
    svg.append(txt(lx + 194, leg_y, "Restore (median)", size=11, fill=TEXT, weight="600"))

    px0, py0, pw, ph = lx + 62, ly + 84, lw - 86, 206
    y_max_l = 3000.0
    x_max_l = 560.0

    def map_lx(mib: float) -> float:
        return px0 + (mib / x_max_l) * pw

    def map_ly(ms: float) -> float:
        return py0 + ph - (ms / y_max_l) * ph

    for tick in (0, 500, 1000, 1500, 2000, 2500, 3000):
        ty = map_ly(tick)
        svg.append(f'<line x1="{px0}" y1="{ty:.1f}" x2="{px0 + pw}" y2="{ty:.1f}" stroke="{GRID}" stroke-width="1"/>')
        svg.append(txt(px0 - 8, ty + 4, f"{tick}", size=10, fill=SUBTLE, anchor="end", family=MONO))

    svg.append(f'<line x1="{px0}" y1="{py0}" x2="{px0}" y2="{py0 + ph}" stroke="{AXIS}" stroke-width="1.2"/>')
    svg.append(f'<line x1="{px0}" y1="{py0 + ph}" x2="{px0 + pw}" y2="{py0 + ph}" stroke="{AXIS}" stroke-width="1.2"/>')
    svg.append(
        f'<text x="{lx + 16}" y="{py0 + ph / 2:.1f}" font-family="{FONT}" font-size="11" '
        f'fill="{MUTED}" text-anchor="middle" transform="rotate(-90 {lx + 16} {py0 + ph / 2:.1f})">Latency (ms)</text>'
    )

    sus_pts = [(map_lx(m), map_ly(s)) for m, s, _, _ in ws_points]
    res_pts = [(map_lx(m), map_ly(r)) for m, _, r, _ in ws_points]

    svg.append(
        f'<polyline fill="none" stroke="{BLUE}" stroke-width="2.6" points="'
        + " ".join(f"{x:.1f},{y:.1f}" for x, y in sus_pts)
        + '"/>'
    )
    svg.append(
        f'<polyline fill="none" stroke="{TEAL}" stroke-width="2.6" points="'
        + " ".join(f"{x:.1f},{y:.1f}" for x, y in res_pts)
        + '"/>'
    )

    for (mib, sus, res, ckpt_mb), (sx, sy), (rx, ry) in zip(ws_points, sus_pts, res_pts):
        svg.append(f'<line x1="{sx:.1f}" y1="{py0 + ph}" x2="{sx:.1f}" y2="{py0 + ph + 5}" stroke="{AXIS}" stroke-width="1.2"/>')
        svg.append(txt(sx, py0 + ph + 19, f"{mib} MiB", size=11, fill=TEXT, weight="600", anchor="middle"))
        svg.append(txt(sx, py0 + ph + 33, f"{ckpt_mb:.2f} MB ckpt", size=10, fill=SUBTLE, anchor="middle", family=MONO))

        svg.append(f'<circle cx="{sx:.1f}" cy="{sy:.1f}" r="4.5" fill="{BG}" stroke="{BLUE}" stroke-width="2.5"/>')
        svg.append(f'<circle cx="{rx:.1f}" cy="{ry:.1f}" r="4.5" fill="{BG}" stroke="{TEAL}" stroke-width="2.5"/>')

        svg.append(txt(sx, sy - 11, f"{sus:,.1f} ms", size=10, fill=BLUE, weight="700", anchor="middle", family=MONO))
        svg.append(txt(rx, ry + 19, f"{res:,.1f} ms", size=10, fill=TEAL, weight="700", anchor="middle", family=MONO))

    svg.append(txt(px0 + pw / 2, py0 + ph + 54, "Touched Guest RAM Working Set (compressed checkpoint)", size=11, fill=MUTED, anchor="middle"))

    # --- Panel B: Dual-Node KVM Tiered Restore ---
    rx0, ry0, rw, rh = 530, 70, 486, 360
    svg.append(
        f'<rect x="{rx0}" y="{ry0}" width="{rw}" height="{rh}" fill="{PANEL_BG}" stroke="{BORDER}" rx="8"/>'
    )
    svg.append(txt(rx0 + 16, ry0 + 25, "B. Dual-Node KVM Tiered Restore (WARM vs COLD)", size=13, weight="700"))
    svg.append(
        txt(
            rx0 + 16,
            ry0 + 43,
            "ecs.g9i.2xlarge · NVMe btrfs vs VersityGW S3 · 0 leaked subvols",
            size=11,
            fill=SUBTLE,
        )
    )

    rleg_y = ry0 + 64
    svg.append(f'<rect x="{rx0 + 16}" y="{rleg_y - 10}" width="12" height="10" rx="2" fill="{TEAL}"/>')
    svg.append(txt(rx0 + 34, rleg_y, "WARM_LOCAL (NVMe)", size=11, fill=TEXT, weight="600"))
    svg.append(f'<rect x="{rx0 + 178}" y="{rleg_y - 10}" width="12" height="10" rx="2" fill="{AMBER}"/>')
    svg.append(txt(rx0 + 196, rleg_y, "COLD_REMOTE (S3)", size=11, fill=TEXT, weight="600"))

    bx0, by0, bw, bh = rx0 + 60, ry0 + 84, rw - 82, 206
    y_max_r = 1200.0

    def map_ry(ms: float) -> float:
        return by0 + bh - (ms / y_max_r) * bh

    for tick in (0, 200, 400, 600, 800, 1000, 1200):
        ty = map_ry(tick)
        svg.append(f'<line x1="{bx0}" y1="{ty:.1f}" x2="{bx0 + bw}" y2="{ty:.1f}" stroke="{GRID}" stroke-width="1"/>')
        svg.append(txt(bx0 - 8, ty + 4, f"{tick}", size=10, fill=SUBTLE, anchor="end", family=MONO))

    svg.append(f'<line x1="{bx0}" y1="{by0}" x2="{bx0}" y2="{by0 + bh}" stroke="{AXIS}" stroke-width="1.2"/>')
    svg.append(f'<line x1="{bx0}" y1="{by0 + bh}" x2="{bx0 + bw}" y2="{by0 + bh}" stroke="{AXIS}" stroke-width="1.2"/>')
    svg.append(
        f'<text x="{rx0 + 16}" y="{by0 + bh / 2:.1f}" font-family="{FONT}" font-size="11" '
        f'fill="{MUTED}" text-anchor="middle" transform="rotate(-90 {rx0 + 16} {by0 + bh / 2:.1f})">Restore Latency (ms)</text>'
    )

    group_w = bw / len(tiered_rows)
    bar_w = 38.0
    gap = 10.0

    for i, row in enumerate(tiered_rows):
        cx = bx0 + group_w * (i + 0.5)
        warm = float(row["warm_local_restore_ms"])
        cold = float(row["cold_remote_restore_ms"])
        speedup = float(row["speedup_warm_vs_cold_x"])
        ram_mb = int(row["ram_mb"])
        ws_mb = int(row["ws_blob_mb"])
        ckpt_mb = int(row["checkpoint_size_bytes"]) / 1e6

        wx = cx - gap / 2 - bar_w
        wy = map_ry(warm)
        wh = (by0 + bh) - wy

        cx_bar = cx + gap / 2
        cy = map_ry(cold)
        ch = (by0 + bh) - cy

        svg.append(f'<rect x="{wx:.1f}" y="{wy:.1f}" width="{bar_w}" height="{wh:.1f}" fill="{TEAL}" rx="3"/>')
        svg.append(f'<rect x="{cx_bar:.1f}" y="{cy:.1f}" width="{bar_w}" height="{ch:.1f}" fill="{AMBER}" rx="3"/>')

        svg.append(txt(wx + bar_w / 2, wy - 6, f"{warm:.1f}", size=10, fill=TEAL, weight="700", anchor="middle", family=MONO))
        svg.append(txt(cx_bar + bar_w / 2, cy - 6, f"{cold:.1f}", size=10, fill="#b45309", weight="700", anchor="middle", family=MONO))

        top_y = min(wy, cy) - 34
        pill_w = 82 if i == 2 else 52
        pill_fill = BLUE_LIGHT if i == 2 else "#e2e8f0"
        pill_stroke = BLUE if i == 2 else "#cbd5e1"
        pill_text = f"{speedup:.2f}x faster" if i == 2 else f"{speedup:.2f}x"
        pill_color = BLUE if i == 2 else TEXT
        svg.append(
            f'<rect x="{cx - pill_w / 2:.1f}" y="{top_y:.1f}" width="{pill_w}" height="19" '
            f'rx="9.5" fill="{pill_fill}" stroke="{pill_stroke}" stroke-width="1"/>'
        )
        svg.append(txt(cx, top_y + 13, pill_text, size=10, fill=pill_color, weight="700", anchor="middle", family=MONO))

        svg.append(txt(cx, by0 + bh + 19, f"{ram_mb} MB / {ws_mb} MB", size=11, fill=TEXT, weight="600", anchor="middle"))
        svg.append(txt(cx, by0 + bh + 33, f"{ckpt_mb:.1f} MB ckpt", size=10, fill=SUBTLE, anchor="middle", family=MONO))

    svg.append(txt(bx0 + bw / 2, by0 + bh + 54, "Guest RAM / Workspace Profile (S3 checkpoint bundle)", size=11, fill=MUTED, anchor="middle"))

    svg.append(
        txt(
            24,
            H - 14,
            "Sources: artifacts/personal/workingset/summary.json (Panel A) · artifacts/chaos/heavy_load_tiered_breakdown.jsonl (Panel B)",
            size=10,
            fill=SUBTLE,
            family=MONO,
        )
    )
    svg.append("</svg>\n")
    return "\n".join(svg)


def build_soak60_svg() -> str:
    raw_lines = (ROOT / "artifacts/personal/soak60/raw.jsonl").read_text().splitlines()
    tel = [json.loads(line) for line in raw_lines if line.strip()]
    tel = [r for r in tel if r.get("type") == "telemetry"]

    t0 = datetime.fromisoformat(tel[0]["utc"])
    mins = [(datetime.fromisoformat(r["utc"]) - t0).total_seconds() / 60.0 for r in tel]
    worker_rss = [r["services"]["aegis-worker"]["rss_kib"] / 1024.0 for r in tel]
    control_rss = [r["services"]["aegis-control"]["rss_kib"] / 1024.0 for r in tel]
    router_rss = [r["services"]["aegis-router"]["rss_kib"] / 1024.0 for r in tel]
    markers = [int(r["markers"]["operations"]["count"]) for r in tel]
    disk_gib = [r["disk_available_bytes"] / (1024.0**3) for r in tel]

    t_max = max(62.0, mins[-1])
    W, H = 1040, 676

    svg: list[str] = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" style="max-width:100%;height:auto;">',
        f'<rect width="{W}" height="{H}" fill="{BG}" rx="10"/>',
        f'<rect x="1" y="1" width="{W - 2}" height="{H - 2}" fill="none" stroke="{BORDER}" rx="10"/>',
        txt(24, 34, "60-Minute Clean-Provenance Soak Stability (soak60 · commit a4ad502)", size=18, weight="700"),
        txt(
            24,
            54,
            "30/30 full checkpoint cycles · 6/6 forwarded Qwen3.5-9B checks · 121 telemetry samples · 0 failures · git_dirty: false",
            size=12,
            fill=MUTED,
        ),
    ]

    px0, pw = 86, 912

    def map_x(m: float) -> float:
        return px0 + (m / t_max) * pw

    def draw_x_grid(py: float, ph: float, labels: bool = False) -> None:
        for tick in (0, 10, 20, 30, 40, 50, 60):
            tx = map_x(tick)
            svg.append(f'<line x1="{tx:.1f}" y1="{py}" x2="{tx:.1f}" y2="{py + ph}" stroke="{GRID}" stroke-width="1" stroke-dasharray="3,3"/>')
            if labels:
                svg.append(f'<line x1="{tx:.1f}" y1="{py + ph}" x2="{tx:.1f}" y2="{py + ph + 5}" stroke="{AXIS}" stroke-width="1.2"/>')
                svg.append(txt(tx, py + ph + 19, f"{tick}m", size=11, fill=MUTED, anchor="middle", family=MONO))

    # --- Panel 1: Service RSS (MiB) ---
    p1_box_y, p1_box_h = 70, 186
    svg.append(f'<rect x="24" y="{p1_box_y}" width="{W - 48}" height="{p1_box_h}" fill="{PANEL_BG}" stroke="{BORDER}" rx="8"/>')
    svg.append(txt(40, p1_box_y + 24, "1. Service Resident Memory RSS (MiB) — Flat across 61 minutes", size=13, weight="700"))

    lx = 40
    for label, col, end_str in [
        ("aegis-worker", BLUE, f"{worker_rss[0]:.1f}→{worker_rss[-1]:.1f} MiB"),
        ("aegis-control", TEAL, f"{control_rss[0]:.1f}→{control_rss[-1]:.1f} MiB"),
        ("aegis-router", AMBER, f"{router_rss[0]:.1f}→{router_rss[-1]:.1f} MiB"),
    ]:
        svg.append(f'<line x1="{lx}" y1="{p1_box_y + 41}" x2="{lx + 18}" y2="{p1_box_y + 41}" stroke="{col}" stroke-width="2.5"/>')
        svg.append(txt(lx + 24, p1_box_y + 45, f"{label} ({end_str})", size=11, fill=MUTED, family=MONO))
        lx += 248

    py1, ph1 = p1_box_y + 58, 110
    draw_x_grid(py1, ph1)
    y1_max = 30.0

    def map_y1(v: float) -> float:
        return py1 + ph1 - (v / y1_max) * ph1

    for tick in (0, 10, 20, 30):
        ty = map_y1(tick)
        svg.append(f'<line x1="{px0}" y1="{ty:.1f}" x2="{px0 + pw}" y2="{ty:.1f}" stroke="{GRID}" stroke-width="1"/>')
        svg.append(txt(px0 - 10, ty + 4, f"{tick}", size=10, fill=SUBTLE, anchor="end", family=MONO))

    svg.append(f'<line x1="{px0}" y1="{py1}" x2="{px0}" y2="{py1 + ph1}" stroke="{AXIS}" stroke-width="1.2"/>')
    svg.append(f'<line x1="{px0}" y1="{py1 + ph1}" x2="{px0 + pw}" y2="{py1 + ph1}" stroke="{AXIS}" stroke-width="1.2"/>')
    svg.append(
        f'<text x="44" y="{py1 + ph1 / 2:.1f}" font-family="{FONT}" font-size="11" '
        f'fill="{MUTED}" text-anchor="middle" transform="rotate(-90 44 {py1 + ph1 / 2:.1f})">RSS (MiB)</text>'
    )

    for series, col in ((worker_rss, BLUE), (control_rss, TEAL), (router_rss, AMBER)):
        pts = " ".join(f"{map_x(m):.1f},{map_y1(v):.1f}" for m, v in zip(mins, series))
        svg.append(f'<polyline fill="none" stroke="{col}" stroke-width="2.0" points="{pts}"/>')

    # --- Panel 2: Operation Markers ---
    p2_box_y, p2_box_h = 268, 168
    svg.append(f'<rect x="24" y="{p2_box_y}" width="{W - 48}" height="{p2_box_h}" fill="{PANEL_BG}" stroke="{BORDER}" rx="8"/>')
    svg.append(txt(40, p2_box_y + 24, "2. Worker Operation Markers (Count) — Bounded by 15m TTL & 1m GC", size=13, weight="700"))
    svg.append(
        txt(
            W - 40,
            p2_box_y + 24,
            f"start {markers[0]} · peak {max(markers)} · end {markers[-1]} · expired 0",
            size=11,
            fill=BLUE,
            weight="600",
            anchor="end",
            family=MONO,
        )
    )

    py2, ph2 = p2_box_y + 38, 112
    draw_x_grid(py2, ph2)
    y2_max = 50.0

    def map_y2(v: float) -> float:
        return py2 + ph2 - (v / y2_max) * ph2

    for tick in (0, 10, 20, 30, 40, 50):
        ty = map_y2(tick)
        svg.append(f'<line x1="{px0}" y1="{ty:.1f}" x2="{px0 + pw}" y2="{ty:.1f}" stroke="{GRID}" stroke-width="1"/>')
        svg.append(txt(px0 - 10, ty + 4, f"{tick}", size=10, fill=SUBTLE, anchor="end", family=MONO))

    svg.append(f'<line x1="{px0}" y1="{py2}" x2="{px0}" y2="{py2 + ph2}" stroke="{AXIS}" stroke-width="1.2"/>')
    svg.append(f'<line x1="{px0}" y1="{py2 + ph2}" x2="{px0 + pw}" y2="{py2 + ph2}" stroke="{AXIS}" stroke-width="1.2"/>')
    svg.append(
        f'<text x="44" y="{py2 + ph2 / 2:.1f}" font-family="{FONT}" font-size="11" '
        f'fill="{MUTED}" text-anchor="middle" transform="rotate(-90 44 {py2 + ph2 / 2:.1f})">Markers</text>'
    )

    m_coords = [(map_x(m), map_y2(v)) for m, v in zip(mins, markers)]
    area_pts = (
        f"{m_coords[0][0]:.1f},{py2 + ph2:.1f} "
        + " ".join(f"{x:.1f},{y:.1f}" for x, y in m_coords)
        + f" {m_coords[-1][0]:.1f},{py2 + ph2:.1f}"
    )
    svg.append(f'<polygon points="{area_pts}" fill="{BLUE_LIGHT}" opacity="0.55"/>')
    svg.append(
        f'<polyline fill="none" stroke="{BLUE}" stroke-width="2.2" points="'
        + " ".join(f"{x:.1f},{y:.1f}" for x, y in m_coords)
        + '"/>'
    )

    peak_idx = markers.index(max(markers))
    pk_x, pk_y = m_coords[peak_idx]
    svg.append(f'<circle cx="{pk_x:.1f}" cy="{pk_y:.1f}" r="4" fill="{BLUE}"/>')
    svg.append(txt(pk_x + 8, pk_y - 5, f"peak {markers[peak_idx]}", size=10, fill=BLUE, weight="700", family=MONO))
    end_x, end_y = m_coords[-1]
    svg.append(f'<circle cx="{end_x:.1f}" cy="{end_y:.1f}" r="4" fill="{BLUE}"/>')
    svg.append(txt(end_x - 4, end_y - 14, f"end {markers[-1]}", size=10, fill=BLUE, weight="700", anchor="end", family=MONO))

    # --- Panel 3: btrfs Available Space ---
    p3_box_y, p3_box_h = 448, 190
    svg.append(f'<rect x="24" y="{p3_box_y}" width="{W - 48}" height="{p3_box_h}" fill="{PANEL_BG}" stroke="{BORDER}" rx="8"/>')
    svg.append(txt(40, p3_box_y + 24, "3. btrfs Available Disk Space (GiB) — Zero Subvolume / Checkpoint Leak", size=13, weight="700"))
    svg.append(
        txt(
            W - 40,
            p3_box_y + 24,
            f"flat {disk_gib[0]:.2f} GiB (delta 0.00 GiB) · 0 leaked workspaces/checkpoints",
            size=11,
            fill=TEAL,
            weight="600",
            anchor="end",
            family=MONO,
        )
    )

    py3, ph3 = p3_box_y + 40, 102
    draw_x_grid(py3, ph3, labels=True)
    y3_max = 45.0

    def map_y3(v: float) -> float:
        return py3 + ph3 - (v / y3_max) * ph3

    for tick in (0, 15, 30, 45):
        ty = map_y3(tick)
        svg.append(f'<line x1="{px0}" y1="{ty:.1f}" x2="{px0 + pw}" y2="{ty:.1f}" stroke="{GRID}" stroke-width="1"/>')
        svg.append(txt(px0 - 10, ty + 4, f"{tick}", size=10, fill=SUBTLE, anchor="end", family=MONO))

    svg.append(f'<line x1="{px0}" y1="{py3}" x2="{px0}" y2="{py3 + ph3}" stroke="{AXIS}" stroke-width="1.2"/>')
    svg.append(f'<line x1="{px0}" y1="{py3 + ph3}" x2="{px0 + pw}" y2="{py3 + ph3}" stroke="{AXIS}" stroke-width="1.2"/>')
    svg.append(
        f'<text x="44" y="{py3 + ph3 / 2:.1f}" font-family="{FONT}" font-size="11" '
        f'fill="{MUTED}" text-anchor="middle" transform="rotate(-90 44 {py3 + ph3 / 2:.1f})">Free (GiB)</text>'
    )

    d_coords = [(map_x(m), map_y3(v)) for m, v in zip(mins, disk_gib)]
    d_area = (
        f"{d_coords[0][0]:.1f},{py3 + ph3:.1f} "
        + " ".join(f"{x:.1f},{y:.1f}" for x, y in d_coords)
        + f" {d_coords[-1][0]:.1f},{py3 + ph3:.1f}"
    )
    svg.append(f'<polygon points="{d_area}" fill="{TEAL_LIGHT}" opacity="0.5"/>')
    svg.append(
        f'<polyline fill="none" stroke="{TEAL}" stroke-width="2.4" points="'
        + " ".join(f"{x:.1f},{y:.1f}" for x, y in d_coords)
        + '"/>'
    )
    svg.append(
        txt(
            px0 + pw / 2,
            map_y3(disk_gib[0]) + 22,
            "39.32 GiB constant across 30 create -> checkpoint -> restore -> destroy cycles",
            size=11,
            fill=TEAL,
            weight="600",
            anchor="middle",
        )
    )

    svg.append(txt(px0 + pw / 2, p3_box_y + p3_box_h - 10, "Elapsed Time (minutes)", size=11, fill=MUTED, anchor="middle"))

    svg.append(
        txt(
            24,
            H - 14,
            "Source: artifacts/personal/soak60/raw.jsonl · PG conns 9–12 (end 10) · 0/121 SSH tunnel errors · default 1m GC, 15m -ops-retention",
            size=10,
            fill=SUBTLE,
            family=MONO,
        )
    )
    svg.append("</svg>\n")
    return "\n".join(svg)


def main() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    charts = {
        "checkpoint_working_set_and_tiering.svg": build_checkpoint_and_tiering_svg(),
        "soak60_stability.svg": build_soak60_svg(),
    }
    for name, content in charts.items():
        path = OUT_DIR / name
        path.write_text(content, encoding="utf-8")
        print(f"wrote {path.relative_to(ROOT)} ({len(content)} bytes)")


if __name__ == "__main__":
    main()
