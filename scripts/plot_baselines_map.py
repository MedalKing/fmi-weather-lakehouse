"""Draw docs/images/baselines-map{,-dark}.png: linear-model RMSE per station on a map.

Reads gold_baselines (a Delta path) and Natural Earth's public-domain country borders
as GeoJSON, and writes a light and a dark version for the README. Natural Earth
(https://www.naturalearthdata.com/) publishes shapefiles; the GeoJSON used is from its
GitHub mirror, release v5.1.2.

    pip install matplotlib==3.11.2
    curl -LO https://raw.githubusercontent.com/nvkelso/natural-earth-vector/v5.1.2/geojson/ne_50m_admin_0_countries.geojson
    python scripts/plot_baselines_map.py --baselines data/delta/gold_baselines \\
        --countries ne_50m_admin_0_countries.geojson
"""

from __future__ import annotations

import argparse
import json
import math
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.colors import LinearSegmentedColormap  # noqa: E402
from matplotlib.patches import Polygon  # noqa: E402

from fmi_lakehouse.spark import get_spark  # noqa: E402
from fmi_lakehouse.transforms.gold import read_table  # noqa: E402

IMAGES = Path(__file__).resolve().parent.parent / "docs" / "images"
# One hue for magnitude, low -> high error. On light, light -> dark (the lightest step
# still stands out from the surface); on dark, its own steps, dark -> light, none darker
# than step 600 so every dot stays visible.
RAMPS = {
    "light": ["#84b9f3", "#519ced", "#257de0", "#1b64be", "#0f4a96", "#0e3d7e"],
    "dark": ["#1757ac", "#2370cd", "#338ced", "#6aabf1", "#9dc8f7", "#cce3fd"],
}
THEMES = {
    "light": {
        "surface": "#ffffff",
        "text": "#1f1f1f",
        "muted": "#5c5c5c",
        "finland": "#f2f2f2",
        "neighbour": "#fafafa",
        "border": "#bdbdbd",
    },
    "dark": {
        "surface": "#191919",
        "text": "#ececec",
        "muted": "#a8a8a8",
        "finland": "#262626",
        "neighbour": "#1f1f1f",
        "border": "#4d4d4d",
    },
}
# Natural Earth lists Åland separately; it is part of Finland (and has stations).
FINLAND = {"Finland", "Aland"}
NEIGHBOURS = {"Sweden", "Norway", "Russia", "Estonia"}
# Selective direct labels: the extremes and the thesis station, each placed over empty
# sea or land (offsets in points) with a leader line.
LABELS = {
    100908: ("Parainen Utö", (-95, -28)),
    102035: ("Utsjoki Kevo", (14, 10)),
    852678: ("Espoo Nuuksio (thesis)", (34, -40)),
}
SCALE_X = math.cos(math.radians(64))  # equirectangular, true to scale near 64° N


def _polygons(geometry: dict) -> list[list[list[float]]]:
    rings = geometry["coordinates"]
    return [p[0] for p in rings] if geometry["type"] == "MultiPolygon" else [rings[0]]


def draw(table, countries: dict, theme: str, out: Path, scored: int) -> None:
    t = THEMES[theme]
    fig, ax = plt.subplots(figsize=(6.4, 8.6), dpi=150)
    fig.patch.set_facecolor(t["surface"])
    ax.set_facecolor(t["surface"])
    for feature in countries["features"]:
        name = feature["properties"]["ADMIN"]
        if name not in FINLAND and name not in NEIGHBOURS:
            continue
        fill = t["finland"] if name in FINLAND else t["neighbour"]
        for ring in _polygons(feature["geometry"]):
            xy = [(lon * SCALE_X, lat) for lon, lat in ring]
            ax.add_patch(Polygon(xy, facecolor=fill, edgecolor=t["border"], linewidth=0.6))

    cmap = LinearSegmentedColormap.from_list("rmse", RAMPS[theme])
    points = ax.scatter(
        table.longitude * SCALE_X,
        table.latitude,
        c=table.rmse_linear_c,
        cmap=cmap,
        s=42,
        edgecolors=t["surface"],
        linewidths=1.2,  # a ring in the surface colour separates overlapping dots
        zorder=3,
    )
    for fmisid, (label, offset) in LABELS.items():
        row = table[table.fmisid == fmisid]
        if row.empty:
            continue
        r = row.iloc[0]
        ax.annotate(
            f"{label}  {r.rmse_linear_c:.2f} °C",
            (r.longitude * SCALE_X, r.latitude),
            xytext=offset,
            textcoords="offset points",
            fontsize=8.5,
            color=t["text"],
            bbox={"boxstyle": "round,pad=0.25", "fc": t["surface"], "ec": "none", "alpha": 0.9},
            arrowprops={"arrowstyle": "-", "color": t["muted"], "lw": 0.8, "shrinkB": 5},
            zorder=4,
        )

    ax.set_xlim(19.0 * SCALE_X, 32.5 * SCALE_X)
    ax.set_ylim(59.4, 70.3)
    ax.set_aspect("equal")
    ax.axis("off")
    bar = fig.colorbar(
        points, ax=ax, orientation="horizontal", fraction=0.035, pad=0.06, shrink=0.72
    )
    bar.set_label("RMSE of the linear model, °C (test split, from 2024-06-30)", color=t["text"])
    bar.outline.set_visible(False)
    bar.ax.tick_params(colors=t["muted"], labelsize=8)
    ax.set_title(
        "Next-day maximum temperature: prediction error per station",
        color=t["text"],
        fontsize=11,
        loc="left",
        pad=30,
    )
    ax.text(  # under the title, above the map
        0.0,
        1.0,
        f"{len(table)} of the {scored} scored stations; the others aren't in FMI's station"
        "\nlist, so have no coordinates. Lower is better. Borders: Natural Earth.",
        transform=ax.transAxes,
        fontsize=8,
        color=t["muted"],
        va="bottom",
    )
    fig.savefig(out, facecolor=t["surface"], bbox_inches="tight")
    plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--baselines", default="data/delta/gold_baselines")
    parser.add_argument("--countries", required=True, type=Path)
    args = parser.parse_args()
    spark = get_spark("baselines-map")
    try:
        table = read_table(spark, args.baselines).toPandas()
    finally:
        spark.stop()
    scored = len(table)
    # A fixed order, so overlapping dots are drawn the same way on every run (the worst
    # on top). Stations missing from the station list have no coordinates.
    table = table.dropna(subset=["latitude", "longitude"]).sort_values(["rmse_linear_c", "fmisid"])
    countries = json.loads(args.countries.read_text(encoding="utf-8"))
    draw(table, countries, "light", IMAGES / "baselines-map.png", scored)
    draw(table, countries, "dark", IMAGES / "baselines-map-dark.png", scored)


if __name__ == "__main__":
    main()
