import os
from datetime import datetime
from html import escape

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from dotenv import load_dotenv
from pyathena import connect
from streamlit_autorefresh import st_autorefresh

load_dotenv()

st.set_page_config(
    page_title="RideStream | Live Analytics",
    page_icon="🚖",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown(
    """
    <style>
    @import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&display=swap');

    :root {
        --canvas: #0b1120;
        --surface: #111a2c;
        --surface-raised: #152137;
        --border: rgba(148, 163, 184,  0.16);
        --text: #e7edf7;
        --muted: #91a0b8;
        --cyan: #38bdf8;
        --mint: #34d399;
    }

    html, body, [class*="css"] {
        font-family: 'Inter', sans-serif;
    }

    .stApp {
        color: var(--text);
        background:
            radial-gradient(ellipse at 10% 0%, rgba(14, 116, 144, 0.15), transparent 34%),
            var(--canvas);
    }

    [data-testid="stHeader"] {
        background: rgba(11, 17, 32, 0.72);
    }

    [data-testid="stSidebar"] {
        background: #0e1728;
        border-right: 1px solid var(--border);
    }

    [data-testid="stSidebar"] > div:first-child {
        background: transparent;
    }

    div.block-container {
        max-width: 1560px;
        padding: 2rem 2.5rem 3rem;
    }

    .brand {
        color: var(--text);
        font-size: 1.05rem;
        font-weight: 800;
        letter-spacing: -0.03em;
        margin: 0.2rem 0 0.25rem;
    }

    .brand span, .hero-accent {
        color: var(--cyan);
    }

    .sidebar-copy, .hero-subtitle {
        color: var(--muted);
        font-size: 0.88rem;
    }

    .hero-kicker {
        color: var(--mint);
        font-size: 0.72rem;
        font-weight: 700;
        letter-spacing: 0.16em;
        text-transform: uppercase;
        margin-bottom: 0.45rem;
    }

    .hero-title {
        color: #f8fafc;
        font-size: clamp(2rem, 3vw, 2.8rem);
        font-weight: 800;
        letter-spacing: -0.055em;
        line-height: 1.1;
    }

    .hero-subtitle {
        margin-top: 0.65rem;
        margin-bottom: 1.5rem;
    }

    div[data-testid="stMetric"] {
        background: linear-gradient(145deg, rgba(21, 33, 55, 0.98), rgba(17, 26, 44, 0.98));
        border: 1px solid var(--border);
        border-radius: 16px;
        box-shadow: 0 12px 28px rgba(0, 0, 0, 0.16);
        min-height: 118px;
        padding: 1.05rem 1.2rem;
        transition: transform 160ms ease, border-color 160ms ease, box-shadow 160ms ease;
    }

    div[data-testid="stMetric"]:hover {
        border-color: rgba(56, 189, 248, 0.52);
        box-shadow: 0 16px 34px rgba(0, 0, 0, 0.24);
        transform: translateY(-3px);
    }

    [data-testid="stMetricLabel"] p {
        color: var(--muted);
        font-size: 0.82rem;
        font-weight: 600;
    }

    [data-testid="stMetricValue"] {
        color: #f8fafc;
        font-size: 1.8rem;
        font-weight: 700;
        letter-spacing: -0.04em;
    }

    div[data-testid="stVerticalBlockBorderWrapper"] {
        background: linear-gradient(145deg, rgba(17, 26, 44, 0.92), rgba(13, 21, 37, 0.92));
        border: 1px solid var(--border);
        border-radius: 18px;
        padding: 0.45rem 0.7rem 0.7rem;
    }

    .last-updated {
        background: rgba(52, 211, 153, 0.08);
        border: 1px solid rgba(52, 211, 153, 0.2);
        border-radius: 10px;
        color: #a7f3d0;
        font-size: 0.78rem;
        margin: 0.8rem 0 1rem;
        padding: 0.65rem 0.75rem;
    }

    .empty-state {
        background: linear-gradient(145deg, rgba(21, 33, 55, 0.98), rgba(17, 26, 44, 0.98));
        border: 1px dashed rgba(148, 163, 184, 0.28);
        border-radius: 18px;
        color: var(--muted);
        margin: 1rem 0;
        padding: 2.5rem 1rem;
        text-align: center;
    }

    .empty-state strong {
        color: var(--text);
        display: block;
        font-size: 1.1rem;
        margin-bottom: 0.35rem;
    }

    .section-heading {
        color: #f8fafc;
        font-size: 1.12rem;
        font-weight: 700;
        letter-spacing: -0.035em;
        margin: 1.55rem 0 0.8rem;
    }

    .insight-label {
        color: var(--mint);
        font-size: 0.68rem;
        font-weight: 700;
        letter-spacing: 0.12em;
        text-transform: uppercase;
    }

    .insight-value {
        color: #f8fafc;
        font-size: 1.45rem;
        font-weight: 700;
        letter-spacing: -0.04em;
        margin: 0.35rem 0;
    }

    .chart-note {
        color: var(--muted);
        font-size: 0.78rem;
        margin-top: -0.25rem;
    }

    div[data-testid="stButton"] > button[kind="primary"] {
        background: linear-gradient(100deg, #0284c7, #0ea5e9);
        border: 0;
        border-radius: 10px;
        color: white;
        font-weight: 600;
    }

    div[data-testid="stButton"] > button[kind="primary"]:hover {
        border: 0;
        filter: brightness(1.1);
    }

    h2, h3 {
        letter-spacing: -0.03em;
    }
    </style>
    """,
    unsafe_allow_html=True,
)


@st.cache_data(ttl=30, show_spinner=False)
def fetch_data() -> tuple[pd.DataFrame, datetime]:
    required_settings = (
        "ATHENA_S3_STAGING_DIR",
        "AWS_REGION",
        "ATHENA_SCHEMA_NAME",
    )
    missing_settings = [name for name in required_settings if not os.getenv(name)]
    if missing_settings:
        raise ValueError(
            "Missing environment settings: " + ", ".join(missing_settings)
        )

    access_key = os.getenv("AWS_ACCESS_KEY_ID")
    secret_key = os.getenv("AWS_SECRET_ACCESS_KEY")
    if bool(access_key) != bool(secret_key):
        raise ValueError(
            "Set both AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY, or leave "
            "both blank to use the AWS default credentials."
        )

    connection_options = {
        "s3_staging_dir": os.environ["ATHENA_S3_STAGING_DIR"],
        "region_name": os.environ["AWS_REGION"],
        "schema_name": os.environ["ATHENA_SCHEMA_NAME"],
    }
    if access_key and secret_key:
        connection_options["aws_access_key_id"] = access_key
        connection_options["aws_secret_access_key"] = secret_key

    query = """
    WITH parsed AS (
        SELECT
            request_datetime AS request_ts,
            on_scene_datetime AS on_scene_ts,
            pickup_datetime AS pickup_ts,
            dropoff_datetime AS dropoff_ts,
            PULocationID,
            hvfhs_license_num,
            base_passenger_fare,
            tips,
            tolls,
            sales_tax,
            congestion_surcharge,
            airport_fee,
            trip_time
        FROM "processed"
        WHERE pickup_datetime IS NOT NULL
    )
    SELECT
        date_trunc('hour', pickup_ts) AS pickup_hour,
        PULocationID,
        hvfhs_license_num,
        COUNT(*) AS trip_count,
        SUM(base_passenger_fare) AS base_fare_sum,
        COUNT(base_passenger_fare) AS base_fare_count,
        SUM(COALESCE(tips, 0.0)) AS tips_sum,
        SUM(COALESCE(tolls, 0.0)) AS tolls_sum,
        SUM(COALESCE(sales_tax, 0.0)) AS sales_tax_sum,
        SUM(COALESCE(congestion_surcharge, 0.0)) AS congestion_surcharge_sum,
        SUM(COALESCE(airport_fee, 0.0)) AS airport_fee_sum,
        SUM(
            CASE
                WHEN request_ts IS NOT NULL
                    AND on_scene_ts >= request_ts
                THEN date_diff('second', request_ts, on_scene_ts)
                ELSE 0
            END
        ) AS request_to_on_scene_seconds_sum,
        COUNT_IF(
            request_ts IS NOT NULL
                AND on_scene_ts >= request_ts
        ) AS request_to_on_scene_count,
        SUM(
            CASE
                WHEN request_ts IS NOT NULL
                    AND pickup_ts >= request_ts
                THEN date_diff('second', request_ts, pickup_ts)
                ELSE 0
            END
        ) AS request_to_pickup_seconds_sum,
        COUNT_IF(
            request_ts IS NOT NULL
                AND pickup_ts >= request_ts
        ) AS request_to_pickup_count,
        SUM(
            CASE
                WHEN dropoff_ts IS NOT NULL
                    AND dropoff_ts >= pickup_ts
                THEN date_diff('second', pickup_ts, dropoff_ts)
                ELSE 0
            END
        ) AS timestamp_trip_seconds_sum,
        COUNT_IF(
            dropoff_ts IS NOT NULL
                AND dropoff_ts >= pickup_ts
        ) AS timestamp_trip_count,
        SUM(IF(trip_time > 0, trip_time, 0)) AS trip_time_sum,
        COUNT_IF(trip_time > 0) AS trip_time_count,
        APPROX_PERCENTILE(IF(trip_time > 0, trip_time, NULL), 0.50)
            AS median_trip_time_seconds,
        APPROX_PERCENTILE(IF(trip_time > 0, trip_time, NULL), 0.95)
            AS p95_trip_time_seconds
    FROM parsed
    WHERE pickup_ts IS NOT NULL
    GROUP BY 1, 2, 3
    """
    with connect(**connection_options) as conn:
        df = pd.read_sql(query, conn)
    return df, datetime.now().astimezone()


def style_chart(fig: go.Figure, height: int = 350) -> go.Figure:
    fig.update_layout(
        height=height,
        margin=dict(l=12, r=12, t=18, b=12),
        font=dict(family="Inter, sans-serif", color="#cbd5e1", size=12),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        hoverlabel=dict(
            bgcolor="#111a2c",
            bordercolor="rgba(148, 163, 184, 0.28)",
            font=dict(family="Inter, sans-serif", color="#f8fafc"),
        ),
    )
    fig.update_xaxes(
        showgrid=False,
        zeroline=False,
        title_text="",
        linecolor="rgba(148, 163, 184, 0.16)",
    )
    fig.update_yaxes(
        showgrid=True,
        gridcolor="rgba(148, 163, 184, 0.10)",
        zeroline=False,
        title_text="",
    )
    return fig


def weighted_average(data: pd.DataFrame, value_sum: str, value_count: str) -> float:
    count = data[value_count].fillna(0).sum()
    if not count:
        return float("nan")
    return data[value_sum].fillna(0).sum() / count


st.sidebar.markdown(
    '<div class="brand">🚖 Ride<span>Stream</span></div>'
    '<div class="sidebar-copy">Real-time lakehouse analytics</div>',
    unsafe_allow_html=True,
)

if st.sidebar.button("↻  Refresh now", type="primary", use_container_width=True):
    st.cache_data.clear()
    st.rerun()

st_autorefresh(interval=30_000, limit=None, key="ride_data_refresh")

st.markdown(
    '<div class="hero-kicker">Live · AWS Athena Lakehouse</div>'
    '<div class="hero-title">RideStream <span class="hero-accent">Analytics</span></div>'
    '<div class="hero-subtitle">A real-time view of ride demand, fare trends, '
    "and operator activity.</div>",
    unsafe_allow_html=True,
)

try:
    with st.spinner("Connecting to the lakehouse and refreshing ride data…"):
        df, last_updated = fetch_data()
except Exception as exc:
    st.error("Ride data could not be loaded from Athena.")
    with st.expander("Show technical details"):
        st.code(str(exc))
    st.stop()

st.sidebar.markdown(
    f'<div class="last-updated">● &nbsp; Last updated<br>'
    f'<strong>{last_updated.strftime("%Y-%m-%d %H:%M:%S %Z")}</strong></div>',
    unsafe_allow_html=True,
)

if df.empty:
    st.markdown(
        '<div class="empty-state"><strong>No data available</strong>'
        "Athena returned no rides for this dataset yet.</div>",
        unsafe_allow_html=True,
    )
    st.stop()

df = df.copy()
result_columns = {
    "pickup_hour",
    "PULocationID",
    "hvfhs_license_num",
    "trip_count",
    "base_fare_sum",
    "base_fare_count",
    "tips_sum",
    "tolls_sum",
    "sales_tax_sum",
    "congestion_surcharge_sum",
    "airport_fee_sum",
    "request_to_on_scene_seconds_sum",
    "request_to_on_scene_count",
    "request_to_pickup_seconds_sum",
    "request_to_pickup_count",
    "timestamp_trip_seconds_sum",
    "timestamp_trip_count",
    "trip_time_sum",
    "trip_time_count",
    "median_trip_time_seconds",
    "p95_trip_time_seconds",
}
missing_columns = sorted(result_columns.difference(df.columns))
if missing_columns:
    st.error(
        "Athena returned an unexpected result schema. Missing query columns: "
        + ", ".join(missing_columns)
    )
    st.stop()

df["pickup_hour"] = pd.to_datetime(df["pickup_hour"], errors="coerce")
df["PULocationID"] = pd.to_numeric(df["PULocationID"], errors="coerce")
numeric_columns = result_columns.difference(
    {"pickup_hour", "PULocationID", "hvfhs_license_num"}
)
for column in numeric_columns:
    df[column] = pd.to_numeric(df[column], errors="coerce")

df = df.dropna(subset=["pickup_hour"]).copy()
df["hour_of_day"] = df["pickup_hour"].dt.hour

if df.empty:
    st.markdown(
        '<div class="empty-state"><strong>No usable ride data</strong>'
        "Athena returned rows, but none had a valid pickup timestamp.</div>",
        unsafe_allow_html=True,
    )
    st.stop()

company_options = sorted(
    df["hvfhs_license_num"].dropna().astype(str).unique().tolist()
)
st.sidebar.markdown("### Filters")
selected_companies = st.sidebar.multiselect(
    "Ride companies",
    options=company_options,
    default=company_options,
    help="Clear the selection to include every company.",
)
hour_range = st.sidebar.slider(
    "Pickup hour",
    min_value=0,
    max_value=23,
    value=(0, 23),
    help="Filter pickup hours using the timestamp values in the processed table.",
)

filtered = df[df["hour_of_day"].between(hour_range[0], hour_range[1])].copy()
if selected_companies:
    filtered = filtered[
        filtered["hvfhs_license_num"].astype(str).isin(selected_companies)
    ].copy()

total_trips = int(filtered["trip_count"].fillna(0).sum())
total_base_fare = filtered["base_fare_sum"].fillna(0).sum()
average_fare = weighted_average(filtered, "base_fare_sum", "base_fare_count")
active_companies = filtered["hvfhs_license_num"].nunique()

metric_columns = st.columns(4)
metric_columns[0].metric("Total trips", f"{total_trips:,}")
metric_columns[1].metric(
    "Average base fare",
    f"${average_fare:,.2f}" if pd.notna(average_fare) else "—",
)
metric_columns[2].metric(
    "Base-fare total",
    f"${total_base_fare:,.2f}",
    help="Sum of base_passenger_fare; other fare components are shown separately.",
)
metric_columns[3].metric("Active companies", f"{active_companies:,}")
st.caption("Metrics and charts use the selected company and pickup-hour filters.")

if filtered.empty:
    st.markdown(
        '<div class="empty-state"><strong>No rides match these filters</strong>'
        "Try selecting a wider pickup-hour range or more companies.</div>",
        unsafe_allow_html=True,
    )
    st.stop()

hourly_trip_counts = filtered.groupby("hour_of_day")["trip_count"].sum()
company_trip_counts = filtered.groupby("hvfhs_license_num")["trip_count"].sum()
fare_components = {
    "Base passenger fare": "base_fare_sum",
    "Tips": "tips_sum",
    "Tolls": "tolls_sum",
    "Sales tax": "sales_tax_sum",
    "Congestion surcharge": "congestion_surcharge_sum",
    "Airport fee": "airport_fee_sum",
}

location_summary = (
    filtered.dropna(subset=["PULocationID"])
    .groupby("PULocationID", as_index=False)
    .agg(
        trip_count=("trip_count", "sum"),
        base_fare_sum=("base_fare_sum", "sum"),
        base_fare_count=("base_fare_count", "sum"),
        p95_trip_time_seconds=("p95_trip_time_seconds", "max"),
        trip_time_count=("trip_time_count", "sum"),
    )
)
location_summary["average_fare"] = (
    location_summary["base_fare_sum"]
    / location_summary["base_fare_count"].replace(0, pd.NA)
)
location_summary["location_label"] = location_summary["PULocationID"].map(
    lambda location_id: f"Location {int(location_id)}"
)

st.markdown(
    '<div class="section-heading">Key operating signals</div>',
    unsafe_allow_html=True,
)
insight_columns = st.columns(3, gap="medium")

with insight_columns[0]:
    with st.container(border=True):
        st.markdown(
            '<div class="insight-label">Busiest pickup hour</div>',
            unsafe_allow_html=True,
        )
        peak_demand_hour = int(hourly_trip_counts.idxmax())
        st.markdown(
            f'<div class="insight-value">{peak_demand_hour:02d}:00</div>',
            unsafe_allow_html=True,
        )
        st.caption(f"{int(hourly_trip_counts.max()):,} trips in this hour")

with insight_columns[1]:
    with st.container(border=True):
        st.markdown(
            '<div class="insight-label">Average request-to-pickup</div>',
            unsafe_allow_html=True,
        )
        wait_count = filtered["request_to_pickup_count"].fillna(0).sum()
        if wait_count:
            average_pickup_wait = (
                filtered["request_to_pickup_seconds_sum"].fillna(0).sum()
                / wait_count
                / 60
            )
            st.markdown(
                f'<div class="insight-value">{average_pickup_wait:.1f} min</div>',
                unsafe_allow_html=True,
            )
            st.caption("Request timestamp to pickup timestamp")
        else:
            st.markdown('<div class="insight-value">—</div>', unsafe_allow_html=True)
            st.caption("Required request/pickup timestamps are unavailable")

with insight_columns[2]:
    with st.container(border=True):
        st.markdown(
            '<div class="insight-label">Highest average-fare area</div>',
            unsafe_allow_html=True,
        )
        highest_fare_area = location_summary.dropna(subset=["average_fare"])
        if highest_fare_area.empty:
            st.markdown('<div class="insight-value">—</div>', unsafe_allow_html=True)
            st.caption("No location fare values for this selection")
        else:
            highest_fare_area = highest_fare_area.loc[
                highest_fare_area["average_fare"].idxmax()
            ]
            st.markdown(
                f'<div class="insight-value">{escape(highest_fare_area["location_label"])}</div>',
                unsafe_allow_html=True,
            )
            st.caption(
                f"${highest_fare_area['average_fare']:,.2f} average base fare"
            )

st.markdown(
    '<div class="section-heading">Demand & pickup hotspots</div>',
    unsafe_allow_html=True,
)
chart_columns = st.columns(2, gap="large")

with chart_columns[0]:
    with st.container(border=True):
        st.subheader("Demand trend by pickup hour")
        demand = (
            filtered.groupby("pickup_hour", as_index=False)["trip_count"]
            .sum()
            .sort_values("pickup_hour")
        )
        demand_figure = go.Figure(
            go.Scatter(
                x=demand["pickup_hour"],
                y=demand["trip_count"],
                mode="lines+markers",
                line=dict(color="#38bdf8", width=3, shape="spline"),
                marker=dict(color="#7dd3fc", size=5),
                fill="tozeroy",
                fillcolor="rgba(56, 189, 248, 0.15)",
                hovertemplate=(
                    "%{x|%Y-%m-%d %H:%M}<br>"
                    "<b>%{y:,} trips</b><extra></extra>"
                ),
            )
        )
        style_chart(demand_figure)
        demand_figure.update_yaxes(showgrid=True, rangemode="tozero")
        st.plotly_chart(
            demand_figure, width="stretch", config={"displayModeBar": False}
        )

with chart_columns[1]:
    with st.container(border=True):
        st.subheader("Top 10 pickup zones")
        top_locations = (
            location_summary.nlargest(10, "trip_count")
            .sort_values("trip_count")
            .copy()
        )
        if top_locations.empty:
            st.info("Pickup-location IDs are not available for this selection.")
        else:
            locations_figure = px.bar(
                top_locations,
                x="trip_count",
                y="location_label",
                orientation="h",
                color="average_fare",
                color_continuous_scale=["#164e63", "#38bdf8"],
                hover_data={"average_fare": ":.2f", "trip_count": ":,"},
            )
            locations_figure.update_traces(
                hovertemplate=(
                    "<b>%{y}</b><br>Trips: %{x:,}"
                    "<br>Average base fare: $%{customdata[0]:.2f}<extra></extra>"
                )
            )
            style_chart(locations_figure)
            locations_figure.update_coloraxes(
                showscale=True,
                colorbar=dict(
                    title="Avg base fare",
                    tickprefix="$",
                    thickness=10,
                    outlinewidth=0,
                ),
            )
            locations_figure.update_xaxes(showgrid=True, rangemode="tozero")
            locations_figure.update_yaxes(showgrid=False)
            st.plotly_chart(
                locations_figure,
                width="stretch",
                config={"displayModeBar": False},
            )
            st.caption("Zones are shown as PULocationID values; names need a zone lookup.")
        st.info(
            "This is completed-trip demand, not live driver supply. Driver status "
            "and live driver locations are not present in the source data."
        )

st.markdown(
    '<div class="section-heading">Fare patterns</div>',
    unsafe_allow_html=True,
)
fare_columns = st.columns(2, gap="large")

with fare_columns[0]:
    with st.container(border=True):
        st.subheader("Average base fare over time")
        fare_by_hour = (
            filtered.groupby("pickup_hour", as_index=False)
            .agg(
                fare_sum=("base_fare_sum", "sum"),
                fare_count=("base_fare_count", "sum"),
            )
            .sort_values("pickup_hour")
        )
        fare_by_hour["average_base_fare"] = (
            fare_by_hour["fare_sum"]
            / fare_by_hour["fare_count"].replace(0, pd.NA)
        )
        fare_figure = go.Figure()
        fare_figure.add_trace(
            go.Scatter(
                x=fare_by_hour["pickup_hour"],
                y=fare_by_hour["average_base_fare"],
                mode="lines+markers",
                line=dict(color="#34d399", width=3, shape="spline"),
                marker=dict(color="#6ee7b7", size=5),
                fill="tozeroy",
                fillcolor="rgba(52, 211, 153, 0.12)",
                hovertemplate=(
                    "%{x|%Y-%m-%d %H:%M}<br>"
                    "<b>$%{y:,.2f}</b><extra></extra>"
                ),
                name="Average base fare",
            )
        )
        peak_fares = fare_by_hour.nlargest(
            min(3, len(fare_by_hour)), "average_base_fare"
        )
        if not peak_fares.empty:
            fare_figure.add_trace(
                go.Scatter(
                    x=peak_fares["pickup_hour"],
                    y=peak_fares["average_base_fare"],
                    mode="markers",
                    marker=dict(
                        color="#fb7185",
                        size=11,
                        line=dict(color="#0b1120", width=2),
                    ),
                    hovertemplate=(
                        "%{x|%Y-%m-%d %H:%M}<br>"
                        "<b>Peak base fare: $%{y:,.2f}</b><extra></extra>"
                    ),
                    name="Highest-fare hours",
                )
            )
        style_chart(fare_figure)
        fare_figure.update_yaxes(tickprefix="$", rangemode="tozero")
        st.plotly_chart(
            fare_figure, width="stretch", config={"displayModeBar": False}
        )
        st.caption(
            "Base fare is not a surge multiplier. This dataset cannot confirm "
            "surge pricing."
        )

with fare_columns[1]:
    with st.container(border=True):
        st.subheader("Fare component totals by hour")
        component_hourly = (
            filtered.groupby("pickup_hour", as_index=False)[
                list(fare_components.values())
            ]
            .sum()
            .sort_values("pickup_hour")
        )
        components_figure = go.Figure()
        component_colors = [
            "#38bdf8",
            "#34d399",
            "#818cf8",
            "#fbbf24",
            "#fb7185",
            "#a78bfa",
        ]
        for (label, column), color in zip(fare_components.items(), component_colors):
            components_figure.add_trace(
                go.Bar(
                    x=component_hourly["pickup_hour"],
                    y=component_hourly[column],
                    name=label,
                    marker_color=color,
                    hovertemplate=(
                        "%{x|%Y-%m-%d %H:%M}<br>"
                        f"{label}: $%{{y:,.2f}}<extra></extra>"
                    ),
                )
            )
        style_chart(components_figure)
        components_figure.update_layout(
            barmode="stack",
            legend=dict(orientation="h", yanchor="top", y=-0.2),
        )
        components_figure.update_yaxes(tickprefix="$", rangemode="tozero")
        st.plotly_chart(
            components_figure,
            width="stretch",
            config={"displayModeBar": False},
        )
        st.caption(
            "Source fare components are shown separately; their sum is not "
            "represented as a verified final passenger charge."
        )

st.markdown(
    '<div class="section-heading">Pickup waits & trip duration</div>',
    unsafe_allow_html=True,
)
delay_columns = st.columns(2, gap="large")

with delay_columns[0]:
    with st.container(border=True):
        st.subheader("Request, driver arrival & pickup waits")
        wait_by_hour = (
            filtered.groupby("pickup_hour", as_index=False)
            .agg(
                on_scene_sum=("request_to_on_scene_seconds_sum", "sum"),
                on_scene_count=("request_to_on_scene_count", "sum"),
                pickup_sum=("request_to_pickup_seconds_sum", "sum"),
                pickup_count=("request_to_pickup_count", "sum"),
            )
            .sort_values("pickup_hour")
        )
        wait_by_hour["request_to_on_scene_minutes"] = (
            wait_by_hour["on_scene_sum"]
            / wait_by_hour["on_scene_count"].replace(0, pd.NA)
            / 60
        )
        wait_by_hour["request_to_pickup_minutes"] = (
            wait_by_hour["pickup_sum"]
            / wait_by_hour["pickup_count"].replace(0, pd.NA)
            / 60
        )
        wait_figure = go.Figure()
        wait_figure.add_trace(
            go.Scatter(
                x=wait_by_hour["pickup_hour"],
                y=wait_by_hour["request_to_on_scene_minutes"],
                mode="lines+markers",
                name="Request → on scene",
                line=dict(color="#38bdf8", width=2.5),
                hovertemplate=(
                    "%{x|%Y-%m-%d %H:%M}<br>"
                    "Request → on scene: %{y:.1f} min<extra></extra>"
                ),
            )
        )
        wait_figure.add_trace(
            go.Scatter(
                x=wait_by_hour["pickup_hour"],
                y=wait_by_hour["request_to_pickup_minutes"],
                mode="lines+markers",
                name="Request → pickup",
                line=dict(color="#fbbf24", width=2.5),
                hovertemplate=(
                    "%{x|%Y-%m-%d %H:%M}<br>"
                    "Request → pickup: %{y:.1f} min<extra></extra>"
                ),
            )
        )
        style_chart(wait_figure)
        wait_figure.update_layout(legend=dict(orientation="h", yanchor="top", y=-0.18))
        wait_figure.update_yaxes(title_text="Minutes", rangemode="tozero")
        st.plotly_chart(
            wait_figure, width="stretch", config={"displayModeBar": False}
        )
        st.caption(
            "These are completed-trip timestamp intervals, not a live ETA for active rides."
        )

with delay_columns[1]:
    with st.container(border=True):
        st.subheader("Long-trip risk by pickup zone")
        duration_segments = filtered[
            (filtered["trip_time_count"] >= 30)
            & filtered["p95_trip_time_seconds"].notna()
            & filtered["PULocationID"].notna()
        ]
        duration_by_location = (
            duration_segments.groupby("PULocationID", as_index=False)
            .agg(
                p95_trip_time_seconds=("p95_trip_time_seconds", "max"),
                trip_count=("trip_count", "sum"),
            )
            .nlargest(10, "p95_trip_time_seconds")
            .sort_values("p95_trip_time_seconds")
        )
        duration_by_location["location_label"] = duration_by_location[
            "PULocationID"
        ].map(lambda location_id: f"Location {int(location_id)}")
        if duration_by_location.empty:
            st.info("Not enough valid trip-time data to calculate zone percentiles.")
        else:
            duration_figure = px.bar(
                duration_by_location,
                x="p95_trip_time_seconds",
                y="location_label",
                orientation="h",
                color="p95_trip_time_seconds",
                color_continuous_scale=["#164e63", "#fb7185"],
                hover_data={"trip_count": ":,", "p95_trip_time_seconds": ":.0f"},
            )
            duration_figure.update_traces(
                hovertemplate=(
                    "<b>%{y}</b><br>P95 trip time: %{x:,.0f} seconds"
                    "<br>Trips in selected groups: %{customdata[0]:,}<extra></extra>"
                )
            )
            style_chart(duration_figure)
            duration_figure.update_coloraxes(showscale=False)
            duration_figure.update_xaxes(
                title_text="95th percentile trip time (seconds)",
                showgrid=True,
                rangemode="tozero",
            )
            duration_figure.update_yaxes(showgrid=False)
            st.plotly_chart(
                duration_figure,
                width="stretch",
                config={"displayModeBar": False},
            )
        st.caption(
            "Zone value is the highest hourly/company-group P95 with at least "
            "30 trips. It flags long completed rides; it does not prove a live "
            "trip is stuck."
        )
