"""Streamlit dashboard: a live view of the agent mesh, read entirely from the API.

The dashboard never touches Kafka. One read path means the dashboard and any
other API consumer always see the same numbers.

Run: make api, then make dashboard.
"""

from datetime import UTC, datetime

import altair as alt
import pandas as pd
import requests
import streamlit as st

from agent_mesh.config import get_settings

settings = get_settings()
API = settings.api_url
REFRESH_S = settings.dashboard_refresh_seconds
LAG_SAMPLES = 120  # lag history kept in the browser session (10 min at 5 s)

AGENTS = ["detector", "investigator", "policy"]
# Each agent keeps its own colour whatever its rank: categorical slots 1-3 of
# the validated reference palette (all pairs pass the colour-vision checks),
# with the dark-surface steps of the same hues in dark mode.
LAG_COLORS = {
    "light": ["#257de0", "#f47230", "#00b894"],
    "dark": ["#338ced", "#e76624", "#00a888"],
}
# Verdicts are states: reserved status colours, always with an icon and label.
VERDICT = {
    "BLOCK": ("red", ":material/block:"),
    "REVIEW": ("orange", ":material/visibility:"),
    "ALLOW": ("green", ":material/check_circle:"),
}

st.set_page_config(page_title="Kafka Agent Mesh", page_icon=":material/hub:", layout="wide")


def get(path: str, **params) -> requests.Response:
    return requests.get(f"{API}{path}", params=params, timeout=5)


def hhmmss(timestamp: str) -> str:
    return datetime.fromisoformat(timestamp).astimezone().strftime("%H:%M:%S")


def headline(stats: dict) -> None:
    latency = stats["latency"]
    cols = st.columns(4)
    cols[0].metric("Alerts", stats["alerts"], help="Unique alerts raised by the detector")
    cols[1].metric("In the agents", stats["pending_alerts"], help="Alerts not decided yet")
    cols[2].metric(
        "Dead letters",
        stats["dead_letters"],
        help="Messages a service could not process (see below)",
    )
    cols[3].metric(
        "Median latency",
        f"{latency['p50_s']:.1f} s" if latency else "n/a",
        help="Payment to decision. "
        + (f"p95 {latency['p95_s']:.1f} s over {latency['samples']} decisions" if latency else ""),
    )
    cols = st.columns(3)
    for col, verdict in zip(cols, VERDICT, strict=True):
        col.metric(status_label(verdict), stats["decisions"][verdict])


def status_label(verdict: str) -> str:
    """Status colour on the icon only; the text label stays in the text colour."""
    color, icon = VERDICT[verdict]
    return f":{color}[{icon}] {verdict}"


def consumer_lag(groups: list[dict]) -> None:
    st.subheader("Consumer lag per agent")
    st.caption("Messages waiting for each agent's consumer group. Rising lag = falling behind.")
    history = st.session_state.setdefault("lag_history", [])
    previous = history[-1] if history else {}
    lags = {g["group"]: g["lag"] for g in groups}

    cols = st.columns(len(groups))
    for col, g in zip(cols, groups, strict=True):
        lag = g["lag"]
        change = (
            lag - previous[g["group"]]
            if lag is not None and previous.get(g["group"]) is not None
            else None
        )
        col.metric(
            f"{g['group']}",
            lag if lag is not None else "n/a",
            delta=change or None,  # no "0" chip when nothing changed
            delta_color="inverse",  # more lag is bad
            help=f"Consumer group '{g['group']}' reading topic '{g['topic']}'",
        )
        if g["members"] == 0:
            col.caption(f":material/error: not running · {g['state']}")
        else:
            col.caption(f":material/check_circle: {g['members']} member(s) · {g['state']}")

    history.append({"time": datetime.now(UTC), **lags})
    del history[:-LAG_SAMPLES]
    if len(history) > 1:
        st.altair_chart(lag_chart(history), width="stretch")


def lag_chart(history: list[dict]) -> alt.LayerChart:
    """Lag over time: one 2px line per agent, colour fixed to the agent, and a
    hover crosshair whose tooltip lists every agent's lag at that moment."""
    theme = "dark" if st.context.theme.type == "dark" else "light"
    frame = pd.DataFrame(history).melt("time", AGENTS, var_name="agent", value_name="lag")
    # Always from 0, at least 0-5, whole numbers: in the healthy state every
    # lag is 0, and a 0-0 range made the axis read "0.000000".
    peak = frame["lag"].max()
    top = max(5, int(peak) + 1) if pd.notna(peak) else 5
    hover = alt.selection_point(fields=["time"], nearest=True, on="pointerover", empty=False)
    base = alt.Chart(frame).encode(
        x=alt.X("time:T", axis=alt.Axis(format="%H:%M:%S", title=None, grid=False)),
        y=alt.Y(
            "lag:Q",
            title="messages waiting",
            scale=alt.Scale(domain=[0, top]),
            axis=alt.Axis(format="d", tickMinStep=1),
        ),
        color=alt.Color(
            "agent:N",
            scale=alt.Scale(domain=AGENTS, range=LAG_COLORS[theme]),
            legend=alt.Legend(orient="top", title=None),
        ),
    )
    lines = base.mark_line(strokeWidth=2)
    points = base.mark_point(size=64, filled=True).encode(
        opacity=alt.condition(hover, alt.value(1), alt.value(0))
    )
    crosshair = (
        alt.Chart(frame)
        .transform_pivot("agent", value="lag", groupby=["time"])
        .mark_rule(color="gray")
        .encode(
            x="time:T",
            opacity=alt.condition(hover, alt.value(0.4), alt.value(0)),
            tooltip=[alt.Tooltip("time:T", format="%H:%M:%S"), *(f"{a}:Q" for a in AGENTS)],
        )
        .add_params(hover)
    )
    return (lines + points + crosshair).properties(height=220)


def alerts_table(alerts: list[dict]) -> None:
    st.subheader("Live alerts")
    if not alerts:
        st.info("No alerts yet. Start the producer, or `make inject PATTERN=velocity_burst`.")
        return
    frame = pd.DataFrame(
        {
            "time": [hhmmss(a["created_at"]) for a in alerts],
            "customer": [a["customer_id"] for a in alerts],
            "rules": [", ".join(a["rules"]) for a in alerts],
            "status": [a["verdict"] or "in progress" for a in alerts],
            "detail": [a["detail"] for a in alerts],
        }
    )
    st.dataframe(frame, hide_index=True, width="stretch")


def decision_card(d: dict) -> None:
    color, icon = VERDICT[d["verdict"]]
    title = (
        f":{color}[{icon}] **{d['verdict']}** · {d['customer_id']} · risk {d['risk_score']:.2f} · "
        f"{d['latency_s']:.1f} s · {hhmmss(d['created_at'])}"
    )
    with st.expander(title):
        st.badge(d["verdict"], icon=icon, color=color)
        st.markdown(f"**Rules fired:** {', '.join(d['rules'])}")
        st.markdown(f"**Investigator's hypothesis:** {d['hypothesis']}")
        st.markdown("**Evidence:**\n" + "\n".join(f"- {e}" for e in d["evidence"]))
        st.markdown(f"**Policy justification:** {d['justification']}")
        if d["citations"]:
            st.markdown(
                "**Cited policy:** "
                + "; ".join(
                    f"{c['section_id']} ({c['title']}: {c['heading']})" for c in d["citations"]
                )
            )
        for note in d["guardrails"]:
            st.warning(f"Guardrail: {note}", icon=":material/shield:")
        st.caption(
            f"Tools used: {', '.join(d['tools_used']) or 'none'} · "
            f"investigator {d['models']['investigator']} · policy {d['models']['policy']}"
        )


def decisions_list() -> None:
    st.subheader("Agent decisions")
    choice = st.segmented_control(
        "Verdict",
        ["All", *VERDICT],
        default="All",
        key="verdict_filter",
        label_visibility="collapsed",
    )
    params = {"limit": 15} | ({} if choice in (None, "All") else {"verdict": choice})
    decisions = get("/decisions", **params).json()
    if not decisions:
        st.info("No decisions yet.")
    for d in decisions:
        decision_card(d)


def dead_letters(stats: dict) -> None:
    st.subheader("Dead-letter queue")
    if not stats["dead_letters"]:
        st.success("Empty: every message was processed.", icon=":material/check_circle:")
        return
    st.dataframe(
        pd.DataFrame([{"cause": k, "count": v} for k, v in stats["dead_letters_by_cause"].items()]),
        hide_index=True,
    )
    recent = get("/dlq", limit=10).json()
    st.dataframe(
        pd.DataFrame(
            {
                "time": [hhmmss(d["failed_at"]) for d in recent],
                "service": [d["failed_service"] for d in recent],
                "source": [
                    f"{d['source_topic']}[{d['source_partition']}]@{d['source_offset']}"
                    for d in recent
                ],
                "error": [
                    f"{d['error_type']} after {d['attempts']}: {d['error_message'][:80]}"
                    for d in recent
                ],
            }
        ),
        hide_index=True,
        width="stretch",
    )
    st.caption("Fix the cause, then `make dlq-replay`.")


st.title("Kafka Agent Mesh")
st.caption(
    "Card payments → rules → investigator agent → policy agent, connected only by Kafka topics."
)


@st.fragment(run_every=REFRESH_S)
def live() -> None:
    try:
        health = get("/health").json()
        stats = get("/stats").json()
        alerts = get("/alerts", limit=50).json()
    except requests.RequestException:
        st.error(
            f"The API is not reachable at {API}. Start it with `make api`.", icon=":material/error:"
        )
        return
    if health["status"] != "ok":
        st.warning(
            f"API status: {health['status']} (Kafka reachable: {health['kafka']}, "
            f"read model caught up: {health['read_model_caught_up']})",
            icon=":material/warning:",
        )

    headline(stats)
    consumer_lag(stats["consumer_lag"])
    left, right = st.columns([2, 3])
    with left:
        alerts_table(alerts)
    with right:
        decisions_list()
    dead_letters(stats)
    st.caption(f"Updated {datetime.now().strftime('%H:%M:%S')} · refreshes every {REFRESH_S} s")


live()
