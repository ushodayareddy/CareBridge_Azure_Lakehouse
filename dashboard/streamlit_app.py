"""CareBridge Gold reporting dashboard. Run with streamlit run dashboard/streamlit_app.py."""

import pandas as pd
import plotly.express as px
import streamlit as st

from streamlit_data import (
    GOLD_DIR, SCHEMAS, VALIDATION, financial_totals, frequency_distribution,
    inr, load_gold, selected,
)

st.set_page_config(page_title="CareBridge Analytics", page_icon="🏥", layout="wide")

PAGES = ["Clinic Performance", "Revenue & Payments", "Data Quality & Reconciliation", "Clinic Operational Scorecard"]
TEAL, BLUE, AMBER = "#087E83", "#365E9D", "#D18A2B"
COLORS = [TEAL, BLUE, AMBER, "#9C5678", "#578866"]
px.defaults.color_discrete_sequence = COLORS

st.markdown("""
<style>
  .block-container {padding-top: 1.5rem; padding-bottom: 2rem; max-width: 1500px;}
  [data-testid="stSidebar"] {background: #f1f6f7;}
  [data-testid="stMetric"] {background: #f3f8f8; border: 1px solid #d5e5e6;
    border-radius: 12px; padding: 14px 18px;}
  [data-testid="stMetricValue"] {color: #153b49;}
  .cb-banner {background: linear-gradient(110deg,#123848,#087e83); color: white;
    border-radius: 14px; padding: 18px 24px; margin-bottom: 15px;}
  .cb-brand {font-size: 13px; letter-spacing: 2px; font-weight: 700; opacity: .88;}
  .cb-title {font-size: 30px; line-height: 1.25; font-weight: 700; margin-top: 4px;}
  .cb-sub {font-size: 14px; opacity: .9; margin-top: 5px;}
</style>
""", unsafe_allow_html=True)


@st.cache_data(ttl=300, max_entries=2, show_spinner=False)
def cached_gold(snapshot_stamp: tuple) -> dict:
    # The stamp invalidates the cache when a reporting input changes.
    return load_gold()


def chart_style(fig, height=310):
    fig.update_layout(template="plotly_white", height=height, margin=dict(l=12, r=12, t=18, b=12),
                      colorway=COLORS, legend_title_text="", font=dict(color="#244451"),
                      paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)")
    return fig


def show_chart(fig):
    st.plotly_chart(chart_style(fig), width="stretch", config={"displayModeBar": False})


def count_metrics(perf):
    values = [int(perf[c].sum()) for c in ("total_appointments", "completed", "cancelled", "no_show")]
    for col, label, value in zip(st.columns(4), ("Appointments", "Completed", "Cancelled", "No-shows"), values):
        rate = f"{value / values[0]:.1%} of appointments" if values[0] and label != "Appointments" else None
        col.metric(label, f"{value:,}", help=rate)


def format_actual(value):
    if isinstance(value, dict):
        return ", ".join(f"{key}: {val:,}" for key, val in value.items())
    return str(value)


def clinic_page(data, ids):
    perf = selected(data["performance"], ids)
    daily = selected(data["daily"], ids)
    count_metrics(perf)
    st.subheader("Daily appointment trends")
    if not daily.empty:
        bounds = (daily.appointment_date.min().date(), daily.appointment_date.max().date())
        period = st.date_input("Trend date range", value=bounds, min_value=bounds[0], max_value=bounds[1])
        if len(period) == 2:
            daily = daily[daily.appointment_date.between(pd.Timestamp(period[0]), pd.Timestamp(period[1]))]
        trend = daily.groupby("appointment_date", as_index=False).total_appointments.sum()
        if len(period) == 2:
            dates = pd.date_range(period[0], period[1], freq="D", name="appointment_date")
            trend = trend.set_index("appointment_date").reindex(dates, fill_value=0).reset_index()
        show_chart(px.area(trend, x="appointment_date", y="total_appointments",
                           labels={"appointment_date": "Date", "total_appointments": "Appointments"}))
    st.caption("Date selection applies to the daily trend. Clinic statistics cover the full Gold snapshot.")
    st.subheader("Clinic-wise appointment performance")
    perf = perf.copy()
    perf["other_statuses"] = perf.total_appointments - perf[["completed", "cancelled", "no_show"]].sum(axis=1)
    long = perf.sort_values("clinic_id").melt(id_vars=["clinic_id", "clinic_name"],
                     value_vars=["completed", "cancelled", "no_show", "other_statuses"],
                     var_name="status", value_name="appointments")
    show_chart(px.bar(long, x="clinic_id", y="appointments", color="status", hover_data=["clinic_name"], barmode="stack",
                      labels={"clinic_id": "Clinic", "appointments": "Appointments", "status": "Status"}))


def revenue_page(data, ids):
    revenue, billing = selected(data["revenue"], ids), selected(data["billing"], ids)
    totals = financial_totals(revenue)
    for col, label, key in zip(st.columns(3), ("Net revenue", "Successful collections", "Net balance"),
                               ("net_revenue", "collections", "net_balance")):
        col.metric(label, inr(totals[key]))
    st.subheader("Monthly revenue and collections")
    trend = revenue.groupby("bill_month", as_index=False)[["net_revenue_paise", "collections_paise", "net_balance_paise"]].sum()
    for column in ("net_revenue", "collections", "net_balance"):
        trend[column] = trend[column + "_paise"] / 100
    figure = px.line(trend, x="bill_month", y=["net_revenue", "collections", "net_balance"], markers=True,
                     labels={"bill_month": "Month", "value": "INR", "variable": "Metric"})
    figure.update_xaxes(dtick="M1", tickformat="%b %Y")
    show_chart(figure)
    st.subheader("Billing reconciliation")
    counts = billing.groupby("payment_category", as_index=False).size().rename(columns={"size": "bills"})
    show_chart(px.bar(counts, x="payment_category", y="bills", color="payment_category",
                      labels={"payment_category": "Payment category", "bills": "Bills"}))
    st.caption("Net balance includes negative balances on overpaid bills. Collections include successful payments.")


def quality_page(data):
    report = data["validation"]
    checks = pd.DataFrame(report["checks"])
    passed = int(checks.status.eq("PASS").sum())
    for col, label, value in zip(st.columns(3), ("Checks passed", "Checks failed", "Gold validation"),
                               (f"{passed}/{len(checks)}", str(len(checks) - passed), report["status"])):
        col.metric(label, value)
    st.caption(f'Independent validation report · Run {report["run_id"]} · All clinics')
    st.subheader("Gold validation checks")
    table = checks[["check", "status"]].rename(columns={"check": "Check", "status": "Status"})
    for col, portion in zip(st.columns(2), (table.iloc[:9], table.iloc[9:])):
        col.table(portion.reset_index(drop=True))
    with st.expander("Actual and expected check values"):
        details = checks[["check", "actual", "expected"]].copy()
        for column in ("actual", "expected"):
            details[column] = details[column].map(format_actual)
        st.table(details.rename(columns={"check": "Check", "actual": "Actual", "expected": "Expected"}))
    st.subheader("Table reconciliation")
    tables = pd.DataFrame(report["tables"])[["table", "rows", "expected_rows", "duplicates", "missing", "unexpected", "changed", "status"]]
    st.table(tables.rename(columns={"table": "Gold table", "rows": "Rows", "expected_rows": "Expected rows"}))
    st.caption("Reconciliation compares Gold with independently reconstructed post-CDC Silver. These results are snapshot-wide.")


def operations_page(data, ids):
    score = selected(data["scorecard"], ids)
    for col, label, value in zip(st.columns(3), ("Clinics", "Appointments", "Visits"),
                               (len(score), int(score.total_appointments.sum()), int(score.total_visits.sum()))):
        col.metric(label, f"{value:,}")
    st.subheader("Clinic operational comparisons")
    long = score.sort_values("clinic_id").melt(id_vars=["clinic_id", "clinic_name"], value_vars=["total_appointments", "total_visits"],
                      var_name="metric", value_name="count")
    show_chart(px.bar(long, x="clinic_id", y="count", color="metric", hover_data=["clinic_name"], barmode="group",
                      labels={"clinic_id": "Clinic", "count": "Count", "metric": "Metric"}))
    st.subheader("Patient visit frequency")
    freq = frequency_distribution(data["frequency"])
    show_chart(px.bar(freq, x="visit_count", y="patients", labels={"visit_count": "Visits per patient", "patients": "Patients"}))
    st.caption("Frequency covers all clinics. Gold frequency has no clinic key, so clinic filters do not apply.")
    summary = score[["clinic_name", "clinic_city", "total_appointments", "total_visits", "net_revenue_paise", "collections_paise", "net_balance_paise"]].copy()
    for column in ("net_revenue", "collections", "net_balance"):
        summary[column] = summary.pop(column + "_paise").map(inr)
    with st.expander("Clinic financial and operational detail"):
        st.dataframe(summary, hide_index=True, width="stretch")


try:
    files = [GOLD_DIR / filename for filename, _ in SCHEMAS.values()] + [VALIDATION]
    stamp = tuple((str(path), path.stat().st_mtime_ns, path.stat().st_size) for path in files)
    data = cached_gold(stamp)
except (OSError, ValueError, KeyError) as exc:
    st.error(f"Unable to load the Gold reporting snapshot: {exc}")
    st.stop()

st.sidebar.markdown("## CareBridge")
page = st.sidebar.radio("Dashboard pages", PAGES)
st.sidebar.divider()
clinics = data["scorecard"][["clinic_id", "clinic_name", "clinic_city"]].drop_duplicates().sort_values("clinic_name")
labels = dict(zip(clinics.clinic_id, clinics.clinic_name))
if page != PAGES[2]:
    cities = sorted(clinics.clinic_city.unique())
    city = st.sidebar.selectbox("City", ["All cities"] + cities)
    options = clinics if city == "All cities" else clinics[clinics.clinic_city.eq(city)]
    chosen = st.sidebar.multiselect("Clinics", options.clinic_id.tolist(), format_func=lambda key: labels[key],
                                    placeholder="All clinics")
    ids = chosen or options.clinic_id.tolist()
else:
    ids = []
    st.sidebar.caption("Quality results cover the full Gold snapshot.")
st.sidebar.caption(f'Gold run: {data["validation"]["run_id"]}')

st.markdown(f'<div class="cb-banner"><div class="cb-brand">CAREBRIDGE · ANALYTICS</div>'
            f'<div class="cb-title">{page}</div><div class="cb-sub">Gold reporting snapshot · '
            f'{data["validation"]["run_id"]} · Synthetic data</div></div>', unsafe_allow_html=True)
if page != PAGES[2] and not ids:
    st.info("Select at least one clinic to display results.")
    st.stop()
if page == PAGES[0]:
    clinic_page(data, ids)
elif page == PAGES[1]:
    revenue_page(data, ids)
elif page == PAGES[2]:
    quality_page(data)
else:
    operations_page(data, ids)
