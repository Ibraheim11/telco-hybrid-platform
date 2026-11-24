"""Run from repository root: uv run streamlit run ui/streamlit_app.py."""

import streamlit as st

from ui.api_client import CATEGORIES, NUMERIC, APIClient, DashboardError, summarize


def main():
    st.set_page_config(
        page_title="Telco · Churn insights", page_icon="📊", layout="wide"
    )
    st.title("Telco churn insights")
    st.caption("Route Academy · Hybrid data & ML platform · Phase 7C")
    try:
        client = APIClient()
    except DashboardError as exc:
        st.error(str(exc))
        st.stop()
    st.sidebar.header("Local service")
    st.sidebar.button("Refresh dashboard")
    st.sidebar.caption(
        "Refresh checks readiness and reloads stored results. No polling."
    )
    try:
        health = client.health()
        if health["status"] == "ready":
            st.sidebar.success("API reachable and ready")
        else:
            st.sidebar.warning("API reachable · dependencies unavailable")
        st.sidebar.text(f"Model: {health['model']}\nDatabase: {health['database']}")
    except DashboardError as exc:
        st.sidebar.error(str(exc))
    stored, manual = st.tabs(["Stored scoring results", "On-demand prediction"])
    with stored:
        st.subheader("Latest worker scores")
        st.caption(
            "Up to 100 most recently updated customers. One current row per customer; "
            "this is not a prediction history or a population-wide estimate."
        )
        try:
            rows = client.recent()
            if not rows:
                st.info(
                    "No stored predictions yet. Run the scoring worker "
                    "when its inputs are ready."
                )
            else:
                summary = summarize(rows)
                a, b, c = st.columns(3)
                a.metric("Customers shown", summary["count"])
                b.metric("Mean churn probability", f"{summary['mean_probability']:.1%}")
                c.metric("High risk", summary["risks"]["High"])
                st.bar_chart(
                    summary["risks"], x_label="Risk level", y_label="Customers"
                )
                st.dataframe(
                    rows,
                    hide_index=True,
                    width="stretch",
                    column_config={
                        "customer_id": st.column_config.NumberColumn(
                            "Customer ID", format="%d"
                        ),
                        "churn_probability": st.column_config.NumberColumn(
                            "Churn probability", format="percent"
                        ),
                        "risk_level": "Risk level",
                        "model_version": "Model version",
                        "updated_at": "Updated timestamp (with timezone)",
                    },
                )
        except DashboardError as exc:
            st.error(str(exc))
    with manual:
        st.subheader("Explore one customer's churn risk")
        st.info("On-demand only. This prediction is not saved to PostgreSQL.")
        st.caption(
            "Enter all twelve features. FastAPI performs authoritative validation."
        )
        with st.form("prediction"):
            values = {}
            columns = st.columns(3)
            for i, (key, choices) in enumerate(CATEGORIES.items()):
                values[key] = columns[i].selectbox(key, choices)
            for i, key in enumerate(NUMERIC):
                column = columns[i % 3]
                if key == "autopay":
                    values[key] = column.selectbox(key, (0, 1))
                elif key in ("monthly_fee", "avg_daily_minutes", "avg_daily_data_gb"):
                    values[key] = column.number_input(key, min_value=0.0, step=0.1)
                else:
                    values[key] = column.number_input(key, min_value=0, step=1)
            submitted = st.form_submit_button("Predict churn", type="primary")
        if submitted:
            try:
                result = client.predict(values)
                a, b, c = st.columns(3)
                a.metric("Prediction", "Churn" if result["prediction"] else "No churn")
                b.metric("Churn probability", f"{result['churn_probability']:.1%}")
                c.metric("Risk level", result["risk_level"])
                st.caption(
                    "On-demand result for the submitted form. "
                    "No stored rows were changed."
                )
            except DashboardError as exc:
                st.error(str(exc))


if __name__ == "__main__":
    main()
