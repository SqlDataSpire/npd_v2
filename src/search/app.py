import os
from pathlib import Path
import requests
import pandas as pd
import streamlit as st

def load_dotenv():
    env_path = Path(__file__).resolve().parent.parent.parent / ".env"
    if env_path.exists():
        with open(env_path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    k, v = line.split("=", 1)
                    k, v = k.strip(), v.strip().strip('"').strip("'")
                    if k not in os.environ:
                        os.environ[k] = v

load_dotenv()

OPENSEARCH_URL = os.environ.get("OPENSEARCH_URL", "http://127.0.0.1:9200").rstrip("/")
INDEX_NAME = os.environ.get("OPENSEARCH_INDEX", "practitioners")

st.set_page_config(page_title="CMS Provider Discovery", page_icon="🏥", layout="wide")
st.title("🏥 CMS National Provider Directory Search")
st.caption("Powered by MinIO Silver Lakehouse + DuckDB + OpenSearch on K3s")

def get_available_releases():
    releases = {"Latest (Active Alias)": INDEX_NAME}
    latest_date = "unknown"
    try:
        alias_resp = requests.get(f"{OPENSEARCH_URL}/_alias/{INDEX_NAME}", timeout=5)
        if alias_resp.status_code == 200:
            aliased = list(alias_resp.json().keys())
            if aliased:
                latest_date = aliased[0].replace(f"{INDEX_NAME}_", "").replace("_", "-")
                releases = {f"Latest ({latest_date})": INDEX_NAME}
        cat_resp = requests.get(f"{OPENSEARCH_URL}/_cat/indices/{INDEX_NAME}_*?format=json", timeout=5)
        if cat_resp.status_code == 200:
            for item in sorted(cat_resp.json(), key=lambda x: x["index"], reverse=True):
                idx = item["index"]
                label = idx.replace(f"{INDEX_NAME}_", "").replace("_", "-")
                if label != latest_date:
                    releases[label] = idx
    except Exception:
        pass
    return releases

def run_search(target_index: str, query_text: str, states: list[str], specialties: list[str], active_only: bool, size: int = 50):
    must = []
    if query_text.strip():
        must.append({
            "multi_match": {
                "query": query_text.strip(),
                "fields": ["provider_name^3", "npi^4", "specialty^2", "organization_name^2", "city"],
                "fuzziness": "AUTO"
            }
        })
    else:
        must.append({"match_all": {}})

    filters = []
    if states:
        filters.append({"terms": {"state": states}})
    if specialties:
        filters.append({"terms": {"specialty.keyword": specialties}})
    if active_only:
        filters.append({"term": {"is_active": True}})

    body = {
        "size": size,
        "query": {"bool": {"must": must, "filter": filters}},
        "aggs": {
            "states": {"terms": {"field": "state", "size": 60}},
            "specialties": {"terms": {"field": "specialty.keyword", "size": 30}}
        }
    }

    resp = requests.post(f"{OPENSEARCH_URL}/{target_index}/_search", json=body, timeout=10)
    resp.raise_for_status()
    return resp.json()

releases = get_available_releases()

with st.sidebar:
    st.header("Dataset & Filters")
    selected_release_label = st.selectbox("Dataset Release", options=list(releases.keys()))
    target_index = releases[selected_release_label]
    active_only = st.checkbox("Active Providers Only", value=True)
    state_placeholder = st.empty()
    spec_placeholder = st.empty()
    result_limit = st.slider("Max Results", min_value=10, max_value=200, value=50, step=10)

st.info(f"📅 **Active Dataset Version:** `{selected_release_label}`")

query_text = st.text_input(
    "Search by Provider Name, NPI, Specialty, Organization, or City",
    placeholder="e.g. Cardiology Cleveland, 1003000126, Jane Smith..."
)

try:
    # Initial facet fetch + search
    selected_states = st.session_state.get("selected_states", [])
    selected_specs = st.session_state.get("selected_specs", [])

    data = run_search(target_index, query_text, selected_states, selected_specs, active_only, size=result_limit)

    state_buckets = [b["key"] for b in data["aggregations"]["states"]["buckets"]]
    spec_buckets = [b["key"] for b in data["aggregations"]["specialties"]["buckets"]]

    with st.sidebar:
        selected_states = state_placeholder.multiselect("State", options=state_buckets, key="selected_states")
        selected_specs = spec_placeholder.multiselect("Specialty", options=spec_buckets, key="selected_specs")

    total_hits = data["hits"]["total"]["value"]
    took_ms = data["took"]
    st.markdown(f"**{total_hits:,}** matching records found in **{took_ms} ms**")

    records = [hit["_source"] for hit in data["hits"]["hits"]]
    if records:
        df = pd.DataFrame(records)
        display_cols = [c for c in ["npi", "provider_name", "credential", "specialty", "organization_name", "address_line", "city", "state", "postal_code"] if c in df.columns]
        st.dataframe(df[display_cols], use_container_width=True, hide_index=True)

        csv = df[display_cols].to_csv(index=False).encode("utf-8")
        st.download_button("Export Results to CSV", data=csv, file_name="cms_providers_export.csv", mime="text/csv")
    else:
        st.info("No matching providers found. Try broadening your search or clearing filters.")

except requests.exceptions.ConnectionError:
    st.error(f"Cannot connect to OpenSearch at `{OPENSEARCH_URL}`. Make sure `kubectl port-forward -n spark-demo svc/opensearch 9200:9200` is running.")
except Exception as e:
    st.error(f"Search error: {e}")
