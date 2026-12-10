"""Read selected Prefect Cloud application details without storing credentials."""

import json
import os
from urllib.parse import urlparse
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, Request, build_opener


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise HTTPError(req.full_url, code, "Redirect refused", headers, fp)


def main() -> None:
    api_url = os.environ["PREFECT_API_URL"].rstrip("/")
    api_key = os.environ["PREFECT_API_KEY"]
    parsed = urlparse(api_url)
    parts = parsed.path.strip("/").split("/")
    if (
        parsed.scheme != "https"
        or parsed.netloc != "api.prefect.cloud"
        or len(parts) != 5
        or parts[:2] != ["api", "accounts"]
        or parts[3] != "workspaces"
        or not parts[2]
        or not parts[4]
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError("PREFECT_API_URL must be a Prefect Cloud workspace URL")

    queries = (
        ("/flows/filter", {"flows": {"name": {"any_": ["titanic-data-pipeline"]}}},
         ("id", "name")),
        ("/deployments/filter", {"flows": {"name": {"any_": ["titanic-data-pipeline"]}}},
         ("id", "name", "paused")),
        ("/flow_runs/filter", {"flows": {"name": {"any_": ["titanic-data-pipeline"]}}},
         ("id", "name", "state_type", "start_time", "end_time")),
        ("/task_runs/filter", {"flows": {"name": {"any_": ["titanic-data-pipeline"]}}},
         ("id", "name", "state_type", "start_time", "end_time")),
    )
    opener = build_opener(NoRedirect())
    for endpoint, filters, fields in queries:
        payload = json.dumps({**filters, "limit": 10}).encode("utf-8")
        request = Request(
            api_url + endpoint,
            data=payload,
            headers={"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"},
            method="POST",
        )
        with opener.open(request, timeout=30) as response:
            data = json.load(response)
            print(f"POST {endpoint} -> HTTP {response.status}")
        if not isinstance(data, list):
            raise ValueError(f"Unexpected response from {endpoint}: expected a list")
        details = [{key: item.get(key) for key in fields} for item in data]
        if endpoint == "/deployments/filter":
            for item, detail in zip(data, details):
                detail["schedules"] = [
                    {"active": entry.get("active"), "cron": entry.get("schedule", {}).get("cron")}
                    for entry in item.get("schedules", [])
                ]
        print(json.dumps(details, indent=2))


if __name__ == "__main__":
    main()
