import base64
import os
import time
from io import StringIO

import requests
from ruamel.yaml import YAML
from ruamel.yaml.scalarstring import DoubleQuotedScalarString

GITHUB_TOKEN = os.getenv("GITHUB_TOKEN", "")
GITHUB_REPO = os.getenv("GITHUB_REPO", "")  # e.g. "your-username/aconex-onboarding-poc"
YAML_FILE_PATH = "aconex_project_filter.yaml"
BASE_BRANCH = "main"

yaml_parser = YAML()
yaml_parser.preserve_quotes = True


def _headers():
    return {
        "Authorization": f"Bearer {GITHUB_TOKEN}",
        "Accept": "application/vnd.github+json",
    }


def create_onboarding_pr(project_id: str, instance_id: str, environment: str) -> dict:
    api_base = f"https://api.github.com/repos/{GITHUB_REPO}"
    headers = _headers()

    # 1. Get base branch SHA
    ref_resp = requests.get(f"{api_base}/git/ref/heads/{BASE_BRANCH}", headers=headers, timeout=15)
    ref_resp.raise_for_status()
    base_sha = ref_resp.json()["object"]["sha"]

    # 2. Create feature branch
    branch_name = f"onboard/{environment}/{project_id}-{int(time.time())}"
    requests.post(
        f"{api_base}/git/refs",
        headers=headers,
        json={"ref": f"refs/heads/{branch_name}", "sha": base_sha},
        timeout=15,
    ).raise_for_status()

    # 3. Fetch YAML from GitHub and append project_id safely
    file_resp = requests.get(
        f"{api_base}/contents/{YAML_FILE_PATH}?ref={BASE_BRANCH}",
        headers=headers,
        timeout=15,
    )
    file_resp.raise_for_status()
    file_data = file_resp.json()
    raw_yaml = base64.b64decode(file_data["content"]).decode("utf-8")

    data = yaml_parser.load(raw_yaml)
    project_ids = data.setdefault("project_ids", {})
    for inst, ids in project_ids.items():
        if str(project_id) in [str(x) for x in (ids or [])]:
            raise ValueError(f"Project {project_id} already exists in GitHub YAML under {inst}")

    project_ids.setdefault(instance_id, []).append(DoubleQuotedScalarString(str(project_id)))

    buf = StringIO()
    yaml_parser.dump(data, buf)
    encoded_yaml = base64.b64encode(buf.getvalue().encode("utf-8")).decode("utf-8")

    # 4. Commit updated YAML to feature branch
    commit_msg = f"PATCH: onboard aconex project {project_id} ({instance_id} / {environment})"
    requests.put(
        f"{api_base}/contents/{YAML_FILE_PATH}",
        headers=headers,
        json={
            "message": commit_msg,
            "content": encoded_yaml,
            "sha": file_data["sha"],
            "branch": branch_name,
        },
        timeout=15,
    ).raise_for_status()

    # 5. Open Pull Request
    pr_resp = requests.post(
        f"{api_base}/pulls",
        headers=headers,
        json={
            "title": commit_msg,
            "head": branch_name,
            "base": BASE_BRANCH,
            "body": f"Automated onboarding PR for `{project_id}` under `{instance_id}` (`{environment}`).",
        },
        timeout=15,
    )
    pr_resp.raise_for_status()
    pr = pr_resp.json()

    result = {
        "pr_number": pr["number"],
        "pr_url": pr["html_url"],
        "branch": branch_name,
        "merged": False,
    }

    # 6. Auto-merge immediately for lower env (dev); leave open for CAB gate in prd
    if environment == "dev":
        merge_resp = requests.put(
            f"{api_base}/pulls/{pr['number']}/merge",
            headers=headers,
            json={"merge_method": "squash", "commit_title": commit_msg},
            timeout=15,
        )
        if merge_resp.ok:
            result["merged"] = True

    return result