import time
from io import StringIO
from pathlib import Path
from typing import Optional

import boto3
import requests
from botocore.exceptions import ClientError
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field
from ruamel.yaml import YAML
from ruamel.yaml.scalarstring import DoubleQuotedScalarString

app = FastAPI(title="Aconex Self-Service Onboarding POC")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# --- Local Config ---
LOCALSTACK_URL = "http://localhost:4566"
AWS_REGION = "ap-southeast-2"
TRACKER_TABLE_NAME = "project-onboarding-tracker-dev"
SNS_TOPIC_NAME = "onboarding-notifications"
YAML_PATH = Path("aconex_project_filter.yaml")

AIRFLOW_URL = "http://localhost:8080"
AIRFLOW_USER = "airflow"
AIRFLOW_PASS = "airflow"
AIRFLOW_DAG_ID = "retail_orders_medallion"

# Mock Project API: valid project IDs allowed to onboard
MOCK_VALID_PROJECTS = {
    "1999000111": {"name": "New MEA Solar Project", "active": True},
    "1999000222": {"name": "UK Rail Expansion", "active": True},
    "1999000333": {"name": "Asia1 Port Upgrade", "active": True},
    "1744834631": {"name": "Existing MEA Project (Duplicate Test)", "active": True},
    "9999999999": {"name": "Inactive Project", "active": False},
}

dynamodb = boto3.resource(
    "dynamodb",
    endpoint_url=LOCALSTACK_URL,
    region_name=AWS_REGION,
    aws_access_key_id="test",
    aws_secret_access_key="test",
)
sns = boto3.client(
    "sns",
    endpoint_url=LOCALSTACK_URL,
    region_name=AWS_REGION,
    aws_access_key_id="test",
    aws_secret_access_key="test",
)

yaml_parser = YAML()
yaml_parser.preserve_quotes = True


def ensure_local_aws_resources():
    existing_tables = [t.name for t in dynamodb.tables.all()]
    if TRACKER_TABLE_NAME not in existing_tables:
        dynamodb.create_table(
            TableName=TRACKER_TABLE_NAME,
            AttributeDefinitions=[{"AttributeName": "project_id", "AttributeType": "S"}],
            KeySchema=[{"AttributeName": "project_id", "KeyType": "HASH"}],
            BillingMode="PAY_PER_REQUEST",
        )
    topic_resp = sns.create_topic(Name=SNS_TOPIC_NAME)
    return topic_resp["TopicArn"]


TOPIC_ARN = None


@app.on_event("startup")
def on_startup():
    global TOPIC_ARN
    try:
        TOPIC_ARN = ensure_local_aws_resources()
    except Exception as exc:
        print(f"[WARN] LocalStack not ready on startup: {exc}")


class OnboardRequest(BaseModel):
    project_id: str = Field(..., pattern=r"^\d{6,12}$")
    instance_id: str
    environment: str = "dev"
    requester_email: str = "user@example.com"


def get_airflow_token() -> str:
    resp = requests.post(
        f"{AIRFLOW_URL}/auth/token",
        json={"username": AIRFLOW_USER, "password": AIRFLOW_PASS},
        timeout=15,
    )
    resp.raise_for_status()
    return resp.json()["access_token"]


def trigger_airflow_dag(project_id: str, instance_id: str, env: str) -> str:
    token = get_airflow_token()
    logical_date = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    resp = requests.post(
        f"{AIRFLOW_URL}/api/v2/dags/{AIRFLOW_DAG_ID}/dagRuns",
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        },
        json={
            "logical_date": logical_date,
            "conf": {
                "source_name": "aconex",
                "project_id": project_id,
                "instance_id": instance_id,
                "environment": env,
            },
        },
        timeout=15,
    )
    resp.raise_for_status()
    return resp.json()["dag_run_id"]


def append_project_to_yaml(instance_id: str, project_id: str) -> None:
    content = YAML_PATH.read_text(encoding="utf-8")
    data = yaml_parser.load(content)
    project_ids = data.get("project_ids", {})

    for inst, ids in project_ids.items():
        if str(project_id) in [str(x) for x in (ids or [])]:
            raise ValueError(f"Project {project_id} already exists in YAML under {inst}")

    target_list = project_ids.setdefault(instance_id, [])
    target_list.append(DoubleQuotedScalarString(str(project_id)))

    buf = StringIO()
    yaml_parser.dump(data, buf)
    YAML_PATH.write_text(buf.getvalue(), encoding="utf-8")


def notify_sns(subject: str, message: str):
    if TOPIC_ARN:
        sns.publish(TopicArn=TOPIC_ARN, Subject=subject, Message=message)


@app.get("/")
def serve_ui():
    return FileResponse("index.html")


@app.get("/api/projects/{project_id}")
def mock_project_api(project_id: str):
    proj = MOCK_VALID_PROJECTS.get(project_id)
    if not proj:
        raise HTTPException(status_code=404, detail="Project ID not found in Project API.")
    if not proj["active"]:
        raise HTTPException(status_code=400, detail="Project ID exists but is inactive.")
    return {"project_id": project_id, **proj}


@app.post("/api/onboard")
def onboard_project(req: OnboardRequest):
    table = dynamodb.Table(TRACKER_TABLE_NAME)
    now = int(time.time())
    request_id = f"req-{now}"

    # 1. Validate against Mock Project API
    proj = MOCK_VALID_PROJECTS.get(req.project_id)
    if not proj or not proj["active"]:
        raise HTTPException(
            status_code=400,
            detail=f"Project {req.project_id} is missing or inactive in Project API.",
        )

    # 2. Check ALL instances in aconex_project_filter.yaml
    data = yaml_parser.load(YAML_PATH.read_text(encoding="utf-8"))
    for inst, ids in data.get("project_ids", {}).items():
        if req.project_id in [str(x) for x in (ids or [])]:
            raise HTTPException(
                status_code=409,
                detail=f"Project {req.project_id} is already onboarded in YAML under {inst}.",
            )

    # 3. Acquire atomic lock in DynamoDB
    try:
        table.put_item(
            Item={
                "project_id": req.project_id,
                "instance_id": req.instance_id,
                "environment": req.environment,
                "request_id": request_id,
                "requester_email": req.requester_email,
                "status": "PR_OPENED",
                "updated_at": now,
            },
            ConditionExpression="attribute_not_exists(project_id) OR #st IN (:declined, :closed, :failed)",
            ExpressionAttributeNames={"#st": "status"},
            ExpressionAttributeValues={
                ":declined": "DECLINED",
                ":closed": "CLOSED",
                ":failed": "FAILED",
            },
        )
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            existing = table.get_item(Key={"project_id": req.project_id}).get("Item", {})
            raise HTTPException(
                status_code=409,
                detail=(
                    f"Project {req.project_id} already has an active request "
                    f"(status: {existing.get('status')}, instance: {existing.get('instance_id')})."
                ),
            )
        raise

    notify_sns(
        f"Action Required: New Aconex Onboarding ({req.project_id})",
        f"Request {request_id} for {req.project_id} ({req.instance_id}, {req.environment}) is pending approval.",
    )
    return {
        "message": "Request submitted! Pending Service Owner approval (merge PR to continue).",
        "project_id": req.project_id,
        "status": "PR_OPENED",
        "request_id": request_id,
    }


@app.post("/api/simulate-approve/{project_id}")
def simulate_pr_merge_and_deploy(project_id: str):
    """Simulates Service Owner / CAB approving & merging the PR."""
    table = dynamodb.Table(TRACKER_TABLE_NAME)
    item = table.get_item(Key={"project_id": project_id}).get("Item")
    if not item:
        raise HTTPException(status_code=404, detail="No onboarding request found.")
    if item["status"] not in ("PR_OPENED", "PENDING_CAB"):
        raise HTTPException(status_code=400, detail=f"Cannot approve from status {item['status']}.")

    # Append to local aconex_project_filter.yaml
    append_project_to_yaml(item["instance_id"], project_id)

    # Trigger local Airflow 3.x DAG
    dag_run_id = trigger_airflow_dag(project_id, item["instance_id"], item["environment"])

    table.update_item(
        Key={"project_id": project_id},
        UpdateExpression="SET #st = :st, dag_run_id = :dr, updated_at = :ts",
        ExpressionAttributeNames={"#st": "status"},
        ExpressionAttributeValues={
            ":st": "DAG_RUNNING",
            ":dr": dag_run_id,
            ":ts": int(time.time()),
        },
    )
    notify_sns(
        f"Approved & Triggered: {project_id}",
        f"PR merged and Airflow DAG triggered ({dag_run_id}).",
    )
    return {"project_id": project_id, "status": "DAG_RUNNING", "dag_run_id": dag_run_id}


@app.post("/api/simulate-decline/{project_id}")
def simulate_pr_decline(project_id: str):
    """Simulates Service Owner closing the PR without merging (releases lock)."""
    table = dynamodb.Table(TRACKER_TABLE_NAME)
    table.update_item(
        Key={"project_id": project_id},
        UpdateExpression="SET #st = :st, updated_at = :ts",
        ExpressionAttributeNames={"#st": "status"},
        ExpressionAttributeValues={":st": "DECLINED", ":ts": int(time.time())},
    )
    notify_sns(f"Declined: {project_id}", f"Onboarding request for {project_id} was declined.")
    return {"project_id": project_id, "status": "DECLINED"}


@app.get("/api/status/{project_id}")
def get_live_status(project_id: str):
    table = dynamodb.Table(TRACKER_TABLE_NAME)
    item = table.get_item(Key={"project_id": project_id}).get("Item")
    if not item:
        raise HTTPException(status_code=404, detail="Not found.")

    # Poll Airflow 3.x live state if DAG is running
    dag_run_id: Optional[str] = item.get("dag_run_id")
    if item["status"] == "DAG_RUNNING" and dag_run_id:
        try:
            token = get_airflow_token()
            r = requests.get(
                f"{AIRFLOW_URL}/api/v2/dags/{AIRFLOW_DAG_ID}/dagRuns/{dag_run_id}",
                headers={"Authorization": f"Bearer {token}"},
                timeout=10,
            )
            if r.ok:
                af_state = r.json().get("state")
                if af_state == "success":
                    item["status"] = "COMPLETED"
                    table.update_item(
                        Key={"project_id": project_id},
                        UpdateExpression="SET #st = :st",
                        ExpressionAttributeNames={"#st": "status"},
                        ExpressionAttributeValues={":st": "COMPLETED"},
                    )
                elif af_state == "failed":
                    item["status"] = "ONBOARDED_WITH_ERRORS"
        except Exception:
            pass
    return item