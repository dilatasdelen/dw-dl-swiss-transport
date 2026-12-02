"""Validate or deploy ONLY. This script never starts a Step Functions execution.

Use --validate-only first (read-only AWS checks), then --deploy after review.
Account, job, script checksum, IAM scope and workflow name are pinned below.
"""

import argparse
import hashlib
import json
import time
from pathlib import Path

REGION = "us-east-1"
ACCOUNT = "144911976943"
JOB = "datavault-load-persistence-bucket"
NAME = "datavault-persistence-sequence"
ROLE_NAME = "datavault-persistence-sequence-role"
ROLE_ARN = f"arn:aws:iam::{ACCOUNT}:role/{ROLE_NAME}"
MACHINE_ARN = f"arn:aws:states:{REGION}:{ACCOUNT}:stateMachine:{NAME}"
SCRIPT_BUCKET = "datavault-v2"
SCRIPT_KEY = "scripts/postgresql/glue_load_persistence_bucket_v2.py"

# Historical deployed-byte pin: readability edits have not been uploaded to AWS.
# Change this only with the matching reviewed script key/job release.
SCRIPT_SHA = "2fa00ebb572b64e90e0a3ba624cbc1039a71a9c57d75caf71445b3d68197b62e"
PURPOSE = "datavault-persistence-sequence"
BASE = Path(__file__).resolve().parent


def main():
    """Validate pinned inputs, then optionally create owned infrastructure.

    Read-only AWS checks run before mutation. Existing resources are compared
    rather than silently overwritten. Deployment never starts a paid Glue run.
    Generated local definition/record files are excluded from Git.
    """
    import boto3

    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--validate-only", action="store_true")
    mode.add_argument("--deploy", action="store_true")
    args = parser.parse_args()
    # Phase 1: validate caller identity, job limits and absence of an active run.
    session = boto3.Session(region_name=REGION)
    if session.client("sts").get_caller_identity()["Account"] != ACCOUNT:
        raise RuntimeError("Wrong AWS account; nothing deployed")
    glue = session.client("glue")
    job = glue.get_job(JobName=JOB)["Job"]
    if (
        job["Command"]["ScriptLocation"] != f"s3://{SCRIPT_BUCKET}/{SCRIPT_KEY}"
        or job.get("GlueVersion") != "5.0"
        or job.get("NumberOfWorkers") != 2
        or job.get("WorkerType") != "G.1X"
        or job.get("Timeout") != 20
        or job.get("MaxRetries", 0) != 0
        or job.get("JobRunQueuingEnabled", False)
        or job.get("ExecutionProperty", {}).get("MaxConcurrentRuns") != 1
        or job.get("Connections", {}).get("Connections") != ["datavault-gold-postgres"]
    ):
        raise RuntimeError("Glue settings differ from reviewed configuration")
    defaults = job.get("DefaultArguments", {})
    allowed = {
        "--CONNECTION_NAME",
        "--BUCKET_ID",
        "--job-language",
        "--TempDir",
        "--enable-metrics",
        "--enable-observability-metrics",
        "--enable-continuous-cloudwatch-log",
        "--conf",
        "--enable-job-insights",
    }
    if set(defaults) - allowed or job.get("NonOverridableArguments", {}):
        raise RuntimeError("Unexpected job arguments; review before deployment")
    if defaults.get("--CONNECTION_NAME") != "datavault-gold-postgres":
        raise RuntimeError("Wrong JDBC connection argument")
    if (
        "--conf" in defaults
        and defaults["--conf"]
        != "spark.sql.catalog.glue_catalog.glue.skip-name-validation=true"
    ):
        raise RuntimeError("Unreviewed Spark configuration")
    if "--enable-job-insights" in defaults and defaults[
        "--enable-job-insights"
    ] not in ("true", "false"):
        raise RuntimeError("Unreviewed diagnostics setting")
    runs = glue.get_job_runs(JobName=JOB, MaxResults=10)["JobRuns"]
    if any(
        run["JobRunState"] in ("STARTING", "RUNNING", "STOPPING", "WAITING")
        for run in runs
    ):
        raise RuntimeError("A Glue run is active; do not overlap controllers")
    # Phase 2: verify deployed script bytes and pin that object's ETag in the workflow.
    s3 = session.client("s3")
    response = s3.get_object(Bucket=SCRIPT_BUCKET, Key=SCRIPT_KEY)
    body = response["Body"].read()
    if hashlib.sha256(body).hexdigest() != SCRIPT_SHA:
        raise RuntimeError("S3 loader checksum mismatch")
    definition = json.loads((BASE / "definition.template.json").read_text())
    definition["States"]["Initialise"]["Assign"]["expectedEtag"] = response["ETag"]
    definition_text = json.dumps(definition, sort_keys=True)
    (BASE / "definition.pinned.json").write_text(
        json.dumps(definition, indent=2) + "\n"
    )
    sfn = session.client("stepfunctions")
    validation = sfn.validate_state_machine_definition(
        definition=definition_text, type="STANDARD", severity="WARNING"
    )
    print("AWS workflow validation:", validation["result"])
    for diagnostic in validation.get("diagnostics", []):
        print(diagnostic["severity"], diagnostic["code"], diagnostic["message"])
    if validation["result"] != "OK":
        raise RuntimeError("AWS rejected workflow definition; nothing deployed")
    print("Account, job settings, loader checksum and inactive-job checks passed.")
    if args.validate_only:
        print("Read-only validation finished. No role, workflow or execution created.")
        return

    # Phase 3 (deploy only): create owned IAM resources or reject configuration drift.
    iam = session.client("iam")
    trust = json.loads((BASE / "trust.json").read_text())
    policy = json.loads((BASE / "permissions.json").read_text())
    try:
        existing = iam.get_role(RoleName=ROLE_NAME)["Role"]
    except iam.exceptions.NoSuchEntityException:
        iam.create_role(
            RoleName=ROLE_NAME,
            AssumeRolePolicyDocument=json.dumps(trust),
            Description="Restricted orchestration of the approved persistence bucket loader",
            Tags=[{"Key": "Purpose", "Value": PURPOSE}],
        )
        print("Created restricted Step Functions execution role.")
    else:
        tags = iam.list_role_tags(RoleName=ROLE_NAME)["Tags"]
        if not any(tag["Key"] == "Purpose" and tag["Value"] == PURPOSE for tag in tags):
            raise RuntimeError(
                "Existing role is not owned by this setup; no policy changed"
            )
        if existing["AssumeRolePolicyDocument"] != trust:
            raise RuntimeError("Existing role trust differs; no policy changed")
    try:
        existing_policy = iam.get_role_policy(RoleName=ROLE_NAME, PolicyName=PURPOSE)[
            "PolicyDocument"
        ]
    except iam.exceptions.NoSuchEntityException:
        iam.put_role_policy(
            RoleName=ROLE_NAME, PolicyName=PURPOSE, PolicyDocument=json.dumps(policy)
        )
    else:
        if existing_policy != policy:
            raise RuntimeError(
                "Existing inline policy differs; inspect before changing"
            )

    # Phase 4: create or verify the workflow; never start an execution here.
    try:
        existing = sfn.describe_state_machine(stateMachineArn=MACHINE_ARN)
    except sfn.exceptions.StateMachineDoesNotExist:
        for attempt in range(6):
            try:
                created = sfn.create_state_machine(
                    name=NAME,
                    definition=definition_text,
                    roleArn=ROLE_ARN,
                    type="STANDARD",
                    loggingConfiguration={"level": "OFF"},
                    tracingConfiguration={"enabled": False},
                    tags=[{"key": "Purpose", "value": PURPOSE}],
                )
                break
            except sfn.exceptions.InvalidArn:
                if attempt == 5:
                    raise
                print("Waiting for IAM role propagation...", flush=True)
                time.sleep(5)
        print("Created:", created["stateMachineArn"])
    else:
        if (
            existing["roleArn"] != ROLE_ARN
            or json.loads(existing["definition"]) != definition
        ):
            raise RuntimeError("Existing workflow differs; no update performed")
        print("Identical workflow already deployed:", MACHINE_ARN)
    (BASE / "deployment_record.json").write_text(
        json.dumps(
            {
                "state_machine_arn": MACHINE_ARN,
                "role_arn": ROLE_ARN,
                "script_sha256": SCRIPT_SHA,
                "script_etag": response["ETag"],
                "definition_sha256": hashlib.sha256(
                    definition_text.encode()
                ).hexdigest(),
                "execution_started": False,
            },
            indent=2,
        )
        + "\n"
    )
    print(
        "Deployment saved. NO execution started. Do not start a CloudShell controller."
    )


if __name__ == "__main__":
    main()
