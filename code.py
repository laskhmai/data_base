# Cell 20 - Verify actual Azure VM creation date
# Read-only operation

import os
import requests
from datetime import datetime, timezone
from core import pipeline

# Step 1 - Load existing configuration

cfg = pipeline._load_config(
    os.path.join(repo, "configs", "azure.yaml"),
    collector="inventory",
    runtime="databricks"
)

# Step 2 - Reuse existing authentication

tp = pipeline._get_token_provider(
    "azure",
    cfg,
    "databricks",
    None
)

# Step 3 - Verify selected VM

vm_resource_id = VERIFIED_RID.strip()

assert vm_resource_id.lower().startswith("/subscriptions/")
assert "/providers/microsoft.compute/virtualmachines/" in (
    vm_resource_id.lower()
)

print("Selected VM:", vm_resource_id.split("/")[-1])

# Step 4 - Retrieve Azure VM metadata

def get_vm_metadata(resource_id):

    token = tp.get_token()

    if hasattr(token, "token"):
        token = token.token

    response = requests.get(
        f"https://management.azure.com{resource_id}",
        params={"api-version": "2025-04-01"},
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/json"
        },
        timeout=60
    )

    print("Azure response status:", response.status_code)

    response.raise_for_status()

    return response.json()

vm_metadata = get_vm_metadata(vm_resource_id)

# Step 5 - Extract creation information

properties = vm_metadata.get("properties", {})

created_time = properties.get("timeCreated")

print("VM name:", vm_metadata.get("name"))
print("Location:", vm_metadata.get("location"))
print("Creation timestamp:", created_time)
print("Provisioning state:", properties.get("provisioningState"))

# Step 6 - Compare creation and first metric timestamps

if created_time:

    created_dt = datetime.fromisoformat(
        created_time.replace("Z", "+00:00")
    ).astimezone(timezone.utc)

    first_metric = datetime.fromisoformat(
        "2026-12-17T23:30:00+00:00"
    )

    difference_minutes = (
        first_metric - created_dt
    ).total_seconds() / 60

    print("VM creation UTC:", created_dt)
    print("First metric UTC:", first_metric)

    print(
        "Difference in minutes:",
        round(difference_minutes, 2)
    )

    if created_dt.date() == first_metric.date():
        print("VM creation and first metric are on the same date")
    elif created_dt < first_metric:
        print("VM existed before first available metric")
    else:
        print("Review VM identity and timestamp alignment")

else:
    print("Creation timestamp unavailable")

print("Read-only verification completed")