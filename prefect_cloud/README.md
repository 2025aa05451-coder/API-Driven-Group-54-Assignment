# Prefect Cloud deployment on another system

The prepared deployment uses Prefect Cloud for scheduling, run states, logs and
the dashboard. `flow.serve()` executes the analysis in local subprocesses on
the machine running it. It does not by itself provide cloud-hosted compute.
That machine must remain online and authenticated for scheduled runs to start.
If cloud execution is required, use an appropriately configured cloud work pool
and worker or managed infrastructure; that setup is not included here.

The workflow stages the checked-in Titanic CSV and existing analysis script,
executes all preprocessing and EDA, forwards its output to Prefect logs, and
validates the cleaned CSV and eight charts. Output is stored in a separate
directory per flow run, by default `.prefect-output/<flow-run-id>/data`. These
files are on the execution machine, not automatically uploaded to cloud storage
or the GitHub Pages dashboard. Configure backups, retention and storage
capacity if the schedule is left running.

## Setup (Windows PowerShell)

From a copy of the complete repository, with Python 3.11 or newer:

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r prefect_cloud\requirements.txt
prefect cloud login
python prefect_cloud\titanic_flow.py
```

Sign in to the intended workspace using Prefect's login prompt. Keep API keys
out of source files, screenshots and notebook output. The last command creates
the `titanic-data-pipeline/titanic-two-minute` deployment with cron
`*/2 * * * *` and starts its execution process. Leave that terminal open.
Stopping it normally pauses the deployment schedule. Check Prefect Cloud's
deployment and run pages for the real schedule, run states and task logs; a
created schedule is not evidence that runs completed. Verify the plan's limits,
quotas and cost before continuous use.

For a custom output location, set `TITANIC_OUTPUT_DIR` to an absolute writable
directory before starting the process. The flow loads the staged CSV, a copy
of the public Seaborn dataset, avoiding a network dependency during each run.
Every run creates files and charts; runs exceeding two minutes
can queue because the serving process is limited to one concurrent run.

## Cloud API evidence

Set the workspace-specific `PREFECT_API_URL` and `PREFECT_API_KEY` as environment
variables using a secure local method. Do not copy the key into the report or
chat. The URL has this form:

```text
https://api.prefect.cloud/api/accounts/<account-id>/workspaces/<workspace-id>
```

Then run:

```powershell
python prefect_cloud\api_test.py
```

The script sends authenticated POST filter requests for this flow's flows,
deployments, flow runs and task runs. It prints HTTP statuses and selected
fields, not authorization headers. An empty list means no matching entries, not
proof of a completed run. HTTP errors and connectivity failures are reported as
errors rather than mocked. Capture redacted screenshots of genuine responses
and the Prefect Cloud dashboard after deployment.

See [Prefect deployment documentation](https://docs.prefect.io/v3/how-to-guides/deployments/create-deployments)
and [Prefect REST API documentation](https://docs.prefect.io/v3/api-ref/rest-api).
