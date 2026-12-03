# AWS infrastructure (Terraform)

The collector runs on one Windows host, and two things about that host cannot be fixed from the host itself:

- **`raw/` exists in one place.** Option snapshots cannot be fetched again, so a dead disk would lose them for good
  ([`ops/runbooks/disk-full.md`](../../ops/runbooks/disk-full.md), "Longer term").
- **Every check runs on the same machine.** The watchdog, `host_watch` and the Discord alerts all stop with the host,
  so a power or network loss shows up as silence, not as an alert.

This directory defines, as code, the AWS side that closes both gaps: an append-only off-site copy of `raw/`, and alarms
that run outside the host and fire when it stops reporting. Compute stays on the host; nothing here runs the pipeline.

**Status.** The infrastructure is complete and verified offline (below). The two senders it expects are not built yet:
the daily job that uploads `raw/` and sends `BackupSuccess`, and the `HostHeartbeat` call in `host_watch`. Until they
are, `alarm_actions_enabled` stays `false` so the alarms do not email, and nothing is uploaded.

## What it creates

| Stack | Resource | Configuration |
|---|---|---|
| `bootstrap` | S3 bucket for Terraform state | Versioned, SSE-S3, public access blocked, TLS only, old versions expire after 90 days, `prevent_destroy` |
| `live` | S3 bucket `pit-raw-backup-<account>` | Versioning, **Object Lock (governance, 365 days)**, SSE-S3, public access blocked, TLS only, `raw/` to Glacier Deep Archive after 30 days |
| | IAM user and group `pit-backup-writer(s)` | Group policy: `PutObject` and `GetObject` under `raw/` only, `ListBucket` on that prefix, `PutMetricData` to the `PIT` namespace only, and an **explicit deny** on deletes, retention changes and the governance bypass |
| | IAM role `pit-restore` | Read and thaw (`RestoreObject`) `raw/`; assumable only **with MFA** |
| | GitHub OIDC provider and role `pit-ci-plan` | Read-only; trusted only by this repository's pull requests and `main` |
| | SNS topic `pit-alerts` | Email subscriptions from `alert_emails` |
| | CloudWatch alarm `pit-host-heartbeat-missing` | No `HostHeartbeat` for 15 minutes; **missing data counts as breaching** |
| | CloudWatch alarm `pit-backup-stale` | No `BackupSuccess` for 36 hours; missing data counts as breaching |
| | AWS Budget `pit-monthly` | 5 USD a month; emails at 80 % actual and 100 % forecast |

```
infra/terraform/
├── .tflint.hcl
├── bootstrap/          state bucket; local state
└── live/               everything else; state in the bootstrap bucket
    ├── main.tf         names, ARNs, the list of destructive actions
    ├── s3.tf  iam.tf  ci.tf  monitoring.tf  budget.tf
    ├── tests/live.tftest.hcl
    ├── backend.hcl.example
    └── terraform.tfvars.example
```

## Design decisions

- **The bucket enforces the same contract as raw on the host: append-only.** Versioning keeps every write, Object Lock
  blocks deletes, and the writer can neither delete nor shorten a retention, even if another policy is attached to it
  later (explicit deny beats any allow).
- **Governance mode, not compliance.** In compliance mode not even the root user can undo a mistaken retention. In
  governance mode only a principal holding `s3:BypassGovernanceRetention` can, and nothing in this stack holds it.
- **No access key in Terraform.** The host is not in AWS, so it needs a key, but `aws_iam_access_key` would store the
  secret in plain text in the state file. The key is created with the CLI and lives only in the host's `.env`.
- **Policies are attached to a group, not to the user**, so rotating to a new user does not touch the policy.
- **The alarms treat silence as failure.** A heartbeat alarm that ignores missing data never fires when the host dies,
  which is the one case it exists for.
- **CI plans, a person applies.** GitHub Actions gets a short-lived OIDC token and a read-only role, so no AWS key is
  stored in GitHub, and a change reaches the account only through a reviewed, local `apply`.
- **Policy ARNs are built from names**, not read back from resources, so every policy is known at plan time and can
  be tested without an AWS account.
- **SSE-S3, no KMS keys, no access logs.** A customer-managed key costs 1 USD a month per key and access logs cost
  more than they tell for a bucket with one writer. Each check skipped for these reasons has an inline
  `#trivy:ignore` comment with its justification (four in total).

## Verification

[`.github/workflows/terraform.yml`](../../.github/workflows/terraform.yml) runs on every change under `infra/terraform/`:

| Step | Tool | Needs AWS |
|---|---|---|
| Format | `terraform fmt -check` | No |
| Validate both stacks | `terraform validate` | No |
| Tests | `terraform test` with a mocked AWS provider: 10 runs | No |
| Lint | tflint, with the `terraform` recommended preset and the AWS ruleset | No |
| Security scan | trivy `config`, failing on any finding | No |
| Plan | `terraform plan` through OIDC, with `-detailed-exitcode` to report drift | Yes, once applied |

The tests pin what the design depends on: the bucket is private, versioned, locked and archived; the writer has no
delete, wildcard or bypass rights and may only write under `raw/` and the `PIT` namespace; the restore role requires
MFA; the CI role trusts only this repository and holds only read actions; both alarms treat missing data as breaching
and start muted; variable validation rejects bad input. Breaking a property makes CI fail: adding `s3:DeleteObject`
to the writer, or setting an alarm to `notBreaching`, each fails a run (checked by mutating a copy of the stack).

Run the same checks locally without installing anything except Docker:

```bash
cd infra/terraform
docker run --rm -v "$PWD:/work" -w /work hashicorp/terraform:1.13.4 fmt -check -recursive
docker run --rm -v "$PWD:/work" -w /work hashicorp/terraform:1.13.4 -chdir=live init -backend=false
docker run --rm -v "$PWD:/work" -w /work hashicorp/terraform:1.13.4 -chdir=live test
docker run --rm -v "$PWD:/work" aquasec/trivy:0.67.2 config --exit-code 1 /work
```

## Deploy

Needs Terraform 1.10 or later (for the S3 backend's native lockfile) and AWS credentials for an administrator of the
account. Nothing below uploads data.

**1. Bootstrap** (once; local state):

```bash
cd infra/terraform/bootstrap
terraform init && terraform apply
terraform output state_bucket_name
```

**2. Live stack:**

```bash
cd ../live
cp backend.hcl.example backend.hcl            # set bucket to the output above
cp terraform.tfvars.example terraform.tfvars  # state_bucket_name, alert_emails
terraform init -backend-config=backend.hcl
terraform plan -out=live.tfplan && terraform apply live.tfplan
```

Confirm the SNS subscription from the email AWS sends.

**3. The writer's access key** (only when the senders are built):

```bash
aws iam create-access-key --user-name pit-backup-writer
```

Put the key in the host's `.env`. To rotate, create a second key, switch `.env`, then delete the old one.

**4. CI plan.** In the repository settings, set the variables `AWS_PLAN_ROLE_ARN` (output `ci_plan_role_arn`) and
`TF_STATE_BUCKET`, and the secret `TF_ALERT_EMAILS` (a JSON list, such as `["you@example.com"]`). The plan job is
skipped until `AWS_PLAN_ROLE_ARN` is set.

**5. Turn the alarms on** once the host sends both metrics: `alarm_actions_enabled = true`, then plan and apply.
Before shutting the host down on purpose, mute them:
`aws cloudwatch disable-alarm-actions --alarm-names pit-host-heartbeat-missing`.

## Cost

About 1 USD a month once the backup holds 60-120 GB: Deep Archive storage, the lifecycle transition requests and a
little S3 Standard for the most recent 30 days. The CloudWatch metrics and alarms, SNS email, the budget, IAM and OIDC
fall inside the free tier or are free. The first month adds about 3 USD for the initial upload. A restore costs a few
USD (Bulk retrieval; download within the 100 GB monthly free transfer).

## Tearing down

Both buckets have `prevent_destroy`. Object Lock keeps every object version until its retention ends, so the backup
bucket cannot be emptied early without a principal granted `s3:BypassGovernanceRetention`, which this stack never
creates. That is the intended behaviour.
