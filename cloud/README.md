# Cloud version

A setup to run [the pipeline](../README.md) on AWS, so it doesn't need a laptop. It was designed to pull
new data three times a day, update the weekly tables and send the results to my phone on Telegram.

> **Status: written and tested, never deployed.** I finished the project before putting this part live.
> The 41 automated tests use stand-ins for AWS and Telegram. The full path from push to phone has not been run on AWS.

```mermaid
flowchart LR
  push[Push to main] --> gha[GitHub Actions<br/>tests, build]
  gha -->|OIDC, no stored keys| ecr[(ECR<br/>image registry)]
  gha -->|SSM Run Command| ec2
  subgraph aws[AWS eu-central-1]
    subgraph vpc[VPC: public subnet, zero inbound rules]
      ec2[EC2 t4g.micro<br/>Docker: bot + jobs<br/>systemd timers]
    end
    ecr --> ec2
    ssm[(Parameter Store<br/>secrets)] --> ec2
    ec2 <-->|backup / restore| s3[(S3<br/>versioned data)]
  end
  ec2 -->|fetch data| ext[Databento<br/>CFTC]
  ec2 <-->|results, alerts, /run| tg[Telegram<br/>on my phone]
```

## What it does

- **Runs by itself** at 11:15, 12:30 and 23:30 Lagos time, from systemd timers. Missed runs catch up after a reboot.
- **Sends results**: new or changed weekly tables arrive on Telegram as files, with the run's last output lines.
- **Takes commands** from one Telegram chat: `/run`, `/run nofetch`, `/run retry`, `/status`, `/latest`, `/log`.
- **Raises alerts**: a failed or stuck run reports itself. If a job cannot even start, systemd's `OnFailure` hook alerts from outside Docker.
- **Deploys itself**: once set up, every push to `main` runs the tests, builds an Arm image, pushes it to ECR and rolls it out through SSM.

## How it is built

| Part | Tool | Why |
|---|---|---|
| Infrastructure | Terraform: VPC, EC2, IAM, S3, ECR, SSM, Budgets | All of it is code, rebuilt with one `terraform apply` |
| Server | EC2 t4g.micro, Amazon Linux 2023 | Cheapest size that fits; Graviton (Arm) costs less than x86 |
| Packaging | Docker and Compose | One image runs the bot and the jobs, on the server or a laptop |
| Scheduling | systemd timers in the Africa/Lagos time zone | Survive reboots, catch up missed runs, no extra daemon |
| Delivery | GitHub Actions → ECR → SSM Run Command | No SSH keys, no open ports, tests gate every deploy |
| CI access to AWS | GitHub OIDC | No long-lived AWS keys stored in GitHub |
| Secrets | SSM Parameter Store (SecureString) | Never in code, the image or Terraform state |
| Backups | S3 with versioning | The server is disposable; a new one restores its own data |
| Control | Telegram Bot API, long polling | Works from a phone with zero inbound ports |

## Security choices

- **Nothing can connect in.** The security group has no inbound rules. Admin access is through SSM Session Manager.
- **Least privilege.** The server can only read its own secrets, use its own bucket and pull its own image. The deploy role works only for this repository's `main` branch, and can only send commands to servers tagged `Project=cotpipe`.
- **No stored cloud keys.** GitHub gets short-lived credentials through OIDC.
- **Secrets stay out of everything.** Terraform creates placeholders and ignores their values; the real values are typed into Parameter Store. Errors never print the bot token, and the host alert script passes its URL to curl on stdin so it never shows in the process list.
- **Hardening.** IMDSv2 only, encrypted disk and bucket, S3 public access blocked, containers run as a non-root user.
- **The bot is locked down.** It answers one chat ID only, `/run` accepts named presets only (no free-form arguments), and commands sent while it was offline are not run late.

## Reliability choices

- **One run at a time.** Scheduled runs, Telegram runs and deploys share one lock file. A deploy waits for a running job before restarting the bot.
- **Time limit.** A run that goes past 60 minutes is stopped and reported.
- **No double alerts.** Exit codes tell systemd which failures the job already reported (`SuccessExitStatus=3 4`), so `OnFailure` only fires for failures nobody has heard about.
- **Checked before it switches.** Each deploy checks secrets, Telegram and S3 with the new image before the bot moves to it. A bad image never replaces a good one.
- **Self-healing.** If the server is replaced, its first boot pulls the latest image and restores the data folder from S3.

## Cost

I estimated about **$12 a month** in eu-central-1 (November 2026 prices), with a budget alarm by email:

| Item | Price | Per month |
|---|---|---|
| t4g.micro, on demand | $0.0096 / hour | ≈ $7.00 |
| Public IPv4 address | $0.005 / hour | ≈ $3.65 |
| 12 GB gp3 disk | | ≈ $1.15 |
| S3, ECR, data transfer | | under $0.50 |

There is no NAT gateway, which alone would cost about $35 a month. The server sits in a public
subnet for outgoing traffic only, with zero inbound rules. CPU credits are set to `standard`, so
bursts never add charges.

## Repository layout

```
ops/                 Python: job runner, Telegram bot, S3 backups (tested with pytest)
pipeline/            Where pipeline.py goes (see pipeline/README.md)
deploy/              Host files shipped inside the image: compose.yaml, systemd units, scripts
infra/               Terraform for all AWS resources
.github/workflows/   ci (tests, lint, validate), deploy, run-now
docs/SETUP.md        Step-by-step setup
```

## Run the tests

You need Python 3.12.

```
pip install -r requirements.txt pytest
python -m pytest
```

## Deploy it yourself

See [docs/SETUP.md](docs/SETUP.md). **It creates AWS resources that cost money.**

The workflows in this folder are switched off here, because GitHub only runs workflows from the top of a
repository. To use them, this folder has to become its own repository.

## What I would improve next

- Stop the server between runs (EventBridge Scheduler to start it, a Lambda webhook for Telegram) to bring the cost to about $3 a month.
- Disk and memory alerts with Netdata.
- More tests around the pipeline's own calculations.
- Pin the base image by digest and let Dependabot keep the actions current.
