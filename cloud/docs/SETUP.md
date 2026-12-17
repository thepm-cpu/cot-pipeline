# Setting it up

About an hour, mostly waiting. Do it on a laptop.

**You need:** an AWS account with 2-step login turned on, this code in a GitHub repository on the
`main` branch, Telegram on your phone, and your pipeline's data folder from the laptop.

---

## Before you start

1. Make a new GitHub repository.
2. Copy everything inside this `cloud` folder into it, including the hidden `.github` folder.
3. Put `pipeline.py` from the main project into its `pipeline` folder.

## 1. Make the Telegram bot

1. In Telegram, open **@BotFather**, send `/newbot`, and pick a name. It gives you a **token**. Keep it secret.
2. Open your new bot and send it any message, for example `hi`.
3. In a browser, open this address with your token in it:
   `https://api.telegram.org/bot<YOUR_TOKEN>/getUpdates`
   Find `"chat":{"id":` followed by a number. That number is your **chat ID**.

## 2. Open AWS CloudShell

Sign in to the AWS console. Set the region (top right) to **Europe (Frankfurt)**. Open
**CloudShell** (the `>_` icon at the top). Then install Terraform:

```bash
sudo dnf install -y dnf-plugins-core
sudo dnf config-manager --add-repo https://rpm.releases.hashicorp.com/AmazonLinux/hashicorp.repo
sudo dnf install -y terraform
```

## 3. Make a bucket for Terraform's memory (once)

```bash
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
STATE_BUCKET=cotpipe-tfstate-$ACCOUNT
aws s3api create-bucket --bucket "$STATE_BUCKET" --region eu-central-1 \
  --create-bucket-configuration LocationConstraint=eu-central-1
aws s3api put-bucket-versioning --bucket "$STATE_BUCKET" \
  --versioning-configuration Status=Enabled
aws s3api put-public-access-block --bucket "$STATE_BUCKET" \
  --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
echo "$STATE_BUCKET"
```

## 4. Build the cloud setup

```bash
git clone https://github.com/<you>/<your-new-repo>.git
cd <your-new-repo>/infra
cp backend.hcl.example backend.hcl            # put your state bucket name in it
cp terraform.tfvars.example terraform.tfvars  # put your repo name and email in it
nano backend.hcl
nano terraform.tfvars
terraform init -backend-config=backend.hcl
terraform apply
```

Type `yes` when asked. It takes a few minutes. At the end it prints some values. Keep this window open.

If the repository is private, `git clone` asks for a password: use a GitHub fine-grained token
with read access to this repository.

## 5. Put in the secrets

In the AWS console, open **Systems Manager → Parameter Store**. For each of these, open it, click
**Edit**, paste the value and save:

| Parameter | Value |
|---|---|
| `/cotpipe/telegram_bot_token` | the token from BotFather |
| `/cotpipe/telegram_chat_id` | your chat ID |
| `/cotpipe/databento_api_key` | your Databento key |

Never paste these into code, chat or GitHub.

## 6. Upload your existing data (once)

In CloudShell, run `terraform output data_bucket` to get the bucket name. In the AWS console, open
**S3**, open that bucket, create a folder called `data`, and upload everything from your pipeline's
data folder into it, keeping the same subfolders. The server copies it down on its first deploy.

## 7. Let GitHub deploy to AWS

Run `terraform output github_variables`. In GitHub, open your repository's **Settings → Secrets and
variables → Actions → Variables** and add each one: `AWS_REGION`, `AWS_ROLE_ARN`,
`ECR_REPOSITORY`, `IMAGE_PLATFORM`, `SERVER_TAG`. These are not secrets; there are no AWS keys anywhere.

## 8. First deploy

In GitHub, open **Actions → deploy → Run workflow**. The first build takes about 10 to 15 minutes.
When it finishes, your bot says **"Bot is online"** on Telegram.

## 9. Test it from your phone

Send `/status`, then `/run`, then `/latest`.

## 10. Turn off the laptop schedule

In Windows Task Scheduler, disable the old pipeline task. Otherwise both machines fetch the same
data and you pay Databento twice.

---

## Everyday use

- **Change the code:** push to `main`. It tests, builds and deploys itself.
- **Run it now without Telegram:** GitHub app → Actions → run-now → Run workflow.
- **Look at the server:** run the `connect_command` from `terraform output`, then:
  - `cd /opt/cotpipe && sudo docker compose logs --tail 50 bot` for the bot
  - `sudo journalctl -u cotpipe-update -n 50` for scheduled runs
  - `systemctl list-timers cotpipe-update.timer` for the next run time
- **Remove it all:** `terraform destroy`. The data bucket is kept on purpose unless you empty it first.

## If something goes wrong

- **The deploy fails at "Checking settings":** a secret is still `CHANGE_ME` or wrong. The log names it.
- **No "Bot is online" message:** check the chat ID, and send `/start` to your bot.
- **First boot problems:** on the server, `sudo cat /var/log/cloud-init-output.log`.
- **The bill:** Terraform made a budget alarm that emails you at 80% of the monthly limit.
