# CI/CD: tests, images and releases

Workflow: [`.github/workflows/ci.yml`](../.github/workflows/ci.yml).
Dependency updates: [`.github/dependabot.yml`](../.github/dependabot.yml).

## What runs when

| Event | Tests | Image built | Pushed to `public.ecr.aws/pixelsofts/gokafka-raw` |
|---|---|---|---|
| Push to any branch, or a PR | `go vet`, `go test -race` | amd64 + arm64, not pushed | nothing |
| Push to `main` | yes | yes | `:sha-<7 char sha>` and the moving `:edge` |
| Push a git tag `v1.2.3` | yes | yes | `:v1.2.3`, the moving `:v1.2`, `:stable`, `:latest` |
| Push a pre-release tag `v1.2.3-rc1` | yes | yes | `:v1.2.3-rc1` only |

No version number is created per commit. Every commit on `main` gets a
`sha-*` image (handy for testing on one device, and pruned automatically down to
the newest 20). A version number exists only when you decide to release:

```bash
git checkout main && git pull
git tag v1.0.10
git push origin v1.0.10
```

### Which tag should a device run?

| Device runs | It gets |
|---|---|
| `:stable` (or `:latest`) | every new release, when you push a `v*` tag |
| `:v1.1` | patch releases of 1.1 only (1.1.26, 1.1.27…), never 1.2 |
| `:v1.1.25` | exactly that build, forever |
| `:edge` | every commit on `main` (test devices only) |

A moving tag only takes effect when the device pulls again. The original
Watchtower project (containrrr/watchtower) is no longer maintained and has
issues with Docker 29, so the simplest dependable option is a cron job on each
device that pulls and restarts only when the image changed:

```yaml
# docker-compose.yml on the device
services:
  gokafka-raw:
    image: public.ecr.aws/pixelsofts/gokafka-raw:stable
    env_file: .env
    restart: always
```

```cron
# crontab -e  (every 10 minutes; `up -d` only recreates the container if the image changed)
*/10 * * * * cd /opt/gokafka-raw && docker compose pull -q && docker compose up -d --remove-orphans && docker image prune -f >/dev/null
```

The image is public, so the device needs no registry credentials. If you
prefer a Watchtower-style container, use a maintained fork and scope it with
`--label-enable` to this container only.

## One-time AWS setup (OIDC, no access keys)

Do this in the AWS account that **owns the `pixelsofts` ECR Public alias**
(the one `ECR_PUBLIC_PROFILE` points at in `script/push-to-ecr-public.sh`).
Replace `<ACCOUNT_ID>` below with that account's ID.

### 1. Add GitHub as an identity provider (once per account)

Console: IAM → Identity providers → Add provider → OpenID Connect
- Provider URL: `https://token.actions.githubusercontent.com`
- Audience: `sts.amazonaws.com`

or CLI:

```bash
aws iam create-open-id-connect-provider \
  --url https://token.actions.githubusercontent.com \
  --client-id-list sts.amazonaws.com
```

(Skip if the account already has this provider. AWS no longer needs a thumbprint for it.)

### 2. Create the role `gokafka-raw-github-ci`

(Or reuse the gopub-edge role: add the two `repo:mochigome-git/gokafka-raw:...`
lines to its trust policy and `repository/gokafka-raw` to its resources.)

Trust policy (`trust.json`). Only `main` and `v*` tags of this repo can assume it,
so PRs and other branches can never push images:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "Federated": "arn:aws:iam::<ACCOUNT_ID>:oidc-provider/token.actions.githubusercontent.com"
      },
      "Action": "sts:AssumeRoleWithWebIdentity",
      "Condition": {
        "StringEquals": {
          "token.actions.githubusercontent.com:aud": "sts.amazonaws.com"
        },
        "StringLike": {
          "token.actions.githubusercontent.com:sub": [
            "repo:mochigome-git/gokafka-raw:ref:refs/heads/main",
            "repo:mochigome-git/gokafka-raw:ref:refs/tags/v*"
          ]
        }
      }
    }
  ]
}
```

Permissions policy (`ecr-public-push.json`):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "Login",
      "Effect": "Allow",
      "Action": ["ecr-public:GetAuthorizationToken", "sts:GetServiceBearerToken"],
      "Resource": "*"
    },
    {
      "Sid": "PushAndPrune",
      "Effect": "Allow",
      "Action": [
        "ecr-public:BatchCheckLayerAvailability",
        "ecr-public:InitiateLayerUpload",
        "ecr-public:UploadLayerPart",
        "ecr-public:CompleteLayerUpload",
        "ecr-public:PutImage",
        "ecr-public:DescribeImages",
        "ecr-public:DescribeRepositories",
        "ecr-public:BatchDeleteImage"
      ],
      "Resource": "arn:aws:ecr-public::<ACCOUNT_ID>:repository/gokafka-raw"
    }
  ]
}
```

```bash
aws iam create-role --role-name gokafka-raw-github-ci \
  --assume-role-policy-document file://trust.json
aws iam put-role-policy --role-name gokafka-raw-github-ci \
  --policy-name ecr-public-push --policy-document file://ecr-public-push.json
```

### 3. Tell GitHub which role to use

GitHub repo → Settings → Secrets and variables → Actions → **Variables** tab →
New repository variable:

- Name: `AWS_ROLE_ARN`
- Value: `arn:aws:iam::<ACCOUNT_ID>:role/gokafka-raw-github-ci`

The role ARN is not a secret, so it is a variable, not a secret.

## Cleaning up old images

ECR **Public** does not support lifecycle policies (only private ECR does), so
the workflow prunes instead: after each push to `main` it deletes `sha-*`
images beyond the newest 20 (`KEEP_SHA_IMAGES` in the workflow). An image that
also carries `edge`, `stable`, `latest` or any `v*` tag is never deleted.

If you also keep a **private** ECR repo (`script/deploy-ecr.sh`), this
lifecycle policy does the same job there:

```json
{
  "rules": [
    {
      "rulePriority": 1,
      "description": "Keep only the newest 20 commit images",
      "selection": {
        "tagStatus": "tagged",
        "tagPrefixList": ["sha-"],
        "countType": "imageCountMoreThan",
        "countNumber": 20
      },
      "action": { "type": "expire" }
    },
    {
      "rulePriority": 2,
      "description": "Remove untagged images after 7 days",
      "selection": {
        "tagStatus": "untagged",
        "countType": "sinceImagePushed",
        "countUnit": "days",
        "countNumber": 7
      },
      "action": { "type": "expire" }
    }
  ]
}
```

```bash
aws ecr put-lifecycle-policy --repository-name <private-repo> \
  --lifecycle-policy-text file://lifecycle.json
```

## The old scripts and the private ECR image

`script/deploy-ecr.sh` and `script/push-to-ecr-public.sh` still work for a
manual build from a PC, but they bump `APP_VERSION` in `.env` on every run. With
CI in place, prefer pushing a `v*` tag instead.

`docker-compose.yml` still points at the **private** ECR image
(`717279720802.dkr.ecr.ap-southeast-1.amazonaws.com/pixelsofts/gokafka-raw`).
CI only pushes to ECR Public, like gopub-edge and msp-go. Switch the compose
file to `public.ecr.aws/pixelsofts/gokafka-raw:stable` when you move over.
