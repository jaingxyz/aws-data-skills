# Security Policy

## Reporting a vulnerability

Please do **not** open a public issue for security vulnerabilities.

Use GitHub's [private vulnerability reporting](https://github.com/jaingxyz/aws-data-skills/security/advisories/new) to report security issues privately. The maintainer is notified directly and a draft advisory is created automatically.

You can expect an initial response within ~7 days. Fix timelines depend on severity and impact.

## Scope

In scope:

- Skill definitions (`skills/*/SKILL.md`), reference templates/code snippets (`skills/*/reference*/`), and evaluation definitions (`skills/*/evals/`), including insecure IAM policy patterns, SQL injection vectors, or unsafe shell/Python patterns recommended by the skills.
- Validation and CI scripts (`tests/`, `.github/workflows/`).

Out of scope:

- Vulnerabilities in AWS services themselves (Aurora DSQL, Kinesis, Firehose, Lambda, S3 Tables, Lake Formation, Redshift Serverless - report those to AWS Security).
- Misconfiguration of an end user's AWS account outside the patterns documented here.

## Supported versions

Only `main` is supported. There are no maintained release branches.
