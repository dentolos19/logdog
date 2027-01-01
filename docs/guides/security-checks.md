# Security Checks

`just secure` runs the same checks as the [Security Checks workflow](../../.github/workflows/security.yml), which covers every pull request and push to `main`. It needs Docker and [uv](https://docs.astral.sh/uv).

A failure does not stop a deployment, because a new advisory can appear without any change here. The checks only find known patterns, so they do not replace a security review.

## Handling a Failure

- **Secrets** ([gitleaks](https://github.com/gitleaks/gitleaks)): Replace the key with its provider first. Deleting the line is not enough, because the old commit still holds it. Add a fingerprint to [`.gitleaksignore`](../../.gitleaksignore) only for a value that was never a real secret.
- **Dependencies** (`bun audit` and `uv audit`): Run `bun audit fix`, or `uv lock --upgrade-package <package>` for a Python package. When another package's range blocks the fix, add the patched version to `overrides` in `package.json`. If no fix exists and the app does not use the affected part, add `--ignore=<advisory>` to the recipe with the reason. Only high and critical advisories in packages the app ships fail the check. Every known vulnerability in a Python package fails it. If one has no fix and the app does not use the affected part, add it to `ignore-until-fixed` under `[tool.uv.audit]` in `pyproject.toml` with the reason.
- **Workflows** ([zizmor](https://docs.zizmor.sh)): Pin each action to a commit, with its release in a comment. `gh api repos/<owner>/<action>/commits/<tag> -q .sha` prints the commit.
- **Source** ([Semgrep](https://semgrep.dev/docs)): Fix the code. When the finding is wrong, add `// nosemgrep: <rule>` (`# nosemgrep: <rule>` in Python) on the line before it, with the reason. Behind a proxy that re-signs TLS, point `REQUESTS_CA_BUNDLE` at the system certificates.

## Updates

Dependabot is off on purpose, so update packages and pinned actions by hand.
