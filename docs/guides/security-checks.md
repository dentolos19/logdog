# Security Checks

The [Security Checks workflow](../../.github/workflows/security.yml) runs on every pull request and push to `main`. Run the same checks locally with `just secure`, which needs Docker and [uv](https://docs.astral.sh/uv). It runs every check even after one fails, then fails if any did.

| Check        | Looks For                                                             | Tool                                             |
| ------------ | --------------------------------------------------------------------- | ------------------------------------------------ |
| Secrets      | Keys and passwords in any commit of the branch                        | [gitleaks](https://github.com/gitleaks/gitleaks) |
| Dependencies | Known vulnerabilities in the packages the app ships                   | `bun audit`                                      |
| Workflows    | Unpinned actions and unsafe triggers in GitHub workflows              | [zizmor](https://docs.zizmor.sh)                 |
| Source       | Injection, unsafe HTML, and similar mistakes in TypeScript and Python | [Semgrep](https://semgrep.dev/docs)              |

These checks find known patterns. They do not test the SQL validator, the data bridge, or the deployed site, so they do not replace a security review.

A failure does not stop a deployment: a new advisory can appear without any change here, and it must not block an urgent fix. The [Quality Gate](../../.github/workflows/test.yml) does: it runs `just check` and `just test` on pull requests and before every deployment from `main`.

## Handling a Failure

- **Secret**: Replace the key with its provider and update it in Infisical first. Deleting the line is not enough, because the old commit still holds it. Add a fingerprint to [`.gitleaksignore`](../../.gitleaksignore) only for a value that was never a real secret. [`.gitleaks.toml`](../../.gitleaks.toml) skips environment variable names, which the generic rule reports after an empty value.
- **Dependency**: Run `bun audit fix`. When a dependent's range blocks the fix, add the patched version to `overrides` in `package.json`. If no fix exists and the app does not use the affected part, add `--ignore=<advisory>` to the recipe with the reason.
- **Workflow**: Pin an action to a commit, with its release in a comment: `actions/checkout@<commit> # v7.0.1`.
- **Source**: Fix the code, or add `// nosemgrep: <rule>` (`# nosemgrep: <rule>` in Python) on the line before the finding, with the reason, when the finding is wrong.

Only high and critical advisories in Bun packages the app ships fail the check. Development tools and Python packages are not checked.

Behind a proxy that re-signs TLS, Semgrep cannot download its rules. Point it at the system certificates with `REQUESTS_CA_BUNDLE`.

## Updates

Dependabot does not open pull requests: there is no `dependabot.yml`, and its security updates stay off in the repository settings. Update packages and pinned actions by hand. When bumping an action, pin the new release's commit, which `gh api repos/<owner>/<action>/commits/<tag> -q .sha` prints.
