## Kind: design

Feedback: the `Build` check (golangci-lint, run 46339816229) fails on this Dependabot bump: `connection/connection_cache.go:32:48: interface{} does not satisfy "github.com/dgraph-io/ristretto/v2".Key (typecheck)`.

Why I cannot action it: the PR's branch is Dependabot's, and a commit is the only fix (move the SDK's ristretto cache to the v2 generic `Key` API). A commit from a run that is not a dispatcher-started fix round would stop Dependabot rebasing the PR.

Recommendation: the dispatcher starts a fix round on the `dependabot-fix` mark posted on the PR for head a0698331bf48 (it takes the PR over first); or a person fixes it, closes it, or asks Dependabot (`@dependabot rebase`, `@dependabot recreate`).
