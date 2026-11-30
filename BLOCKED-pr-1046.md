## Kind: design

PR #1046 bumps github.com/sethvargo/go-retry 0.2.4 to 0.7.0 on a Dependabot branch the fleet does not own (no `agent:dependabot-owned`, `FLEET_DEPENDABOT_BRANCH` is the run's own variable and is not set for this round).

Feedback: `ci` and `Build` fail on `plugin/hydrate_error.go:105:19: undefined: retry.WithMaxDuration` (removed in v0.7.0; use `context.WithTimeout` on the context passed to `retry.Do`). `Backoff` is also now a function, so `query_cache/set_request_subscriber.go` needs a look.

Why not actioned: any fix needs a commit, which stops Dependabot rebasing the branch. I posted the fix-mark comment for head 064613401fb83e87d838f9d77cb69a026327674b; the dispatcher takes the branch over on that mark and starts the fix round.

Recommendation: let the dispatcher start the fix round, or close the PR and pin go-retry.
