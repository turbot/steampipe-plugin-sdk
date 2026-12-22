# Releases

The SDK releases through Shipyard. Nobody types a version, cuts a branch or makes a tag by hand.

1. **Every PR into `develop` carries a `Changelog:` line** in its body (the PR template has it). It is one or two accurate sentences a plugin author can read. A PR that changes only files the release does not ship (`notShipped` in `.github/shipyard.yml`, such as tests, `design/`, `docs/` and `.github/`) may leave the line out.
2. **Never edit `CHANGELOG.md` in a PR.** The release writes its section from the `Changelog:` lines of the PRs it ships. A PR that adds a section there makes the cut refuse the release.
3. **A prep job starts a release** when a shipped change is waiting: Shipyard's weekly start files it once that start is live, and until then a person starts the prep. The prep runs through `.github/workflows/shipyard-release.yml` (action `prep`), which cuts `release/<version>`. Fleet opens the release PR into `main` from the cut. Its record runs the SDK's PR test (`.github/workflows/test-pr.yml`, whose `test-pr` job it holds) and builds `turbot/steampipe-plugin-aws` against the candidate, and says SHIP or HOLD.
4. **The approval ask posts in #pipes.** Merging the approved release PR makes the tag, which is the publish: the Go proxy serves the version once the tag exists.
5. **Do not edit `.github/workflows/shipyard-pr.yml` or `.github/workflows/shipyard-release.yml`.** They are the same in every repo.
