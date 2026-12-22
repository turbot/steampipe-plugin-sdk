
#rebuild the protobuf type definitions
protoc:
	protoc -I ./grpc/proto/ ./grpc/proto/plugin.proto --go_out=./grpc/proto/ --go-grpc_out=./grpc/proto/

# The PR test's checks that need no cloud account, as .github/workflows/test-pr.yml runs them in its `sdkUnitTests` job.
# The workflow's chaos acceptance job builds Steampipe and installs a plugin into your Steampipe install, so CI runs it.
# CI pins golangci-lint to v2.10.1: another version may report other findings.
.PHONY: test-pr
test-pr:
	golangci-lint run --timeout=15m --config=.golangci.yml
	go clean -testcache
	go test -race -timeout 900s ./...
