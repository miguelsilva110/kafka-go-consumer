.PHONY: ci
ci: tidy test-all
	@echo "✓ CI pipeline completed"

.PHONY: test-all
test-all: test-unit test-integration

.PHONY: test-unit
test-unit:
	@echo "→ Running unit tests..."
	@go test ./...
	@echo "✓ unit tests passed"

.PHONY: test-integration
test-integration:
	@echo "→ Running integration tests..."
	@go test -tags=integration -count=1 ./...
	@echo "✓ Integration tests passed"

.PHONY: tidy
tidy:
	@echo "→ Tidying dependencies..."
	@go mod tidy
	@go fmt ./...
	@echo "✓ Dependencies tidied"
