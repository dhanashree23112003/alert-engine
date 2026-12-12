.PHONY: run check

run:
	set -a; [ ! -f .env ] || . ./.env; set +a; go run . serve

check:
	test -z "$$(gofmt -l .)"
	go vet ./...
	go test -race ./...
