.PHONY: build test clean

build:
	go build -o bin/mcs-controller ./cmd/mcs-controller/

test:
	go test ./...

clean:
	rm -rf bin/
