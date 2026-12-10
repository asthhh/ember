.PHONY: build run test bench clean

build:
	go build -o bin/ember ./cmd/ember

run:
	go run ./cmd/ember

test:
	go vet ./...
	go test -race -count=1 ./...

# Start the server first (make run), then in another terminal: make bench
bench:
	redis-benchmark -p 6380 -t set,get,incr,lpush,rpush,lpop,rpop,sadd,hset,spop -n 100000 -q
	redis-benchmark -p 6380 -t set,get -n 200000 -P 16 -q

clean:
	rm -rf bin appendonly.aof
