.PHONY: run test bench docker

run:        ## start server with AOF persistence
	PYTHONPATH=src python3 -m mini_redis --appendonly yes

test:       ## run the test suite
	PYTHONPATH=src python3 -m unittest discover -s tests -v

bench:      ## benchmark a running server
	PYTHONPATH=src python3 tools/benchmark.py -n 50000 -c 20

docker:     ## build and run with Docker Compose
	docker compose up --build
