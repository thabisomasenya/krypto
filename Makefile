.DEFAULT_GOAL := help
COMPOSE ?= docker compose

help:  ## Show this help
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-10s %s\n", $$1, $$2}'

up:  ## Build and start the stack with live Binance + CoinGecko data
	$(COMPOSE) up -d --build

demo:  ## Start with synthetic prices (no internet needed, frequent anomalies)
	SOURCES=synthetic SYNTHETIC_SPIKE_PROBABILITY=0.005 $(COMPOSE) up -d --build

down:  ## Stop the stack (keeps data)
	$(COMPOSE) down

clean:  ## Stop the stack and delete all data, offsets and checkpoints
	$(COMPOSE) down -v

logs:  ## Follow producer and Spark logs
	$(COMPOSE) logs -f producer spark

psql:  ## Open a psql shell on the pipeline database
	$(COMPOSE) exec postgres psql -U crypto -d crypto

topic:  ## Tail raw messages on the Kafka topic
	$(COMPOSE) exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
	  --bootstrap-server localhost:9092 --topic crypto-prices --property print.key=true

install:  ## Install dev dependencies into the current Python environment
	pip install -r requirements-dev.txt

test:  ## Run unit tests
	pytest -q

lint:  ## Lint and check formatting
	ruff check . && ruff format --check .

.PHONY: help up demo down clean logs psql topic install test lint
