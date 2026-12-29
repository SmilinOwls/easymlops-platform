# Declare all phony targets
.PHONY: up-network up-kafka up-data-lake up-dwh up-ray-cluster up-model-registry up-online-store up-serving up-nginx down-network down-kafka down-data-lake down-dwh down-online-store down-ray-cluster down-model-registry down-serving down-nginx restart-kafka restart-data-lake restart-dwh restart-online-store restart-ray-cluster restart-model-registry restart-serving restart-nginx logs-kafka logs-data-lake logs-dwh logs-online-store logs-ray-cluster logs-model-registry logs-serving logs-nginx clean view-topics view-schemas view-consumer-groups start-feature-service producer schema_validation alert_invalid_events help

# Configuration
KAFKA_COMPOSE_FILE := docker-compose.kafka.yaml
DATA_LAKE_COMPOSE_FILE := docker-compose.data-lake.yaml
DWH_COMPOSE_FILE := docker-compose.dwh.yaml
ONLINE_STORE_COMPOSE_FILE := docker-compose.online-store.yaml
RAY_COMPOSE_FILE := docker-compose.ray.yaml
MODEL_REGISTRY_COMPOSE_FILE := docker-compose.model-registry.yaml
SERVING_COMPOSE_FILE := docker-compose.serving.yaml
NGINX_COMPOSE_FILE := docker-compose.nginx.yaml
PYTHON := python3

up-network:
	docker network create easymlops_network

# ------------------------------------------ Data and Training Pipeline Commands ------------------------------------------
up-kafka:
	docker compose -f $(KAFKA_COMPOSE_FILE) up -d --build

up-data-lake:
	docker compose -f $(DATA_LAKE_COMPOSE_FILE) up -d --build

up-dwh:
	docker compose -f $(DWH_COMPOSE_FILE) up -d --build

up-ray-cluster:
	docker compose -f $(RAY_COMPOSE_FILE) up -d --build

up-model-registry:
	docker compose -f $(MODEL_REGISTRY_COMPOSE_FILE) up -d --build

# ------------------------------------------ Serving Pipeline Commands ------------------------------------------
up-online-store:
	docker compose -f $(ONLINE_STORE_COMPOSE_FILE) up -d --build

up-serving:
	docker compose -f $(SERVING_COMPOSE_FILE) up -d --build

up-nginx:
	docker compose -f $(NGINX_COMPOSE_FILE) up -d --build

# ------------------------------------------ Down Commands ------------------------------------------
down-network:
	docker network rm easymlops_network

down-kafka:
	docker compose -f $(KAFKA_COMPOSE_FILE) down

down-data-lake:
	docker compose -f $(DATA_LAKE_COMPOSE_FILE) down

down-dwh:
	docker compose -f $(DWH_COMPOSE_FILE) down

down-online-store:
	docker compose -f $(ONLINE_STORE_COMPOSE_FILE) down

down-ray-cluster:
	docker compose -f $(RAY_COMPOSE_FILE) down -v

down-model-registry:
	docker compose -f $(MODEL_REGISTRY_COMPOSE_FILE) down -v

down-serving:
	docker compose -f $(SERVING_COMPOSE_FILE) down

down-nginx:
	docker compose -f $(NGINX_COMPOSE_FILE) down -v

# ------------------------------------------ Restart Commands ------------------------------------------
restart-kafka: down-kafka up-kafka
restart-data-lake: down-data-lake up-data-lake
restart-dwh: down-dwh up-dwh
restart-online-store: down-online-store up-online-store
restart-ray-cluster: down-ray-cluster up-ray-cluster
restart-model-registry: down-model-registry up-model-registry
restart-serving: down-serving up-serving
restart-nginx: down-nginx up-nginx
# ------------------------------------------ Logs Commands ------------------------------------------
logs-kafka:
	docker compose -f $(KAFKA_COMPOSE_FILE) logs -f

logs-data-lake:
	docker compose -f $(DATA_LAKE_COMPOSE_FILE) logs -f

logs-dwh:
	docker compose -f $(DWH_COMPOSE_FILE) logs -f

logs-online-store:
	docker compose -f $(ONLINE_STORE_COMPOSE_FILE) logs -f

logs-ray-cluster:
	docker compose -f $(RAY_COMPOSE_FILE) logs -f

logs-model-registry:
	docker compose -f $(MODEL_REGISTRY_COMPOSE_FILE) logs -f

logs-serving:
	docker compose -f $(SERVING_COMPOSE_FILE) logs -f

logs-nginx:
	docker compose -f $(NGINX_COMPOSE_FILE) logs -f

# ------------------------------------------ Clean Commands ------------------------------------------
clean:
	docker compose -f $(KAFKA_COMPOSE_FILE) down -v
	docker compose -f $(DATA_LAKE_COMPOSE_FILE) down -v
	docker compose -f $(DWH_COMPOSE_FILE) down -v
	docker compose -f $(ONLINE_STORE_COMPOSE_FILE) down -v
	docker compose -f $(RAY_COMPOSE_FILE) down -v
	docker compose -f $(MODEL_REGISTRY_COMPOSE_FILE) down -v
	docker compose -f $(SERVING_COMPOSE_FILE) down -v
	docker compose -f $(NGINX_COMPOSE_FILE) down -v
	docker system prune -f

# ------------------------------------------ Utility Commands ------------------------------------------

# Kafka Commands
view-topics:
	docker compose -f $(KAFKA_COMPOSE_FILE) exec -it broker kafka-topics --list --bootstrap-server broker:9092

view-schemas:
	docker compose -f $(KAFKA_COMPOSE_FILE) exec -it schema-registry curl -X GET "http://localhost:8081/subjects"

view-consumer-groups:
	docker compose -f $(KAFKA_COMPOSE_FILE) exec -it broker kafka-consumer-groups --bootstrap-server broker:9092 --list

# ------------------------------------------ Feature Store Commands ------------------------------------------
start-feature-service:
	cd src/feature_stores && . .venv/bin/activate && uvicorn api:app --host 0.0.0.0 --port 8001 --reload

# ------------------------------------------ Streaming Commands ------------------------------------------
producer:
	uv run $(PYTHON) src/producer/produce.py -b=localhost:9092 -s=http://localhost:8081

schema_validation:
	uv run $(PYTHON) -m src.streaming.main schema_validation

alert_invalid_events:
	uv run $(PYTHON) -m src.streaming.main alert_invalid_events

# ------------------------------------------ Help Command ------------------------------------------
help:
	@echo "Available commands:"
	@echo "  make producer         - Run Kafka producer test"
	@echo "  make up-<service>    - Start specific service"
	@echo "  make down-<service>  - Stop specific service"
	@echo "  make clean           - Remove all containers and volumes"
	@echo "  make logs-<service>  - View logs for specific service"
	@echo "  make view-<service>  - View specific service"
