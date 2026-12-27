EXEC = docker compose exec dagster
ASSETS = $(EXEC) dagster asset materialize -m media_pipeline.definitions
YESTERDAY = $(shell date -u -v-1d +%F 2>/dev/null || date -u -d yesterday +%F)
START ?= 2016-01-01
END ?= $(YESTERDAY)
FILER ?= http://localhost:8889

.PHONY: up backfill neon upload files query test logs down

up:        ## Build and start SeaweedFS and Dagster (http://localhost:3000)
	docker compose up -d --build --wait

backfill:  ## Flow 1, START to END inclusive (default: 2016-01-01 to yesterday). Safe to repeat
	$(ASSETS) --select 'group:"neon_to_duckdb"' --partition-range "$(START)...$(END)"

neon:      ## Flow 1 for the previous UTC day, as the schedule does
	$(ASSETS) --select 'group:"neon_to_duckdb"' --partition "$(YESTERDAY)"

upload:    ## Put the sample CSV files in SeaweedFS. The sensor then starts flow 2
	@for f in data/ads/*.csv; do curl -fsS -o /dev/null -F "file=@$$f" $(FILER)/buckets/media-lake/ads/ && echo "uploaded $$f"; done

files:     ## Flow 2 now, without waiting for the sensor
	$(ASSETS) --select 'group:"seaweedfs_to_duckdb"'

query:     ## make query Q="select * from gold.agg_channel_monthly"
	@$(EXEC) python -c "import duckdb, os, sys; duckdb.connect(os.environ['WAREHOUSE_PATH'], read_only=True).sql(sys.argv[1]).show(max_width=200)" "$(Q)"

test:      ## Unit tests. They need neither Neon nor SeaweedFS data
	docker compose run --rm --no-deps dagster pytest -q -p no:cacheprovider

logs:      ## Follow the Dagster log
	docker compose logs -f dagster

down:      ## Stop containers, keep the data
	docker compose down
