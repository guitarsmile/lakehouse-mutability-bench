.NOTPARALLEL:
.PHONY: init-env build up down netem-on netem-off netem-status pg-netem-on pg-netem-off \
        dryrun test-v13-gates ensure-base-32m occupancy-sweep test-sweep \
        init-parity-32m cell5-100m cell6-sensitivity cell7-tstar cell8-replicates reproduce

init-env:
	@mkdir -p data/rustfs data/postgres results/proxy-logs
	@if [ ! -f .env ]; then \
		umask 077; \
		printf 'S3_ACCESS_KEY=bench_s3_admin\nS3_SECRET_KEY=%s\nPOSTGRES_USER=bench_admin\nPOSTGRES_PASSWORD=%s\nPOSTGRES_DB=ducklake_catalog\n' \
			"$$(openssl rand -hex 20)" "$$(openssl rand -hex 20)" > .env; \
		echo ".env gerado localmente (modo 0600)"; \
	fi

build: init-env
	docker compose build

up: init-env
	docker compose up -d --wait

down:
	docker compose down

netem-on:
	docker compose exec -T s3-proxy /usr/local/bin/netem.sh on 25ms

netem-off:
	docker compose exec -T s3-proxy /usr/local/bin/netem.sh off

netem-status:
	docker compose exec -T s3-proxy /usr/local/bin/netem.sh status

pg-netem-on:
	docker compose exec -T postgres /usr/local/bin/netem-pg.sh on 5ms

pg-netem-off:
	docker compose exec -T postgres /usr/local/bin/netem-pg.sh off

# Gates v1.3: ambos os dry-runs sob o mesmo code_sha256 e imagens ativas
dryrun: up
	python3 bench/orchestrate.py --cell v13_dryrun_uniform_0ms
	python3 bench/orchestrate.py --cell v13_dryrun_lomax_25ms

ensure-base-32m: up
	docker compose exec -T s3-proxy /usr/local/bin/netem.sh off
	docker compose exec -T postgres /usr/local/bin/netem-pg.sh off
	docker compose exec -T duckdb python3 /workspace/bench/generate_dataset.py --scale full32m --dist uniform --skip-base-if-exists

occupancy-sweep: ensure-base-32m
	python3 -c "import json; from pathlib import Path; from bench.provenance import inspect_running_container_images; Path('results/sweep_running_images.json').write_text(json.dumps(inspect_running_container_images(), indent=2))"
	docker compose exec -T s3-proxy /usr/local/bin/netem.sh off
	docker compose exec -T postgres /usr/local/bin/netem-pg.sh off
	docker compose exec -T spark /opt/spark/bin/spark-submit --driver-memory 4g --conf spark.driver.extraJavaOptions=-XX:+UseG1GC /workspace/bench/occupancy_sweep.py --provenance-json /results/sweep_running_images.json

test-sweep:
	docker compose exec -T -e BENCH_SWEEP_PATH=/results/occupancy_sweep_32m_v13.json duckdb pytest -v /workspace/tests/test_v13_contract.py

test-v13-gates:
	docker compose exec -T -e BENCH_RUN_ID=v13_dryrun_uniform_0ms duckdb pytest -v /workspace/tests/test_v13_contract.py
	docker compose exec -T -e BENCH_RUN_ID=v13_dryrun_lomax_25ms duckdb pytest -v /workspace/tests/test_v13_contract.py
	docker compose exec -T -e BENCH_SWEEP_PATH=/results/occupancy_sweep_32m_v13.json -e BENCH_VERIFY_GATE_SET=1 duckdb pytest -v /workspace/tests/test_v13_contract.py

# Gate discriminante cp=0 de 32M (500k linhas/arquivo) nos 7 alvos ANTES dos 100 commits
init-parity-32m: ensure-base-32m
	python3 bench/orchestrate.py --cell v13_full32m_init_parity
	docker compose exec -T -e BENCH_RUN_ID=v13_full32m_init_parity duckdb pytest -v /workspace/tests/test_v13_contract.py
	docker compose exec -T duckdb python3 /workspace/bench/cleanup_run.py --prefixes runs/v13_full32m_init_parity/ runs_iceberg/v13_full32m_init_parity/ runs_iceberg_s3a/v13_full32m_init_parity/ --pg-db-prefixes dl_v13_full32m_init_parity --iceberg-namespaces v13_full32m_init_parity

# Células 1–4 com validação pytest e limpeza segura de storage entre células (preserva disco de 60 GiB)
reproduce: build up dryrun occupancy-sweep test-v13-gates init-parity-32m
	@for cell in v13_full32m_uniform_0ms v13_full32m_lomax_0ms v13_full32m_lomax_25ms v13_full32m_uniform_25ms; do \
		python3 bench/orchestrate.py --cell $$cell --resume && \
		docker compose exec -T -e BENCH_RUN_ID=$$cell duckdb pytest -v /workspace/tests/test_v13_contract.py && \
		docker compose exec -T duckdb python3 /workspace/bench/cleanup_run.py --prefixes runs/$$cell/ runs_iceberg/$$cell/ runs_iceberg_s3a/$$cell/ --pg-db-prefixes dl_$$cell --iceberg-namespaces $$cell || exit 1; \
	done

cell5-100m: up
	python3 bench/orchestrate.py --cell v13_scale100m_uniform_25ms --resume
	docker compose exec -T -e BENCH_RUN_ID=v13_scale100m_uniform_25ms duckdb pytest -v /workspace/tests/test_v13_contract.py
	docker compose exec -T duckdb python3 /workspace/bench/cleanup_run.py --prefixes runs/v13_scale100m_uniform_25ms/ runs_iceberg/v13_scale100m_uniform_25ms/ runs_iceberg_s3a/v13_scale100m_uniform_25ms/ --pg-db-prefixes dl_v13_scale100m_uniform_25ms --iceberg-namespaces v13_scale100m_uniform_25ms

cell6-sensitivity: up
	@for cell in v13_sens_s3_off_pg_off v13_sens_s3_15ms_pg_off v13_sens_s3_30ms_pg_off v13_sens_s3_off_pg_5ms v13_sens_s3_15ms_pg_5ms v13_sens_s3_30ms_pg_5ms; do \
		python3 bench/orchestrate.py --cell $$cell --resume && \
		docker compose exec -T -e BENCH_RUN_ID=$$cell duckdb pytest -v /workspace/tests/test_v13_contract.py && \
		docker compose exec -T duckdb python3 /workspace/bench/cleanup_run.py --prefixes runs/$$cell/ runs_iceberg/$$cell/ runs_iceberg_s3a/$$cell/ --pg-db-prefixes dl_$$cell --iceberg-namespaces $$cell || exit 1; \
	done
	python3 bench/analyze_experiments.py --mode sensitivity --results-dir results --out results/v13_cell6_sensitivity_summary.json

cell7-tstar: ensure-base-32m
	python3 bench/compaction_tstar.py --scale full32m --dist lomax_recency --netem 25ms --horizons 10,25,50,100
	python3 bench/compaction_tstar.py --scale full32m --dist uniform --netem 25ms --horizons 10,25,50,100

cell8-replicates: up
	@for cell in v13_rep1_dryrun_lomax_25ms v13_rep2_dryrun_lomax_25ms v13_rep3_dryrun_lomax_25ms; do \
		docker compose restart rustfs s3-proxy postgres && \
		python3 bench/orchestrate.py --cell $$cell && \
		docker compose exec -T -e BENCH_RUN_ID=$$cell duckdb pytest -v /workspace/tests/test_v13_contract.py && \
		docker compose exec -T duckdb python3 /workspace/bench/cleanup_run.py --prefixes runs/$$cell/ runs_iceberg/$$cell/ runs_iceberg_s3a/$$cell/ --pg-db-prefixes dl_$$cell --iceberg-namespaces $$cell || exit 1; \
	done
	python3 bench/analyze_experiments.py --mode replicates --results-dir results --out results/v13_cell8_replicates_summary.json
