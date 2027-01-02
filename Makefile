.PHONY: clean all ensure_images

PG_MAJOR=14
ZK_VERSION=3.9.7
FAULTSTORM_COMMIT=main

BASE_IMAGE=pgconsul:base
PGCONSUL_IMAGE=pgconsul:pgconsul
ZOOKEEPER_IMAGE=pgconsul:zookeeper
BACKUP_IMAGE=pgconsul:backup
WOODPECKER_IMAGE=pgconsul:woodpecker
JEPSEN_IMAGE=pgconsul:jepsen
FAULTSTORM_IMAGE=pgconsul:faultstorm

PROJECT=pgconsul
INSTALL_DIR=$(DESTDIR)/opt/yandex/pgconsul

clean_report:
	rm -rf htmlcov

clean: clean_report
	rm -rf ../yamail-pgconsul_*.build ../yamail-pgconsul_*.changes ../yamail-pgconsul_*.deb
	mv --force static/pgconsul.sudoers.d.orig static/pgconsul.sudoers.d 2>/dev/null || true
	mv --force static/pgconsul.init.d.orig static/pgconsul.init.d 2>/dev/null || true
	rm -rf .tox __pycache__ pgconsul.egg-info .mypy_cache
	rm -rf junit_report

install: install_dep install_pgconsul

install_dep:
	echo "Installing into $(INSTALL_DIR)"
	# Create installation directories
	mkdir -p $(DESTDIR)/opt/yandex
	mkdir -p $(DESTDIR)/usr/local/bin
	# Make venv
	python3 -m venv $(INSTALL_DIR)
	echo `git rev-list HEAD --count`-`git rev-parse --short HEAD` > $(INSTALL_DIR)/package.release
	# Install dependencies and pgconsul as python packages in venv
	$(INSTALL_DIR)/bin/pip install wheel
	$(INSTALL_DIR)/bin/pip install --pre -r requirements.txt

install_pgconsul:
	$(INSTALL_DIR)/bin/python -m pip install --pre .
	# Deliver pgconsul static files
	make -C static install
	# Fix "ValueError: bad marshal data (unknown type code)"
	find $(INSTALL_DIR) -name __pycache__ -type d -exec rm -rf {} +
	# Make symlinks in /usr/local/bin
	ln -sf /opt/yandex/pgconsul/bin/pgconsul $(DESTDIR)/usr/local/bin
	ln -sf /opt/yandex/pgconsul/bin/pgconsul-util $(DESTDIR)/usr/local/bin
	# Replace redundant paths with actual ones
	# E.g. /tmp/build/opt/yandex/pgconsul -> /opt/yandex/pgconsul
	test -n '$(DESTDIR)' \
               && grep -l -r -F '$(INSTALL_DIR)' $(INSTALL_DIR) \
               | xargs sed -i -e 's|$(INSTALL_DIR)|/opt/yandex/pgconsul|' \
               || true

# ---------------------------------------------------------------------------
# Docker images
# ---------------------------------------------------------------------------
build_images:
	docker build -t $(BASE_IMAGE) -f docker/base/Dockerfile . \
		--build-arg PG_MAJOR=$(PG_MAJOR) \
		--build-arg ZK_VERSION=$(ZK_VERSION) \
		--build-arg FAULTSTORM_COMMIT=$(FAULTSTORM_COMMIT) \
		--label pgconsul_tests
	docker build -t $(PGCONSUL_IMAGE) -f docker/pgconsul/Dockerfile .
	docker build -t $(ZOOKEEPER_IMAGE) -f docker/zookeeper/Dockerfile .
	docker build -t $(BACKUP_IMAGE) -f docker/backup/Dockerfile .
	docker build -t $(WOODPECKER_IMAGE) -f docker/woodpecker/Dockerfile .
	docker build -t $(JEPSEN_IMAGE) -f docker/jepsen/Dockerfile .
	docker build -t $(FAULTSTORM_IMAGE) -f docker/faultstorm/Dockerfile .

ensure_images:
	@missing=0; \
	for image in $(BASE_IMAGE) $(PGCONSUL_IMAGE) $(ZOOKEEPER_IMAGE) $(BACKUP_IMAGE) $(WOODPECKER_IMAGE) $(JEPSEN_IMAGE) $(FAULTSTORM_IMAGE); do \
		if ! docker image inspect "$$image" >/dev/null 2>&1; then \
			echo "Image $$image is missing"; \
			missing=1; \
		fi; \
	done; \
	if [ "$$missing" -eq 1 ]; then \
		$(MAKE) build_images; \
	fi

build_package:
	docker build -f ./docker/dpkg/Dockerfile . --tag pgconsul_package_build:1.0 && \
	docker run -e VERSION=$(BUILD_VERSION) -e BUILD_NUMBER=$(BUILD_NUM) pgconsul_package_build:1.0

up:
	docker compose -p $(PROJECT) up

down:
	docker compose -p $(PROJECT) down

jepsen_up:
	mkdir -p logs
	docker compose -p $(PROJECT) -f jepsen-compose.yml down --remove-orphans
	docker compose -p $(PROJECT) -f jepsen-compose.yml up -d --remove-orphans
	sleep 2

jepsen_test:
	docker exec pgconsul_jepsen_1 /root/jepsen/run.sh >logs/jepsen.log 2>&1 && \
	(tail -n 4 logs/jepsen.log && ./docker/jepsen/save_logs.sh) || \
	(tail -n 18 logs/jepsen.log && ./docker/jepsen/save_logs.sh && exit 1)  

jepsen_down:
	docker compose -p $(PROJECT) -f jepsen-compose.yml down --remove-orphans

jepsen: ensure_images jepsen_up jepsen_test jepsen_down

check_test:
	PROJECT=$(PROJECT) \
	PGCONSUL_IMAGE=$(PGCONSUL_IMAGE) \
	PG_MAJOR=$(PG_MAJOR) \
	tox -e behave -- $(TEST_ARGS)

check_test_unstoppable: ensure_images
	PROJECT=$(PROJECT) \
	PGCONSUL_IMAGE=$(PGCONSUL_IMAGE) \
	PG_MAJOR=$(PG_MAJOR) \
	tox -e behave_unstoppable -- $(TEST_ARGS)

lint:
	tox -e yapf,flake8,pylint,bandit

faultstorm_up:
	mkdir -p logs
	docker compose -p $(PROJECT) -f faultstorm-compose.yml down --remove-orphans
	docker compose -p $(PROJECT) -f faultstorm-compose.yml up -d --remove-orphans
	sleep 2

faultstorm_behave:
	true
# 	TODO: rework
#	mkdir -p logs
#	python3 -m pip install --force-reinstall --no-cache-dir --timeout 120 --retries 3 "faultstorm[postgres] @ ${FAULTSTORM_REPO}" behave
#	@failed=0; \
#	if [ -n "$(FAULTSTORM_FEATURE)" ]; then \
#		features="$(FAULTSTORM_FEATURE)"; \
#	else \
#		features=$$(echo tests/faultstorm/features/*.feature); \
#	fi; \
#	for feature in $$features; do \
#		fname=$$(basename "$$feature" .feature); \
#		logfile=$(CURDIR)/logs/faultstorm_$$fname.log; \
#		echo "=== Running $$feature ==="; \
#		if (cd tests/faultstorm && PYTHONPATH=$(CURDIR)/docker/faultstorm PG_MAJOR=$(PG_MAJOR) \
#			python3 -m behave --tags=-@skip $(CURDIR)/$$feature >$$logfile 2>&1); then \
#			cat $$logfile; \
#		else \
#			cat $$logfile; \
#			failed=1; \
#		fi; \
#		./docker/faultstorm/save_logs.sh; \
#		docker cp pgconsul_faultstorm_1:/tmp/faultstorm_ops.log logs/faultstorm/faultstorm_ops.log 2>/dev/null || true; \
#		rm -rf logs/behave_$$fname/; \
#		mkdir -p logs/behave_$$fname; \
#		for node_dir in logs/postgresql1 logs/postgresql2 logs/postgresql3 logs/zookeeper1 logs/zookeeper2 logs/zookeeper3 logs/faultstorm; do \
#			if [ -d "$$node_dir" ]; then \
#				mv "$$node_dir" logs/behave_$$fname/$$(basename "$$node_dir"); \
#			fi; \
#		done; \
#		if [ "$$fname" = "maintenance_resetup" ]; then \
#			echo "=== Recreating faultstorm cluster after $$feature ==="; \
#			if ! $(MAKE) faultstorm_up; then \
#				failed=1; \
#				break; \
#			fi; \
#		fi; \
#	done; \
#	exit $$failed

FAULTSTORM_SESSIONS ?= 12
FAULTSTORM_SESSION_CYCLES ?= 3
FAULTSTORM_SESSION_READ_DURATION ?= 10

faultstorm_test:
	docker exec pgconsul_faultstorm_1 python3 /root/main.py \
		--sessions $(FAULTSTORM_SESSIONS) \
		--fault-cycles $(FAULTSTORM_SESSION_CYCLES) \
		--read-duration $(FAULTSTORM_SESSION_READ_DURATION) >logs/faultstorm.log 2>&1 && \
	(cat logs/faultstorm.log && ./docker/faultstorm/save_logs.sh) || \
	(cat logs/faultstorm.log && ./docker/faultstorm/save_logs.sh && exit 1)

faultstorm_cleanup:
	docker compose -p $(PROJECT) -f faultstorm-compose.yml down

faultstorm: ensure_images faultstorm_up faultstorm_behave faultstorm_test faultstorm_cleanup

check: ensure_images check_test

check_unstoppable: build_images check_test_unstoppable

check-world: clean build_images check_test jepsen faultstorm

mypy:
	tox -e mypy

unit_test:
	pytest tests/unit/test_*.py -v

unit_test_coverage:
	pytest tests/unit/test_*.py --cov=src --cov-report=html --cov-report=term
