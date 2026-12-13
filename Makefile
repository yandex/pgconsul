.PHONY: clean all baseimage ensure_baseimage

PG_MAJOR=14

PGCONSUL_IMAGE=pgconsul:behave
BASE_IMAGE=pgconsul:base
PROJECT=pgconsul
ZK_VERSION=3.9.7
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

# Heavy and rarely changing image: PostgreSQL, ZooKeeper, jepsen and faultstorm
# dependencies, pgconsul virtualenv, TLS material of the test stand.
baseimage:
	docker build -t $(BASE_IMAGE) -f docker/base/Dockerfile . \
		--build-arg PG_MAJOR=$(PG_MAJOR) \
		--build-arg ZK_VERSION=$(ZK_VERSION) \
		--build-arg FAULTSTORM_REPO=$(FAULTSTORM_REPO) \
		--build-arg FAULTSTORM_COMMIT=$(FAULTSTORM_BASE_COMMIT) \
		--label pgconsul_tests

ensure_baseimage:
	docker image inspect $(BASE_IMAGE) >/dev/null 2>&1 || $(MAKE) baseimage

build: ensure_baseimage
	docker compose -p $(PROJECT) down --remove-orphans
	docker compose -p $(PROJECT) build zookeeper1 zookeeper2 zookeeper3 backup1 woodpecker

up:
	docker compose -p $(PROJECT) up

down:
	docker compose -p $(PROJECT) down --remove-orphans

build_package:
	docker build -f ./docker/dpkg/Dockerfile . --tag pgconsul_package_build:1.0 && docker run -e VERSION=$(BUILD_VERSION) -e BUILD_NUMBER=$(BUILD_NUM) pgconsul_package_build:1.0

build_pgconsul: ensure_baseimage
	rm -rf logs/
	docker build -t $(PGCONSUL_IMAGE) -f docker/pgconsul/Dockerfile . \
		--label pgconsul_tests

jepsen_build: ensure_baseimage
	docker compose -p $(PROJECT) -f jepsen-compose.yml build

jepsen_test:
	docker compose -p $(PROJECT) -f jepsen-compose.yml down --remove-orphans
	docker compose -p $(PROJECT) -f jepsen-compose.yml up -d
	mkdir -p logs
	(sleep 5; docker exec pgconsul_jepsen_1 /root/jepsen/run.sh >logs/jepsen.log 2>&1 && tail -n 4 logs/jepsen.log && ./docker/jepsen/save_logs.sh $(PG_MAJOR)) || (./docker/jepsen/save_logs.sh $(PG_MAJOR) && tail -n 18 logs/jepsen.log && exit 1)
	docker compose -p $(PROJECT) -f jepsen-compose.yml down --rmi all

check_test: build_pgconsul
	PROJECT=$(PROJECT) \
	PGCONSUL_IMAGE=$(PGCONSUL_IMAGE) \
	PG_MAJOR=$(PG_MAJOR) \
	tox -e behave -- $(TEST_ARGS)

check_test_unstoppable: build_pgconsul
	PROJECT=$(PROJECT) \
	PGCONSUL_IMAGE=$(PGCONSUL_IMAGE) \
	PG_MAJOR=$(PG_MAJOR) \
	tox -e behave_unstoppable -- $(TEST_ARGS)

lint:
	tox -e yapf,flake8,pylint,bandit

jepsen: jepsen_build jepsen_test

FAULTSTORM_REPO=git+https://github.com/munakoiso/faultstorm.git
export FAULTSTORM_REPO

FAULTSTORM_SESSIONS ?= 12
FAULTSTORM_SESSION_CYCLES ?= 3
FAULTSTORM_SESSION_READ_DURATION ?= 10

# Base image pin: resolving upstream HEAD here would rebuild the base on every
# commit in faultstorm. Test containers are re-pinned to the actual commit.
FAULTSTORM_BASE_COMMIT ?= main
FAULTSTORM_COMMIT ?= $(shell git ls-remote $(subst git+,,$(FAULTSTORM_REPO)) HEAD | cut -f1)

faultstorm_build: export FAULTSTORM_COMMIT := $(FAULTSTORM_COMMIT)
faultstorm_build: ensure_baseimage
	docker compose -p $(PROJECT) -f faultstorm-compose.yml down --remove-orphans
	docker compose -p $(PROJECT) -f faultstorm-compose.yml build

faultstorm_up: export FAULTSTORM_COMMIT := $(FAULTSTORM_COMMIT)
faultstorm_up: faultstorm_build
	docker compose -p $(PROJECT) down --remove-orphans
	docker network rm $(PROJECT)_net 2>/dev/null || true
	docker compose -p $(PROJECT) -f faultstorm-compose.yml down --remove-orphans
	docker compose -p $(PROJECT) -f faultstorm-compose.yml up -d --remove-orphans

faultstorm_behave:
	mkdir -p logs
	python3 -m pip install --force-reinstall --no-cache-dir --timeout 120 --retries 3 "faultstorm[postgres] @ ${FAULTSTORM_REPO}" behave
	@failed=0; \
	if [ -n "$(FAULTSTORM_FEATURE)" ]; then \
		features="$(FAULTSTORM_FEATURE)"; \
	else \
		features=$$(echo tests/faultstorm/features/*.feature); \
	fi; \
	for feature in $$features; do \
		fname=$$(basename "$$feature" .feature); \
		logfile=$(CURDIR)/logs/faultstorm_$$fname.log; \
		echo "=== Running $$feature ==="; \
		if (cd tests/faultstorm && PYTHONPATH=$(CURDIR)/docker/faultstorm PG_MAJOR=$(PG_MAJOR) \
			python3 -m behave --tags=-@skip $(CURDIR)/$$feature >$$logfile 2>&1); then \
			cat $$logfile; \
		else \
			cat $$logfile; \
			failed=1; \
		fi; \
		./docker/faultstorm/save_logs.sh $(PG_MAJOR); \
		docker cp pgconsul_faultstorm_1:/tmp/faultstorm_ops.log logs/faultstorm/faultstorm_ops.log 2>/dev/null || true; \
		rm -rf logs/behave_$$fname/; \
		mkdir -p logs/behave_$$fname; \
		for node_dir in logs/postgresql1 logs/postgresql2 logs/postgresql3 logs/zookeeper1 logs/zookeeper2 logs/zookeeper3 logs/faultstorm; do \
			if [ -d "$$node_dir" ]; then \
				mv "$$node_dir" logs/behave_$$fname/$$(basename "$$node_dir"); \
			fi; \
		done; \
		if [ "$$fname" = "maintenance_resetup" ]; then \
			echo "=== Recreating faultstorm cluster after $$feature ==="; \
			if ! $(MAKE) faultstorm_up; then \
				failed=1; \
				break; \
			fi; \
		fi; \
	done; \
	exit $$failed

faultstorm_test:
	(docker exec pgconsul_faultstorm_1 python3 /root/main.py --sessions $(FAULTSTORM_SESSIONS) --fault-cycles $(FAULTSTORM_SESSION_CYCLES) --read-duration $(FAULTSTORM_SESSION_READ_DURATION) >logs/faultstorm.log 2>&1 && cat logs/faultstorm.log && ./docker/faultstorm/save_logs.sh ${PG_MAJOR}) || (./docker/faultstorm/save_logs.sh ${PG_MAJOR} && cat logs/faultstorm.log && exit 1)

faultstorm_cleanup:
	docker compose -p $(PROJECT) -f faultstorm-compose.yml down --rmi all

faultstorm: faultstorm_build faultstorm_up faultstorm_behave faultstorm_test faultstorm_cleanup

check: build check_test

check_unstoppable: build check_test_unstoppable

check-world: clean build check_test jepsen faultstorm

mypy:
	tox -e mypy

unit_test:
	pytest tests/unit/test_*.py -v

unit_test_coverage:
	pytest tests/unit/test_*.py --cov=src --cov-report=html --cov-report=term
