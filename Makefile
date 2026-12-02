PY ?= python3
export PYTHONPATH := src:.

.PHONY: test test-offline secrets hooks
test:          ## state machine, adapters, gateway and crash-recovery tests against the fake queue
	$(PY) -m pytest
test-offline:  ## same, with only loopback networking (Linux)
	scripts/offline.sh $(PY) -m pytest
secrets:
	$(PY) scripts/check_secrets.py --tree && $(PY) scripts/check_secrets.py --history
hooks:
	git config core.hooksPath .githooks
