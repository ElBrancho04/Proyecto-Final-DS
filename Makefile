export RAY_DEDUP_LOGS = 0

.PHONY: up down test smoke demo chaos

up:
	@ray status > /dev/null 2>&1 || ray start --head --disable-usage-stats
	python3 -m runtime.bootstrap

down:
	python3 -c "from runtime.bootstrap import stop_platform; stop_platform()"
	ray stop

test:
	@ray status > /dev/null 2>&1 || ray start --head --disable-usage-stats
	pytest

smoke:
	PYTHONPATH=. python3 scripts/smoke.py

demo:
	PYTHONPATH=. python3 scripts/demo.py

chaos:
	PYTHONPATH=. python3 scripts/chaos.py