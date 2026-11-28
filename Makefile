.PHONY: up down test smoke demo chaos

up:
	@ray status > /dev/null 2>&1 || ray start --head --disable-usage-stats
	python3 -m runtime.bootstrap

down:
	python3 -c "from runtime.bootstrap import stop_platform; stop_platform()"
	ray stop

test:
	pytest

smoke:
	PYTHONPATH=. python3 scripts/smoke.py

demo:
	@echo "Demo pendiente de fases posteriores."

chaos:
	@echo "Chaos tests pendientes de fases posteriores."
