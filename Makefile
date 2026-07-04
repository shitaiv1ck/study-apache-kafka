broker:
	@docker compose up -d broker

broker-stop:
	@docker compose down broker

kafka-ui:
	@docker compose up -d kafka-ui

kafka-ui-stop:
	@docker compose down kafka-ui

