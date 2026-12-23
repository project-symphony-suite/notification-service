DBMATE ?= dbmate
NOTIFICATION_DATABASE_URL ?= postgres://notification:notification_local_only@127.0.0.1:5432/notification?sslmode=disable
export DATABASE_URL := $(NOTIFICATION_DATABASE_URL)
.PHONY: migrate migrate-status migrate-new
migrate:
	$(DBMATE) --migrations-dir db/migrations --no-dump-schema migrate
migrate-status:
	$(DBMATE) --migrations-dir db/migrations --no-dump-schema status
migrate-new:
	@test -n "$(name)" || { echo 'usage: make migrate-new name=add_example'; exit 2; }
	$(DBMATE) --migrations-dir db/migrations new $(name)
