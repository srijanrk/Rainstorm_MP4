build:
	go build -o bin/leader ./cmd/leader
	go build -o bin/worker ./cmd/worker
	go build -o bin/rainstorm ./cmd/rainstorm
	go build -o bin/read_file ./cmd/util/read_file.go

operators:
	go build -o bin/operators/identity ./cmd/operators/examples/identity.go
	go build -o bin/operators/pattern_filter ./cmd/operators/examples/pattern_filter.go
	go build -o bin/operators/word_count ./cmd/operators/examples/word_count.go
	go build -o bin/operators/count_by_column ./cmd/operators/examples/count_by_column.go
	go build -o bin/operators/field_extractor ./cmd/operators/examples/field_extractor.go

proto:
	protoc \
	-I api \
	--go_out=internal/pb --go_opt=paths=source_relative \
	--go-grpc_out=internal/pb --go-grpc_opt=paths=source_relative \
	api/*.proto

playbook: build
	ansible-playbook -i inventory.yaml playbook.yaml -u agaddam2

deploy: build 
	ansible-playbook -i inventory.yaml deploy.yaml -u agaddam2
	@echo "Deployment complete!"

restart-leader:
	ansible leader -i inventory.yaml -u agaddam2 -b -m systemd -a "name=rainstorm-leader state=restarted"

restart-workers:
	ansible workers -i inventory.yaml -u agaddam2 -b -m systemd -a "name=rainstorm-worker state=restarted"

.PHONY: build operators proto playbook deploy
