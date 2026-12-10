-- +goose Up
-- +goose StatementBegin
GRANT UPDATE ON outbox TO crm_webhook;
GRANT UPDATE ON outbox TO crm_api;
GRANT UPDATE ON outbox TO crm_mcp;
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
REVOKE UPDATE ON outbox FROM crm_webhook;
REVOKE UPDATE ON outbox FROM crm_api;
REVOKE UPDATE ON outbox FROM crm_mcp;
-- +goose StatementEnd
