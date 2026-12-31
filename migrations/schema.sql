CREATE TABLE saga_state (
	id UUID NOT NULL, 
	saga_type TEXT NOT NULL, 
	current_step SMALLINT NOT NULL, 
	status TEXT NOT NULL, 
	payload JSONB NOT NULL, 
	context JSONB NOT NULL, 
	last_error TEXT, 
	step_deadline TIMESTAMP WITH TIME ZONE, 
	created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	PRIMARY KEY (id), 
	CONSTRAINT chk_saga_status CHECK (status IN ('running', 'completed', 'compensating', 'failed', 'compensation_failed'))
);
CREATE INDEX idx_saga_active ON saga_state (updated_at) WHERE status IN ('running', 'compensating');
CREATE INDEX idx_saga_timeout ON saga_state (step_deadline) WHERE status IN ('running', 'compensating') AND step_deadline IS NOT NULL;
COMMENT ON COLUMN saga_state.id IS 'Saga instance identifier. UUID (not BIGSERIAL) because sagas are initiated by multiple distributed services — no central sequence generator needed. Self-generated per-process.';
COMMENT ON COLUMN saga_state.saga_type IS 'Identifies the Saga subclass that defines the steps for this instance, e.g. ''order_creation''. The orchestrator uses this to look up the correct Saga definition at runtime when resuming after a restart.';
COMMENT ON COLUMN saga_state.current_step IS 'Zero-indexed pointer to the step currently awaiting a response. Advanced atomically with the outbox event that dispatches the next step command, via outbox_transaction(). During compensation, this pointer moves backward through completed steps.';
COMMENT ON COLUMN saga_state.status IS 'State machine label. TEXT + CHECK (not ENUM) to allow lock-free schema evolution when adding new statuses via NOT VALID + VALIDATE. Values: running | completed | compensating | failed | compensation_failed.';
COMMENT ON COLUMN saga_state.payload IS 'Immutable initial input to the saga. Set at creation, never modified. E.g. {"order_id": "...", "amount": 99.90}. Kept separate from context to preserve the distinction between "what was requested" and "what happened".';
COMMENT ON COLUMN saga_state.context IS 'Mutable step-output accumulator. Each successful step appends its result here for consumption by later steps. E.g. {"payment_ref": "ch_123", "reservation_id": "inv_456"}. Updated atomically within the same outbox_transaction as the next-step command dispatch.';
COMMENT ON COLUMN saga_state.last_error IS 'Truncated representation of the last failure. Truncated to 2000 characters in application code. Provides a quick overview without requiring a join to saga_step_log.';
COMMENT ON COLUMN saga_state.step_deadline IS 'Absolute deadline for the current step. Set to now() + step.timeout_seconds when a command is dispatched. Cleared (set NULL) when the step completes (success or failure). Queried by the timeout_checker worker via idx_saga_timeout.';
COMMENT ON COLUMN saga_state.created_at IS 'When this saga instance was created. Immutable.';
COMMENT ON COLUMN saga_state.updated_at IS 'Last state transition timestamp. Updated on every ORM UPDATE via SQLAlchemy onupdate. Used by idx_saga_active (crash recovery) and for detecting stale sagas (updated_at not advancing despite status=running may indicate a stuck orchestrator).';
CREATE TABLE saga_step_log (
	id BIGSERIAL NOT NULL, 
	saga_id UUID NOT NULL, 
	step_index SMALLINT NOT NULL, 
	step_name TEXT NOT NULL, 
	direction TEXT NOT NULL, 
	attempt SMALLINT DEFAULT 0 NOT NULL, 
	outcome TEXT NOT NULL, 
	error TEXT, 
	event_id UUID NOT NULL, 
	started_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL, 
	finished_at TIMESTAMP WITH TIME ZONE, 
	PRIMARY KEY (id), 
	CONSTRAINT chk_step_direction CHECK (direction IN ('forward', 'compensate')), 
	CONSTRAINT chk_step_outcome CHECK (outcome IN ('pending', 'success', 'failure', 'timeout')), 
	CONSTRAINT uq_step_log_attempt UNIQUE (saga_id, step_index, direction, attempt), 
	FOREIGN KEY(saga_id) REFERENCES saga_state (id) ON DELETE CASCADE
);
COMMENT ON COLUMN saga_step_log.id IS 'Sequential PK. BIGSERIAL provides strict insertion order — ORDER BY id is equivalent to chronological order for this table.';
COMMENT ON COLUMN saga_step_log.saga_id IS 'References the parent saga. Cascades delete for cleanup.';
COMMENT ON COLUMN saga_step_log.step_index IS 'Zero-indexed position of the step in the saga''s step list.';
COMMENT ON COLUMN saga_step_log.step_name IS 'Human-readable step name from the Saga definition (e.g. ''reserve_payment'', ''reserve_inventory''). Denormalized here so the log is self-contained without joining the Saga definition.';
COMMENT ON COLUMN saga_step_log.direction IS '''forward'' for the normal action, ''compensate'' for the rollback.';
COMMENT ON COLUMN saga_step_log.attempt IS '0 for the normal execution; incremented each time an operator retries a failed compensation (SagaOrchestrator.retry_compensation). Earlier attempts are kept, so the log shows every failure.';
COMMENT ON COLUMN saga_step_log.outcome IS '''pending'' while awaiting a response, then ''success'' | ''failure'' | ''timeout''.';
COMMENT ON COLUMN saga_step_log.error IS 'Error detail for failure/timeout outcomes. NULL on success.';
COMMENT ON COLUMN saga_step_log.event_id IS 'The outbox event_id used to dispatch this step''s command. Deterministic UUID v5 derived from (saga_id, step_index, direction). Stored here for traceability: correlates this log entry with the outbox_events row and the NATS message that was delivered.';
COMMENT ON COLUMN saga_step_log.started_at IS 'When the step command was dispatched (outbox event committed).';
COMMENT ON COLUMN saga_step_log.finished_at IS 'When the response was received and processed (success, failure, or timeout detection). NULL if the step is still awaiting a response. step_duration = finished_at - started_at.';
