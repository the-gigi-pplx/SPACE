-- G4 Phase A fleet-store schema. Intent rows come from git (desired/*.yaml)
-- and carry the git SHA they were synced from; rollout progress is written
-- only by the operator; every actuation appends a node_group_events row.
CREATE TABLE IF NOT EXISTS node_groups (
  cluster          text    NOT NULL,
  name             text    NOT NULL,
  provider         text    NOT NULL,            -- capd | capi | eks
  provider_ref     text    NOT NULL,            -- MachineDeployment / MNG name
  role             text    NOT NULL CHECK (role IN ('active', 'standby')),
  desired_size     integer NOT NULL CHECK (desired_size >= 0),
  min_size         integer NOT NULL CHECK (min_size >= 0),
  max_size         integer NOT NULL CHECK (max_size >= min_size),
  spec_version     text    NOT NULL,            -- template / launch-template version
  source_sha       text    NOT NULL,            -- git commit the intent came from
  updated_at       timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (cluster, name),
  CHECK (desired_size BETWEEN min_size AND max_size)
);

CREATE TABLE IF NOT EXISTS node_group_rollouts (
  id               bigserial PRIMARY KEY,
  cluster          text    NOT NULL,
  source_group     text    NOT NULL,
  target_group     text    NOT NULL,
  state            text    NOT NULL DEFAULT 'planned'
                   CHECK (state IN ('planned', 'running', 'paused', 'aborted', 'failed', 'done')),
  headroom         integer NOT NULL CHECK (headroom >= 1),          -- H extra target nodes
  batch_size       integer NOT NULL,                                -- k nodes drained per step
  failure_budget   integer NOT NULL DEFAULT 0 CHECK (failure_budget >= 0),
  failures         integer NOT NULL DEFAULT 0,
  source_sha       text    NOT NULL,
  -- Single-writer lease. Production would hold a session advisory lock; the
  -- prototype talks to Postgres through one-shot psql calls, so it leases.
  owner            text,
  owner_until      timestamptz,
  created_at       timestamptz NOT NULL DEFAULT now(),
  updated_at       timestamptz NOT NULL DEFAULT now(),
  CHECK (batch_size BETWEEN 1 AND headroom),
  CHECK (source_group <> target_group)
);
-- At most one live rollout per cluster.
CREATE UNIQUE INDEX IF NOT EXISTS node_group_rollouts_one_live
  ON node_group_rollouts (cluster) WHERE state IN ('planned', 'running', 'paused');

CREATE TABLE IF NOT EXISTS node_group_rollout_items (
  rollout_id       bigint  NOT NULL REFERENCES node_group_rollouts(id),
  node             text    NOT NULL,
  state            text    NOT NULL DEFAULT 'pending'
                   CHECK (state IN ('pending', 'draining', 'drained', 'removed', 'failed', 'skipped')),
  lease_owner      text,
  lease_until      timestamptz,
  attempts         integer NOT NULL DEFAULT 0,
  detail           text,
  updated_at       timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (rollout_id, node)
);

CREATE TABLE IF NOT EXISTS node_group_events (
  id               bigserial PRIMARY KEY,
  at               timestamptz NOT NULL DEFAULT now(),
  actor            text    NOT NULL,            -- git:<sha> | system:g4-operator | human:<who>
  cluster          text    NOT NULL,
  rollout_id       bigint,
  action           text    NOT NULL,
  detail           jsonb   NOT NULL DEFAULT '{}'
);
