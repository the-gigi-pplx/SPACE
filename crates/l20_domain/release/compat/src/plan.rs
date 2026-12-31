//! A rolling update of a deploy plan under a startup gate.
//!
//! A deployer (Tilt's `resource_deps`, the system-test launcher) starts
//! rolling a unit once the units it waits for have rolled out. A unit
//! rolls by starting one replica at the new level beside the old ones; the
//! replica goes ready once the gate, given every connected replica, holds
//! on nothing, and then the old replicas go. [`simulate`] runs that to a
//! fixed point and reports whether the plan completes or which units wait
//! on what, so a plan the gate deadlocks fails a unit test instead of a
//! bring-up.

use crate::Service;

/// One deployable unit and the units its deployer waits for first.
#[derive(Clone, Copy, Debug)]
pub struct Unit {
    pub name: &'static str,
    pub service: Service,
    pub after: &'static [&'static str],
}

/// One running replica.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Replica {
    pub unit: &'static str,
    pub service: Service,
    pub level: u32,
    /// Whether its session is visible to a starting replica's gate. A
    /// replica whose pool is disconnected still runs, but reads as absent.
    pub connected: bool,
    /// Whether it went ready (an old replica is; a new one once its gate
    /// is clean). Only a ready replica serves or claims.
    pub ready: bool,
}

/// What runs before the rollout: each unit's level, if it runs.
#[derive(Clone, Debug, Default)]
pub struct Fleet {
    pub replicas: Vec<Replica>,
}

impl Fleet {
    /// A fresh install: nothing runs.
    #[must_use]
    pub fn fresh() -> Self {
        Self::default()
    }

    /// Every unit runs at `level`, connected.
    #[must_use]
    pub fn uniform(units: &[Unit], level: u32) -> Self {
        Self {
            replicas: units
                .iter()
                .map(|unit| Replica {
                    unit: unit.name,
                    service: unit.service,
                    level,
                    connected: true,
                    ready: true,
                })
                .collect(),
        }
    }

    /// Mark `unit`'s replicas disconnected (an evidence fault).
    #[must_use]
    pub fn disconnect(mut self, unit: &str) -> Self {
        for replica in &mut self.replicas {
            if replica.unit == unit {
                replica.connected = false;
            }
        }
        self
    }
}

/// How a rollout ends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// Every unit rolled, in this order.
    Completed { order: Vec<&'static str> },
    /// No unit can make progress: each waiting unit and why.
    Deadlock {
        rolled: Vec<&'static str>,
        waiting: Vec<(&'static str, String)>,
    },
}

/// The result of [`simulate`]: the outcome and every fleet state it
/// passed through, so a caller can check what ran beside what.
#[derive(Clone, Debug)]
pub struct Run {
    pub outcome: Outcome,
    pub states: Vec<Vec<Replica>>,
}

/// Roll `units` from `before` to `to` under `gate`, which answers why a
/// `service` replica at `level` holds beside the connected sessions it
/// sees (its own included), or `None` when it may start.
pub fn simulate<G>(units: &[Unit], before: &Fleet, to: u32, gate: G) -> Run
where
    G: Fn(Service, u32, &[(Service, u32)]) -> Option<String>,
{
    let mut running = before.replicas.clone();
    let mut rolled: Vec<&'static str> = Vec::new();
    let mut states = vec![running.clone()];
    loop {
        let mut progressed = false;
        let mut waiting = Vec::new();
        for unit in units {
            if rolled.contains(&unit.name) {
                continue;
            }
            if let Some(dep) = unit.after.iter().find(|dep| !rolled.contains(*dep)) {
                waiting.push((unit.name, format!("deployer waits for {dep}")));
                continue;
            }
            let new = Replica {
                unit: unit.name,
                service: unit.service,
                level: to,
                connected: true,
                ready: false,
            };
            if !running.iter().any(|r| r.unit == unit.name && r.level == to) {
                running.push(new);
                states.push(running.clone());
            }
            let sessions: Vec<(Service, u32)> = running
                .iter()
                .filter(|replica| replica.connected)
                .map(|replica| (replica.service, replica.level))
                .collect();
            match gate(unit.service, to, &sessions) {
                Some(reason) => waiting.push((unit.name, reason)),
                None => {
                    for replica in &mut running {
                        if replica.unit == unit.name && replica.level == to {
                            replica.ready = true;
                        }
                    }
                    running.retain(|replica| replica.unit != unit.name || replica.level == to);
                    rolled.push(unit.name);
                    states.push(running.clone());
                    progressed = true;
                }
            }
        }
        if rolled.len() == units.len() {
            return Run {
                outcome: Outcome::Completed { order: rolled },
                states,
            };
        }
        if !progressed {
            return Run {
                outcome: Outcome::Deadlock { rolled, waiting },
                states,
            };
        }
    }
}

/// The first state in which a ready replica at `to` ran beside one `rules`
/// forbids: a peer below `oldest_peer`, or, for an API, a controller below
/// `api_needs_controller_at`. Every running replica counts, connected or
/// not: this is what ran, not what the gate saw.
#[must_use]
pub fn first_forbidden(run: &Run, rules: crate::Rules, to: u32) -> Option<String> {
    run.states.iter().find_map(|state| {
        let new: Vec<&Replica> = state.iter().filter(|r| r.level == to && r.ready).collect();
        let first = new.first()?;
        state.iter().find_map(|old| {
            if old.level >= to {
                return None;
            }
            if old.level < rules.oldest_peer {
                return Some(format!(
                    "{}@{} ran beside {}@{to}",
                    old.unit, old.level, first.unit
                ));
            }
            let api = new.iter().find(|r| r.service == Service::Api)?;
            let needs = rules.api_needs_controller_at?;
            (old.service == Service::Controller && old.level < needs)
                .then(|| format!("{}@{to} ran beside {}@{}", api.unit, old.unit, old.level))
        })
    })
}
