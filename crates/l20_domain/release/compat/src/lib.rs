//! The release pair's compatibility spec: what each release writes, which
//! releases parse and run it, and what a rollback must drain first.
//!
//! The hand-written deploy gate, rollback drain and merge order were each
//! review findings before they were code. This crate states the facts they
//! follow from once, as rows, and derives them:
//!
//! - [`rules_for`]: the startup order gate's rules for a release level
//!   (the lowest peer it runs beside, the controller level its API needs,
//!   whether its controller drains newer work when rolled back);
//! - [`rollback_drain`]: the operations a rollback from one level to
//!   another must see drained;
//! - [`deploy_order`]: the order a deployer starts the pair's services in,
//!   rolling forward and rolling back, which the deployers read from a
//!   checked-in file the control plane's tests hold equal to it;
//! - [`merge_blockers`]: why a release can't merge yet (a prerequisite
//!   release not deployed, a switch retired without approval);
//! - [`unmet_requirements`]: a written artifact whose runtime requirement
//!   an older release beside it can switch off;
//! - [`simulate`]: a rolling update of a deploy plan under a gate, to
//!   find a plan the gate deadlocks.
//!
//! The rows are facts about code. The crates that own each fact check its
//! row against the code (every `OperationKind`, `ApiProduct` and payload
//! key has a row; every switch a row says is read is read), so a row can't
//! drift from the code it describes.

pub mod plan;
pub mod spec;

pub use plan::{Fleet, Outcome, Unit, simulate};
pub use spec::SPEC;

/// Whether a release is planned, merged or deployed. Merged is not
/// deployed: only a deployed release counts as a prerequisite.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Planned,
    Merged,
    Deployed,
}

/// One release of the pair, by its reader level.
#[derive(Clone, Copy, Debug)]
pub struct Release {
    pub level: u32,
    pub name: &'static str,
    pub status: Status,
}

/// Which service writes or runs an artifact.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Service {
    /// The public, admin and internal APIs, which queue operations.
    Api,
    /// The cluster controller, which claims and runs them.
    Controller,
}

/// What kind of persisted or wire fact a row describes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Class {
    /// A `public_operations.kind` value.
    OperationKind,
    /// A `public_operations.api_product` value.
    ApiProduct,
    /// A key of the sandbox lifecycle operation payload.
    LifecyclePayloadKey,
    /// A persisted row state, such as a pending suspend.
    RowState,
    /// A way of claiming operations, such as the API's inline claim.
    Claim,
}

/// Operations a rollback drains before an older controller runs: the
/// queued and running ones of `kinds` (every kind when empty) and of
/// `products` (every product when empty).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Drain {
    pub kinds: &'static [&'static str],
    pub products: &'static [&'static str],
}

/// A runtime switch an artifact relies on: every controller that runs
/// beside it must keep `switch` at `value`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Requirement {
    pub switch: &'static str,
    pub value: bool,
}

/// One written fact and the releases that can handle it.
#[derive(Clone, Copy, Debug)]
pub struct Artifact {
    pub class: Class,
    pub name: &'static str,
    /// Who writes it and from which level.
    pub written: &'static [(Service, u32)],
    /// The lowest level whose services parse it without failing.
    pub parses_since: u32,
    /// The lowest level whose controller runs it as its writer intends.
    pub runs_since: u32,
    /// What a rollback below `runs_since` drains first.
    pub drains: &'static [Drain],
    /// Switches it needs every controller beside it to keep.
    pub requires: &'static [Requirement],
}

/// A runtime switch (an environment variable) and the releases that read
/// it. A level not in `read_at` ignores it.
#[derive(Clone, Copy, Debug)]
pub struct Switch {
    pub env: &'static str,
    /// The levels that read the switch.
    pub read_at: &'static [u32],
    /// The value a release that reads it takes when it is unset.
    pub default: bool,
    /// The value a release that doesn't read it behaves as.
    pub fixed: bool,
    /// The maintainer approval of retiring it, when a level stops reading
    /// it and behaves unlike its default.
    pub retirement: Option<Approval>,
}

/// A maintainer's recorded approval: who, and the decision it rests on.
#[derive(Clone, Copy, Debug)]
pub struct Approval {
    pub by: &'static str,
    pub reference: &'static str,
}

/// An operator precondition the spec takes as given rather than proves,
/// such as "no deployment turns the keyed claim off". Each is reported, so
/// it is never silent.
#[derive(Clone, Copy, Debug)]
pub struct Assumption {
    pub switch: &'static str,
    pub levels: &'static [u32],
    pub reason: &'static str,
}

/// The whole spec.
#[derive(Clone, Copy, Debug)]
pub struct Spec {
    pub releases: &'static [Release],
    pub artifacts: &'static [Artifact],
    pub switches: &'static [Switch],
    pub assumptions: &'static [Assumption],
}

/// The startup order gate's rules, as `release_order::Rules` holds them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rules {
    pub oldest_peer: u32,
    pub api_needs_controller_at: Option<u32>,
    pub controller_rollback_drains: bool,
}

impl Spec {
    /// Whether `artifact` is written by any service at or below `level`.
    fn written_by(artifact: &Artifact, level: u32) -> bool {
        artifact.written.iter().any(|&(_, since)| since <= level)
    }

    fn api_writes(artifact: &Artifact, level: u32) -> bool {
        artifact
            .written
            .iter()
            .any(|&(service, since)| service == Service::Api && since <= level)
    }

    #[must_use]
    pub fn release(&self, level: u32) -> Option<&Release> {
        self.releases.iter().find(|release| release.level == level)
    }

    #[must_use]
    pub fn newest(&self) -> u32 {
        self.releases.iter().map(|r| r.level).max().unwrap_or(1)
    }
}

/// The gate rules release `level` needs:
///
/// - `oldest_peer`: every peer must parse what this release writes, so the
///   highest `parses_since` of anything written at or below `level`;
/// - `api_needs_controller_at`: an artifact this API writes that a parsing
///   peer can't yet run needs every controller at its `runs_since`;
/// - `controller_rollback_drains`: something a newer release writes runs
///   only above `level`, so this controller, started beside it, waits for
///   it to drain.
#[must_use]
pub fn rules_for(spec: &Spec, level: u32) -> Rules {
    let written = || {
        spec.artifacts
            .iter()
            .filter(move |a| Spec::written_by(a, level))
    };
    let oldest_peer = written().map(|a| a.parses_since).max().unwrap_or(1).max(1);
    let api_needs_controller_at = spec
        .artifacts
        .iter()
        .filter(|a| Spec::api_writes(a, level) && a.runs_since > oldest_peer)
        .map(|a| a.runs_since)
        .max();
    let controller_rollback_drains = spec.artifacts.iter().any(|a| {
        !Spec::written_by(a, level) && Spec::written_by(a, spec.newest()) && a.runs_since > level
    });
    Rules {
        oldest_peer,
        api_needs_controller_at,
        controller_rollback_drains,
    }
}

/// The order a deployer starts the pair's services in: each phase starts
/// only once the one before it is ready.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeployOrder {
    /// Rolling forward to the release, over an older one or fresh.
    pub upgrade: Vec<Service>,
    /// Rolling back from the release to the one below it.
    pub rollback: Vec<Service>,
}

/// The order a deployer rolls `level` in. Forward, the controller goes
/// first when `level`'s API needs a controller at its own level beside it
/// (an API that went first would hold on the older controller, which a
/// deployer rolls only after the API). Back, the API goes first when the
/// release below's controller waits for the newer API's work to drain.
#[must_use]
pub fn deploy_order(spec: &Spec, level: u32) -> DeployOrder {
    let rules = rules_for(spec, level);
    let upgrade = if rules.api_needs_controller_at.is_some() {
        vec![Service::Controller, Service::Api]
    } else {
        vec![Service::Api, Service::Controller]
    };
    let rollback = if rules_for(spec, level.saturating_sub(1).max(1)).controller_rollback_drains {
        vec![Service::Api, Service::Controller]
    } else {
        vec![Service::Controller, Service::Api]
    };
    DeployOrder { upgrade, rollback }
}

/// What a rollback from `from` to `to` drains first: the drains of every
/// artifact `from` writes that `to` doesn't run as written.
#[must_use]
pub fn rollback_drain(spec: &Spec, from: u32, to: u32) -> Vec<Drain> {
    let mut drains: Vec<Drain> = spec
        .artifacts
        .iter()
        .filter(|a| Spec::written_by(a, from) && a.runs_since > to)
        .flat_map(|a| a.drains.iter().copied())
        .collect();
    drains.dedup();
    drains
}

/// Why release `level` can't merge yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Blocker {
    /// A release it needs beside it (its oldest peer and up) isn't
    /// deployed. Merged is not deployed.
    PrerequisiteNotDeployed { level: u32, name: &'static str },
    /// It stops reading a switch an older release reads, and behaves
    /// unlike that release's default, without a maintainer's approval
    /// (AGENTS.md: new customer-affecting behavior stays default-off).
    SwitchRetiredWithoutApproval { env: &'static str },
    /// A requirement an older release beside it can switch off.
    Unmet(Unmet),
}

/// An artifact written at `level` whose requirement a controller at
/// `controller_level` (which can run beside it) can switch off.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unmet {
    pub artifact: &'static str,
    pub switch: &'static str,
    pub controller_level: u32,
}

/// The requirements of what `level` writes that a controller beside it,
/// from its oldest peer up to `level`, can switch off, less those an
/// [`Assumption`] takes as given. Returns the unmet ones and the
/// assumptions used.
#[must_use]
pub fn unmet_requirements(spec: &Spec, level: u32) -> (Vec<Unmet>, Vec<&'static Assumption>) {
    let rules = rules_for(spec, level);
    let mut unmet = Vec::new();
    let mut assumed: Vec<&'static Assumption> = Vec::new();
    for artifact in spec.artifacts.iter().filter(|a| Spec::written_by(a, level)) {
        for requirement in artifact.requires {
            let Some(switch) = spec.switches.iter().find(|s| s.env == requirement.switch) else {
                continue;
            };
            for controller_level in rules.oldest_peer..=level {
                let readable = switch.read_at.contains(&controller_level);
                let fixed_ok = switch.fixed == requirement.value;
                if !readable && fixed_ok {
                    continue;
                }
                let assumptions: &'static [Assumption] = spec.assumptions;
                if let Some(assumption) = assumptions
                    .iter()
                    .find(|x| x.switch == switch.env && x.levels.contains(&controller_level))
                {
                    if !assumed.iter().any(|a| std::ptr::eq(*a, assumption)) {
                        assumed.push(assumption);
                    }
                    continue;
                }
                unmet.push(Unmet {
                    artifact: artifact.name,
                    switch: switch.env,
                    controller_level,
                });
            }
        }
    }
    (unmet, assumed)
}

/// Why `level` can't merge: [`Blocker`]s in a stable order.
#[must_use]
pub fn merge_blockers(spec: &Spec, level: u32) -> Vec<Blocker> {
    let rules = rules_for(spec, level);
    let mut blockers: Vec<Blocker> = spec
        .releases
        .iter()
        .filter(|r| r.level >= rules.oldest_peer && r.level < level && r.status != Status::Deployed)
        .map(|r| Blocker::PrerequisiteNotDeployed {
            level: r.level,
            name: r.name,
        })
        .collect();
    blockers.extend(
        spec.switches
            .iter()
            .filter(|s| {
                s.read_at.iter().any(|&l| l < level)
                    && !s.read_at.contains(&level)
                    && s.fixed != s.default
                    && s.retirement.is_none()
            })
            .map(|s| Blocker::SwitchRetiredWithoutApproval { env: s.env }),
    );
    blockers.extend(
        unmet_requirements(spec, level)
            .0
            .into_iter()
            .map(Blocker::Unmet),
    );
    blockers
}

#[cfg(test)]
mod tests;
