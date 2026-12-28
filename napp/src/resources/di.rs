use std::{
    any::Any,
    collections::HashMap,
    sync::{Arc, Weak},
};

use tokio::sync::RwLockReadGuard;

use super::{
    read_unpoisoned, write_unpoisoned, AsyncRwLock, ErasedResource, ResourceCleanup, ResourceEntry,
    ResourceKey, ResourceOwner, ResourcePhase, ResourceRef, ResourceRegistry,
};
use crate::{component::ActiveStack, di::error, ApplicationPhase, ApplicationResult};

/// Staging owns the same erased values that will be used in the public directory.
pub(crate) struct DiValue {
    pub(crate) type_id: std::any::TypeId,
    type_name: &'static str,
    value: ErasedResource,
}

impl DiValue {
    pub(crate) fn new<T: Send + Sync + 'static>(value: T) -> Self {
        Self {
            type_id: std::any::TypeId::of::<T>(),
            type_name: std::any::type_name::<T>(),
            value: ResourceCleanup::new(
                Box::new(value),
                std::any::type_name::<T>(),
                "releasing a DI value",
            ),
        }
    }
}

pub(crate) struct DiBatch(Vec<(ResourceKey, ResourceEntry)>);

impl DiBatch {
    pub(crate) fn with_capacity(slots: usize) -> Self {
        Self(Vec::with_capacity(slots))
    }

    pub(crate) fn append(&mut self, key: ResourceKey, slot: DiValue) -> usize {
        let index = self.0.len();
        self.0.push((
            key,
            ResourceEntry {
                type_name: slot.type_name,
                value: Arc::new(AsyncRwLock::new(slot.value)),
                registration_order: 0,
                owner: ResourceOwner::Di,
                shutdown: None,
            },
        ));
        index
    }

    pub(crate) fn get(
        &self,
        index: usize,
    ) -> ApplicationResult<RwLockReadGuard<'_, dyn Any + Send + Sync>> {
        let entry = &self
            .0
            .get(index)
            .ok_or_else(|| invalid("unavailable staged DI slot"))?
            .1;
        let guard = entry
            .value
            .try_read()
            .map_err(|_| invalid("staged DI value is locked"))?;
        RwLockReadGuard::try_map(guard, |erased| erased.value.as_deref())
            .map_err(|_| invalid("staged DI value was already released"))
    }
}

impl Drop for DiBatch {
    fn drop(&mut self) {
        while let Some(entry) = self.0.pop() {
            drop(entry);
        }
    }
}

pub(crate) struct DiExternal {
    pub(crate) key: ResourceKey,
    pub(crate) type_name: &'static str,
    pub(crate) locations: Vec<String>,
    pub(crate) required: bool,
    pub(crate) is_field: bool,
    pub(crate) owner: Option<ResourceOwner>,
}

pub(crate) enum DiIdentity {
    Missing,
    Present {
        owner: ResourceOwner,
        has_shutdown: bool,
        value: Weak<AsyncRwLock<ErasedResource>>,
    },
}

impl DiIdentity {
    fn matches(&self, entry: Option<&ResourceEntry>) -> bool {
        match (self, entry) {
            (Self::Missing, None) => true,
            (
                Self::Present {
                    owner,
                    has_shutdown,
                    value,
                },
                Some(entry),
            ) => {
                *owner == entry.owner
                    && *has_shutdown == entry.shutdown.is_some()
                    && value.ptr_eq(&Arc::downgrade(&entry.value))
            }
            _ => false,
        }
    }
}

pub(crate) type DiSnapshot = HashMap<ResourceKey, DiIdentity>;

impl ResourceRegistry {
    pub(crate) fn preflight_di<'a>(
        &self,
        outputs: impl Iterator<Item = (&'a ResourceKey, &'a str)>,
        external: &[DiExternal],
    ) -> ApplicationResult<DiSnapshot> {
        let state = read_unpoisoned(&self.state);
        if state.phase != ResourcePhase::Open {
            return Err(invalid("resource registry closed before DI assembly"));
        }
        for (key, source) in outputs {
            if state.entries.contains_key(key) {
                return Err(invalid(format!(
                    "DI output at {source} for qualifier {:?} conflicts with an existing resource",
                    key.qualifier.as_deref(),
                )));
            }
        }
        let mut snapshot = HashMap::with_capacity(external.len());
        for input in external {
            let entry = match state.entries.get(&input.key) {
                Some(entry) => {
                    if input.is_field && entry.shutdown.is_some() {
                        return Err(invalid(format!(
                            "DI field {} matched managed resource {}; register its usage handle separately",
                            input.locations.join(", "),
                            input.type_name,
                        )));
                    }
                    if input
                        .owner
                        .as_ref()
                        .is_some_and(|owner| *owner != entry.owner)
                    {
                        return Err(invalid(format!(
                            "DI dependency {} has the wrong owner",
                            input.locations.join(", ")
                        )));
                    }
                    DiIdentity::Present {
                        owner: entry.owner.clone(),
                        has_shutdown: entry.shutdown.is_some(),
                        value: Arc::downgrade(&entry.value),
                    }
                }
                None if !input.required => DiIdentity::Missing,
                None => {
                    let qualifier = input.key.qualifier.as_deref();
                    return Err(invalid(format!(
                        "missing DI dependency {} with qualifier {qualifier:?} for {}",
                        input.type_name,
                        input.locations.join(", "),
                    )));
                }
            };
            snapshot.insert(input.key.clone(), entry);
        }
        Ok(snapshot)
    }

    pub(crate) async fn borrow_di<T: Send + Sync + 'static>(
        &self,
        key: &ResourceKey,
        expected: &DiIdentity,
    ) -> ApplicationResult<ResourceRef<'_, T>> {
        let mismatch = || {
            invalid(format!(
                "DI binding for {} changed before publication",
                std::any::type_name::<T>()
            ))
        };
        if key.type_id != std::any::TypeId::of::<T>() {
            return Err(mismatch());
        }
        let value = {
            let state = read_unpoisoned(&self.state);
            let entry = state.entries.get(key);
            if state.phase != ResourcePhase::Open || !expected.matches(entry) {
                return Err(mismatch());
            }
            entry.ok_or_else(mismatch)?.value.clone()
        };
        let guard = value.read_owned().await;
        {
            let state = read_unpoisoned(&self.state);
            if state.phase != ResourcePhase::Open || !expected.matches(state.entries.get(key)) {
                return Err(mismatch());
            }
        }
        let guard = tokio::sync::OwnedRwLockReadGuard::try_map(guard, |erased| {
            erased
                .value
                .as_ref()
                .and_then(|value| value.downcast_ref::<T>())
        })
        .map_err(|_| invalid("DI input failed its internal type check"))?;
        Ok(ResourceRef {
            guard,
            application_lifetime: std::marker::PhantomData,
        })
    }

    pub(crate) fn commit_di<E: From<crate::ApplicationError>>(
        &self,
        batch: &mut DiBatch,
        snapshot: &DiSnapshot,
        active: &mut ActiveStack,
        check_startup: impl FnOnce() -> Result<(), E>,
    ) -> Result<(), E> {
        active.reserve_di_step();
        let mut state = write_unpoisoned(&self.state);
        if state.phase != ResourcePhase::Open
            || snapshot
                .iter()
                .any(|(key, expected)| !expected.matches(state.entries.get(key)))
            || batch
                .0
                .iter()
                .any(|(key, _)| state.entries.contains_key(key))
        {
            return Err(invalid("resource registry changed before DI publication").into());
        }
        let count = u64::try_from(batch.0.len())
            .map_err(|_| invalid("DI batch exceeds registration limit"))?;
        let next_order = state
            .next_order
            .checked_add(count)
            .ok_or_else(|| invalid("resource registration order exhausted"))?;
        state
            .entries
            .try_reserve(batch.0.len())
            .map_err(|_| invalid("unable to reserve DI resource entries"))?;
        check_startup()?;
        let start = state.next_order;
        for (order, (key, mut entry)) in (start..next_order).zip(batch.0.drain(..)) {
            entry.registration_order = order;
            state.entries.insert(key, entry);
        }
        state.next_order = next_order;
        active.push_di_resources();
        Ok(())
    }
}

fn invalid(message: impl Into<String>) -> crate::ApplicationError {
    error(ApplicationPhase::Initialization, message)
}
