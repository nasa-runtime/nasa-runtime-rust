//! Startup dependency graph shared by the component and client macros.

use std::{
    any::{type_name, TypeId},
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    future::Future,
    panic::{catch_unwind, AssertUnwindSafe},
};

use crate::{
    resources::{
        normalize_qualifier, DiBatch, DiExternal, DiIdentity, DiSnapshot, DiValue, ResourceKey,
        ResourceOwner, ResourceRegistry,
    },
    ApplicationError, ApplicationFuture, ApplicationPhase, ApplicationResult, ComponentId,
    ConfigView,
};

#[linkme::distributed_slice]
pub static __NAPP_DI_V1_COMPONENTS: [DiDescriptor];
pub use __NAPP_DI_V1_COMPONENTS as COLLECTED_COMPONENTS;

#[cfg(feature = "rest")]
mod rest;
#[cfg(feature = "rest")]
pub use rest::DiRestMethod;
#[cfg(feature = "rest")]
pub(crate) use rest::PreparedRest;

#[cfg(any(feature = "db", feature = "db-pgsql", feature = "db-sqlite"))]
mod mapper;
#[cfg(any(feature = "db", feature = "db-pgsql", feature = "db-sqlite"))]
pub use mapper::DiSource;
#[cfg(any(feature = "db", feature = "db-pgsql", feature = "db-sqlite"))]
pub(crate) use mapper::PreparedMapper;

type Build = for<'a> fn(DiInputs<'a>) -> ApplicationFuture<'a, DiOutput>;
type Condition = fn(&ConfigView) -> ApplicationResult<bool>;

#[derive(Clone, Copy)]
pub struct DiKeySpec {
    type_id: fn() -> TypeId,
    type_name: fn() -> &'static str,
    name: Option<&'static str>,
}

impl DiKeySpec {
    pub const fn of<T: Send + Sync + 'static>(name: Option<&'static str>) -> Self {
        Self {
            type_id: TypeId::of::<T>,
            type_name: type_name::<T>,
            name,
        }
    }

    fn key(self) -> ApplicationResult<ResourceKey> {
        let qualifier = self
            .name
            .map(normalize_qualifier)
            .transpose()
            .map_err(|_| error(ApplicationPhase::Bootstrap, "invalid DI resource name"))?;
        Ok(ResourceKey {
            type_id: (self.type_id)(),
            qualifier,
        })
    }
}

pub struct DiField {
    name: &'static str,
    key: DiKeySpec,
    required: bool,
    component: Option<ComponentId>,
}

impl DiField {
    pub const fn __from_component(mut self, component: ComponentId) -> Self {
        self.component = Some(component);
        self
    }

    pub const fn required<T: Clone + Send + Sync + 'static>(
        field: &'static str,
        name: Option<&'static str>,
    ) -> Self {
        Self {
            name: field,
            key: DiKeySpec::of::<T>(name),
            required: true,
            component: None,
        }
    }

    pub const fn optional<T: Clone + Send + Sync + 'static>(
        field: &'static str,
        name: Option<&'static str>,
    ) -> Self {
        Self {
            name: field,
            key: DiKeySpec::of::<T>(name),
            required: false,
            component: None,
        }
    }
}

pub struct DiDescriptor {
    id: &'static str,
    location: &'static str,
    primary: DiKeySpec,
    alias: Option<DiKeySpec>,
    fields: &'static [DiField],
    condition: Option<Condition>,
    pub(crate) build: Build,
    #[cfg(feature = "rest")]
    rest: Option<rest::RestSpec>,
    #[cfg(any(feature = "db", feature = "db-pgsql", feature = "db-sqlite"))]
    mapper: Option<mapper::MapperSpec>,
}

impl DiDescriptor {
    pub const fn __new(
        id: &'static str,
        location: &'static str,
        primary: DiKeySpec,
        fields: &'static [DiField],
        condition: Option<Condition>,
        build: Build,
    ) -> Self {
        Self {
            id,
            location,
            primary,
            alias: None,
            fields,
            condition,
            build,
            #[cfg(feature = "rest")]
            rest: None,
            #[cfg(any(feature = "db", feature = "db-pgsql", feature = "db-sqlite"))]
            mapper: None,
        }
    }

    pub const fn __with_alias(mut self, key: DiKeySpec) -> Self {
        self.alias = Some(key);
        self
    }

    #[cfg(feature = "rest")]
    pub const fn __with_rest(
        mut self,
        named: Option<&'static str>,
        methods: &'static [DiRestMethod],
    ) -> Self {
        self.rest = Some(rest::RestSpec {
            named,
            methods,
        });
        self
    }

    #[cfg(any(feature = "db", feature = "db-pgsql", feature = "db-sqlite"))]
    pub const fn __with_mapper(mut self, sources: &'static [DiSource], cached: bool) -> Self {
        self.mapper = Some(mapper::MapperSpec {
            sources,
            cached,
        });
        self
    }

    pub(crate) fn id(&self) -> &'static str {
        self.id
    }
}

pub struct DiOutput(Vec<DiValue>);

impl DiOutput {
    pub fn new<T: Send + Sync + 'static>(value: T) -> Self {
        Self(vec![DiValue::new(value)])
    }

    pub fn __with_alias<T: Send + Sync + 'static>(mut self, value: T) -> Self {
        self.0.push(DiValue::new(value));
        self
    }
}

impl Drop for DiOutput {
    fn drop(&mut self) {
        while let Some(value) = self.0.pop() {
            drop(value);
        }
    }
}

enum Binding {
    Staged {
        provider: usize,
        slot: usize,
    },
    External(ResourceKey),
}

pub(crate) struct DiNode {
    #[cfg(feature = "rest")]
    index: usize,
    pub(crate) descriptor: &'static DiDescriptor,
    outputs: Vec<ResourceKey>,
    bindings: Vec<Binding>,
    #[cfg(feature = "rest")]
    rest: Option<rest::RestPlan>,
}

pub(crate) struct DiPlan {
    nodes: Vec<DiNode>,
    order: Vec<usize>,
    external: Vec<DiExternal>,
}

pub(crate) trait PlanningCheckpoint: Send {
    type Error: From<ApplicationError> + Send;

    fn check(&mut self) -> impl Future<Output = Result<(), Self::Error>> + Send;
}

impl DiPlan {
    /// 业务作用：在启动规划阶段收集链接进宿主的组件声明并构建本轮依赖图。
    ///
    /// 参数说明：
    /// - `application`：本轮装配所属的宿主。
    /// - `view`：组件启用条件读取的配置视图。
    /// - `checkpoint`：规划期间检查启动取消和期限的入口。
    ///
    /// 返回：成功时交付通过校验的计划；声明读取失败、依赖图不合法或启动中止时返回错误。
    pub(crate) async fn from_linked<C: PlanningCheckpoint>(
        application: &crate::Application,
        view: &ConfigView,
        mut checkpoint: C,
    ) -> Result<Self, C::Error> {
        let descriptors =
            catch_unwind(|| COLLECTED_COMPONENTS.static_slice()).map_err(|payload| {
                crate::shutdown::release_shutdown_panic_payload(payload);
                error(
                    ApplicationPhase::Bootstrap,
                    "unable to read DI component slice; check linked runtime versions",
                )
            })?;
        Self::new(descriptors, application, view, &mut checkpoint).await
    }

    async fn new<E: From<ApplicationError> + Send>(
        descriptors: &'static [DiDescriptor],
        _application: &crate::Application,
        view: &ConfigView,
        checkpoint: &mut impl PlanningCheckpoint<Error = E>,
    ) -> Result<Self, E> {
        // Index in diagnostic order without a single uninterruptible sort.
        let mut sorted = BTreeMap::new();
        for (index, descriptor) in descriptors.iter().enumerate() {
            checkpoint.check().await?;
            sorted.insert((descriptor.id, descriptor.location, index), descriptor);
        }
        let mut nodes: Vec<DiNode> = Vec::with_capacity(sorted.len());
        let mut providers: HashMap<ResourceKey, (usize, usize)> = HashMap::new();
        for descriptor in sorted.into_values() {
            checkpoint.check().await?;
            if let Some(condition) = descriptor.condition {
                let enabled = catch_unwind(AssertUnwindSafe(|| condition(view)))
                    .map_err(|payload| {
                        crate::shutdown::release_shutdown_panic_payload(payload);
                        error(
                            ApplicationPhase::Bootstrap,
                            format!("DI condition panicked for {}", descriptor.id),
                        )
                    })?
                    .map_err(|_| {
                        error(
                            ApplicationPhase::Bootstrap,
                            format!("DI condition failed for {}", descriptor.id),
                        )
                    })?;
                if !enabled {
                    continue;
                }
            }
            if nodes.last().is_some_and(|node| {
                node.descriptor.id == descriptor.id
                    && node.descriptor.location == descriptor.location
            }) {
                return Err(error(
                    ApplicationPhase::Bootstrap,
                    format!(
                        "duplicate DI declaration of {} at {}",
                        descriptor.id, descriptor.location
                    ),
                )
                .into());
            }
            let mut outputs = Vec::with_capacity(2);
            for spec in std::iter::once(descriptor.primary).chain(descriptor.alias) {
                let key = spec.key()?;
                if let Some((previous, _)) =
                    providers.insert(key.clone(), (nodes.len(), outputs.len()))
                {
                    let previous = nodes
                        .get(previous)
                        .map_or(descriptor, |node| node.descriptor);
                    return Err(error(
                        ApplicationPhase::Bootstrap,
                        format!(
                            "duplicate DI output {} {} at {} and {}",
                            (spec.type_name)(),
                            key.qualifier.as_deref().unwrap_or("<unnamed>"),
                            previous.location,
                            descriptor.location,
                        ),
                    )
                    .into());
                }
                outputs.push(key);
            }
            nodes.push(DiNode {
                #[cfg(feature = "rest")]
                index: nodes.len(),
                descriptor,
                outputs,
                bindings: Vec::new(),
                #[cfg(feature = "rest")]
                rest: None,
            });
        }

        let mut external = Vec::<DiExternal>::new();
        let mut external_index = HashMap::new();
        let mut incoming = vec![0; nodes.len()];
        let mut outgoing = vec![Vec::new(); nodes.len()];
        for (consumer, node) in nodes.iter_mut().enumerate() {
            checkpoint.check().await?;
            let mut dependencies = HashSet::new();
            for field in node.descriptor.fields {
                checkpoint.check().await?;
                let key = field.key.key()?;
                let owner = if let Some(component) = field.component {
                    if !_application.is_component_declared(component) {
                        return Err(error(
                            ApplicationPhase::Bootstrap,
                            format!(
                                "DI field {}.{} requires the declared {:?} component",
                                node.descriptor.id, field.name, component
                            ),
                        )
                        .into());
                    }
                    if providers.contains_key(&key) {
                        return Err(error(
                            ApplicationPhase::Bootstrap,
                            format!(
                                "DI field {}.{} requires a resource from component {:?}",
                                node.descriptor.id, field.name, component
                            ),
                        )
                        .into());
                    }
                    Some(ResourceOwner::Component(component))
                } else {
                    None
                };
                let binding = if let Some(&(provider, slot)) = providers.get(&key) {
                    if dependencies.insert(provider) {
                        incoming[consumer] += 1;
                        outgoing[provider].push(consumer);
                    }
                    Binding::Staged {
                        provider,
                        slot,
                    }
                } else {
                    let index = *external_index.entry(key.clone()).or_insert_with(|| {
                        let index = external.len();
                        external.push(DiExternal {
                            key: key.clone(),
                            type_name: (field.key.type_name)(),
                            locations: Vec::new(),
                            required: false,
                            is_field: true,
                            owner: None,
                        });
                        index
                    });
                    if let Some(owner) = owner {
                        if external[index]
                            .owner
                            .as_ref()
                            .is_some_and(|existing| *existing != owner)
                        {
                            return Err(error(
                                ApplicationPhase::Bootstrap,
                                "conflicting DI component source constraints",
                            )
                            .into());
                        }
                        external[index].owner = Some(owner);
                    }
                    external[index].required |= field.required;
                    external[index].locations.push(format!(
                        "{}.{} ({})",
                        node.descriptor.id, field.name, node.descriptor.location,
                    ));
                    Binding::External(key)
                };
                node.bindings.push(binding);
            }
        }
        #[cfg(feature = "rest")]
        for node in &mut nodes {
            checkpoint.check().await?;
            if let Some(spec) = &node.descriptor.rest {
                node.rest = Some(rest::plan(
                    node,
                    spec,
                    _application,
                    view,
                    &mut external,
                    &mut external_index,
                )?);
            }
        }
        #[cfg(any(feature = "db", feature = "db-pgsql", feature = "db-sqlite"))]
        for node in &nodes {
            checkpoint.check().await?;
            if let Some(spec) = &node.descriptor.mapper {
                mapper::plan(spec, node, _application, &mut external, &mut external_index)?;
            }
        }
        let mut ready = BTreeSet::new();
        for (index, &count) in incoming.iter().enumerate() {
            checkpoint.check().await?;
            if count == 0 {
                ready.insert(index);
            }
        }
        let mut order = Vec::with_capacity(nodes.len());
        while let Some(node) = ready.pop_first() {
            checkpoint.check().await?;
            order.push(node);
            for &consumer in &outgoing[node] {
                checkpoint.check().await?;
                incoming[consumer] -= 1;
                if incoming[consumer] == 0 {
                    ready.insert(consumer);
                }
            }
        }
        if order.len() != nodes.len() {
            let cycle = cycle_path(&nodes, &incoming, checkpoint).await?;
            return Err(error(
                ApplicationPhase::Bootstrap,
                format!("DI dependency cycle: {cycle}"),
            )
            .into());
        }
        checkpoint.check().await?;
        Ok(Self {
            nodes,
            order,
            external,
        })
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    pub(crate) fn preflight(&self, registry: &ResourceRegistry) -> ApplicationResult<DiSnapshot> {
        registry.preflight_di(
            self.nodes.iter().flat_map(|node| {
                node.outputs
                    .iter()
                    .map(|key| (key, node.descriptor.location))
            }),
            &self.external,
        )
    }

    pub(crate) fn ordered_nodes(&self) -> impl Iterator<Item = (usize, &DiNode)> {
        self.order.iter().map(|&index| (index, &self.nodes[index]))
    }

    #[cfg(feature = "rest")]
    pub(crate) async fn prepare_rest(
        &self,
        app: &crate::Application,
        snapshot: &DiSnapshot,
    ) -> ApplicationResult<PreparedRest> {
        let mut prepared = PreparedRest::default();
        for node in &self.nodes {
            prepared.prepare(node, app, snapshot).await?;
        }
        Ok(prepared)
    }

    #[cfg(any(feature = "db", feature = "db-pgsql", feature = "db-sqlite"))]
    pub(crate) async fn prepare_mapper(
        &self,
        app: &crate::Application,
        snapshot: &DiSnapshot,
    ) -> ApplicationResult<PreparedMapper> {
        let mut prepared = PreparedMapper::default();
        for node in &self.nodes {
            prepared.prepare(node, app, snapshot).await?;
        }
        Ok(prepared)
    }

    pub(crate) fn make_stage(&self) -> DiStage {
        DiStage {
            batch: DiBatch::with_capacity(self.nodes.iter().map(|node| node.outputs.len()).sum()),
            indices: vec![None; self.nodes.len()],
        }
    }
}

async fn cycle_path<C: PlanningCheckpoint>(
    nodes: &[DiNode],
    incoming: &[usize],
    checkpoint: &mut C,
) -> Result<String, C::Error> {
    let mut completed = vec![false; nodes.len()];
    let mut active = vec![None; nodes.len()];
    for root in 0..nodes.len() {
        checkpoint.check().await?;
        if incoming[root] == 0 || completed[root] {
            continue;
        }
        let mut stack = vec![(root, 0)];
        active[root] = Some(0);
        while let Some((index, field)) = stack.last_mut() {
            checkpoint.check().await?;
            let index = *index;
            let current = *field;
            let Some(binding) = nodes[index].bindings.get(current) else {
                active[index] = None;
                completed[index] = true;
                stack.pop();
                continue;
            };
            *field += 1;
            let Binding::Staged {
                provider,
                ..
            } = *binding
            else {
                continue;
            };
            if incoming[provider] == 0 || completed[provider] {
                continue;
            }
            if let Some(start) = active[provider] {
                return Ok(describe_cycle(nodes, &stack[start..]));
            }
            active[provider] = Some(stack.len());
            stack.push((provider, 0));
        }
    }
    Ok(String::from("unresolved component dependencies"))
}

fn describe_cycle(nodes: &[DiNode], cycle: &[(usize, usize)]) -> String {
    const HEAD_EDGES: usize = 4;
    const TAIL_EDGES: usize = 2;
    const MAX_LABEL_BYTES: usize = 96;
    let short = |text: &'static str| &text[..text.floor_char_boundary(MAX_LABEL_BYTES)];
    let describe_field = |&(index, next): &(usize, usize)| {
        let descriptor = nodes[index].descriptor;
        format!(
            "{}.{} ({})",
            short(descriptor.id),
            short(descriptor.fields[next - 1].name),
            &descriptor.location[descriptor
                .location
                .ceil_char_boundary(descriptor.location.len().saturating_sub(MAX_LABEL_BYTES),)..],
        )
    };
    let mut path = Vec::with_capacity(HEAD_EDGES + TAIL_EDGES + 2);
    if cycle.len() > HEAD_EDGES + TAIL_EDGES {
        path.extend(cycle[..HEAD_EDGES].iter().map(describe_field));
        path.push(format!(
            "… {} more dependency edges …",
            cycle.len() - HEAD_EDGES - TAIL_EDGES,
        ));
        path.extend(cycle[cycle.len() - TAIL_EDGES..].iter().map(describe_field));
    } else {
        path.extend(cycle.iter().map(describe_field));
    }
    path.push(short(nodes[cycle[0].0].descriptor.id).to_owned());
    path.join(" -> ")
}

pub(crate) struct DiStage {
    pub(crate) batch: DiBatch,
    indices: Vec<Option<usize>>,
}

impl DiStage {
    pub(crate) fn append(
        &mut self,
        index: usize,
        node: &DiNode,
        mut output: DiOutput,
    ) -> ApplicationResult<()> {
        let start = self
            .indices
            .get_mut(index)
            .filter(|start| start.is_none())
            .ok_or_else(|| {
                error(
                    ApplicationPhase::Initialization,
                    format!(
                        "unexpected duplicate or unknown DI output for {}",
                        node.descriptor.id
                    ),
                )
            })?;
        if output.0.len() != node.outputs.len()
            || output
                .0
                .iter()
                .zip(&node.outputs)
                .any(|(slot, key)| slot.type_id != key.type_id)
        {
            return Err(error(
                ApplicationPhase::Initialization,
                format!("invalid output slots for {}", node.descriptor.id),
            ));
        }
        for (slot, (key, value)) in node
            .outputs
            .iter()
            .cloned()
            .zip(output.0.drain(..))
            .enumerate()
        {
            let entry = self.batch.append(key, value);
            if slot == 0 {
                *start = Some(entry);
            }
        }
        Ok(())
    }
}

pub struct DiInputs<'a> {
    pub(crate) node: &'a DiNode,
    pub(crate) stage: &'a DiStage,
    pub(crate) snapshot: &'a DiSnapshot,
    pub(crate) registry: &'a ResourceRegistry,
    #[cfg(feature = "rest")]
    pub(crate) rest: &'a PreparedRest,
    #[cfg(any(feature = "db", feature = "db-pgsql", feature = "db-sqlite"))]
    pub(crate) mapper: &'a PreparedMapper,
}

impl DiInputs<'_> {
    pub async fn required<T: Clone + Send + Sync + 'static>(
        &self,
        field: &str,
    ) -> ApplicationResult<T> {
        self.read(field, true)
            .await?
            .ok_or_else(|| self.invalid_field(field))
    }

    pub async fn optional<T: Clone + Send + Sync + 'static>(
        &self,
        field: &str,
    ) -> ApplicationResult<Option<T>> {
        self.read(field, false).await
    }

    /// 业务作用：按当前节点的字段绑定读取构造参数，外部资源只认预检时确认的原条目。
    ///
    /// 参数说明：
    /// - `field`：宏声明的依赖字段名。
    /// - `required`：字段声明是否必需。
    ///
    /// 返回：类型及来源相符时克隆句柄；只有预检确认缺失的可选依赖返回空值，替换或撤销均报错。
    async fn read<T: Clone + Send + Sync + 'static>(
        &self,
        field: &str,
        required: bool,
    ) -> ApplicationResult<Option<T>> {
        let (index, descriptor) = self
            .node
            .descriptor
            .fields
            .iter()
            .enumerate()
            .find(|(_, descriptor)| descriptor.name == field)
            .ok_or_else(|| self.invalid_field(field))?;
        if descriptor.required != required || (descriptor.key.type_id)() != TypeId::of::<T>() {
            return Err(self.invalid_field(field));
        }
        match &self.node.bindings[index] {
            Binding::Staged {
                provider,
                slot,
            } => {
                let start =
                    self.stage.indices[*provider].ok_or_else(|| self.invalid_field(field))?;
                let value = self.stage.batch.get(start + slot)?;
                let typed = value
                    .downcast_ref::<T>()
                    .ok_or_else(|| self.invalid_field(field))?;
                Ok(Some(typed.clone()))
            }
            Binding::External(key) => match self.snapshot.get(key) {
                Some(DiIdentity::Missing) if !required => Ok(None),
                Some(
                    identity @ DiIdentity::Present {
                        has_shutdown: false,
                        ..
                    },
                ) => {
                    // 读守卫须重新比对原条目，避免预检后同键替换把组件绑定到另一所有者。
                    let guard = self.registry.borrow_di::<T>(key, identity).await?;
                    Ok(Some(T::clone(&guard)))
                }
                _ => Err(self.invalid_field(field)),
            },
        }
    }

    fn invalid_field(&self, field: &str) -> ApplicationError {
        error(
            ApplicationPhase::Initialization,
            format!("invalid DI binding for {}.{field}", self.node.descriptor.id),
        )
    }
}

pub(crate) fn error(phase: ApplicationPhase, message: impl Into<String>) -> ApplicationError {
    ApplicationError::new(ComponentId::Application, phase, message.into())
}
