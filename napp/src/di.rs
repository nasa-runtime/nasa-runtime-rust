//! 组件、Mapper 与 REST 宏共用的启动依赖图，统一约束构造顺序、来源身份与整批发布。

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

/// 链接进同一应用的组件描述集合。启动时按配置筛选并构建依赖图，切片顺序不决定构造顺序。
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

/// 资源键的静态描述。装配时同时匹配具体类型与规范化后的名称，无名键与具名键相互独立。
#[derive(Clone, Copy)]
pub struct DiKeySpec {
    type_id: fn() -> TypeId,
    type_name: fn() -> &'static str,
    name: Option<&'static str>,
}

impl DiKeySpec {
    /// 业务作用：为宏生成的提供者或字段记录实际资源类型与名称。
    ///
    /// 参数说明：
    /// - `name`：资源的限定名，省略时只匹配无名键。
    ///
    /// 返回：生成延迟解析的键描述，名称在启动规划时统一校验。
    pub const fn of<T: Send + Sync + 'static>(name: Option<&'static str>) -> Self {
        Self {
            type_id: TypeId::of::<T>,
            type_name: type_name::<T>,
            name,
        }
    }

    /// 业务作用：将静态键描述解析为本轮资源表的查找键。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：名称有效时生成类型与名称组合，名称不合规时报告启动规划错误。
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

/// 构造参数的依赖声明，记录字段名、资源键、必需性和可选的来源组件限制。
pub struct DiField {
    name: &'static str,
    key: DiKeySpec,
    required: bool,
    component: Option<ComponentId>,
}

impl DiField {
    /// 业务作用：要求字段来自指定宿主组件，防止同键业务对象替代受管资源。
    ///
    /// 参数说明：
    /// - `component`：必须由应用声明并持有该资源的组件。
    ///
    /// 返回：附带来源限制的字段。组件未声明或同键由依赖图提供时，启动规划直接失败。
    pub const fn __from_component(mut self, component: ComponentId) -> Self {
        self.component = Some(component);
        self
    }

    /// 业务作用：声明构造前必须绑定的字段，缺失时阻止本轮组件构造。
    ///
    /// 参数说明：
    /// - `field`：组件内的字段名，用于定位依赖和报告错误。
    /// - `name`：资源限定名，未指定时要求无名键。
    ///
    /// 返回：记录类型 T 的必需依赖，实际句柄由构造器按字段名读取。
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

    /// 业务作用：声明允许来源缺失的依赖，存在时仍对提供者建立顺序约束。
    ///
    /// 参数说明：
    /// - `field`：组件内用于读取该依赖的字段名。
    /// - `name`：待匹配的资源限定名，未指定时使用无名键。
    ///
    /// 返回：按可选值的内部类型 T 记录依赖，只有预检确认键缺失时才允许空值。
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

/// 单个组件的静态装配计划。提供者可发布主键和接口别名，构造器只在本轮依赖就绪后执行。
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
    /// 业务作用：记录一个候选提供者，使启动规划能够先验证组件图，再执行构造。
    ///
    /// 参数说明：
    /// - `id`：用于识别提供者、稳定排序与错误定位的标识。
    /// - `location`：宏展开时记录的声明位置。
    /// - `primary`：构造成功后发布的主资源键。
    /// - `fields`：当前组件需要绑定的字段集合。
    /// - `condition`：对启动配置求值的启用条件，缺省时启用。
    /// - `build`：输入准备完成后调用的异步构造函数。
    ///
    /// 返回：仅生成静态描述，不调用工厂，也不发布资源。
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

    /// 业务作用：为同一个构造结果声明第二个资源键。
    ///
    /// 参数说明：
    /// - `key`：与主键共同参与冲突检查的别名键。
    ///
    /// 返回：附加别名的描述。构造时须按主键、别名的顺序提供对应类型的输出。
    pub const fn __with_alias(mut self, key: DiKeySpec) -> Self {
        self.alias = Some(key);
        self
    }

    /// 业务作用：声明 REST 提供者需要预先解析的连接和方法，避免首个业务请求才发现配置缺失。
    ///
    /// 参数说明：
    /// - `named`：显式选择的 REST 客户端配置名，省略时由方法声明确定连接。
    /// - `methods`：各方法对默认连接、具名连接及服务别名的要求。
    ///
    /// 返回：附带 REST 需求的描述，实际连接集合在组件构造前准备。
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

    /// 业务作用：把 Mapper 的数据源和缓存要求纳入本轮依赖预检。
    ///
    /// 参数说明：
    /// - `sources`：每个方法对应的驱动和数据源声明。
    /// - `cached`：是否需要已就绪的二级缓存。
    ///
    /// 返回：生成附带 Mapper 需求的描述，启动阶段按驱动核对来源。
    #[cfg(any(feature = "db", feature = "db-pgsql", feature = "db-sqlite"))]
    pub const fn __with_mapper(mut self, sources: &'static [DiSource], cached: bool) -> Self {
        self.mapper = Some(mapper::MapperSpec {
            sources,
            cached,
        });
        self
    }

    /// 业务作用：在装配与失败诊断中标识提供者。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：返回静态声明标识，不包含本轮构造值。
    pub(crate) fn id(&self) -> &'static str {
        self.id
    }
}

/// 单个构造器的暂存输出。所有节点的输出均通过校验后，宿主才整批发布资源。
pub struct DiOutput(Vec<DiValue>);

impl DiOutput {
    /// 业务作用：接收构造器生成的主资源，交由宿主按键校验。
    ///
    /// 参数说明：
    /// - `value`：与主键类型相符的已构造实例或使用句柄。
    ///
    /// 返回：包含主输出的暂存结果，此时资源表尚不可见。
    pub fn new<T: Send + Sync + 'static>(value: T) -> Self {
        Self(vec![DiValue::new(value)])
    }

    /// 业务作用：为同一次构造追加接口别名输出，使接口与具体类型可以共享实例。
    ///
    /// 参数说明：
    /// - `value`：按声明别名类型转换后的句柄。
    ///
    /// 返回：追加别名值的暂存结果，输出数量或类型与声明不符时拒绝入批。
    pub fn __with_alias<T: Send + Sync + 'static>(mut self, value: T) -> Self {
        self.0.push(DiValue::new(value));
        self
    }
}

impl Drop for DiOutput {
    /// 业务作用：释放尚未被装配批次接管的输出。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：逆序释放别名与主值，已移交的条目不再由本对象释放。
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

/// 当前组件工厂可读取的依赖视图，限定在已规划的字段、暂存输出和预检通过的外部资源内。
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
    /// 业务作用：取得必需字段的可克隆句柄，供当前组件构造使用。
    ///
    /// 参数说明：
    /// - `field`：声明为必需依赖的字段名。
    ///
    /// 返回：绑定和类型一致时返回本轮句柄。字段未声明、类型不匹配、资源缺失或身份变化时失败。
    pub async fn required<T: Clone + Send + Sync + 'static>(
        &self,
        field: &str,
    ) -> ApplicationResult<T> {
        self.read(field, true)
            .await?
            .ok_or_else(|| self.invalid_field(field))
    }

    /// 业务作用：读取允许缺失的字段，区分预检时缺失与装配期间失效。
    ///
    /// 参数说明：
    /// - `field`：声明为可选依赖的字段名。
    ///
    /// 返回：来源有效时返回句柄，预检时缺失则返回 None。字段声明不符、来源被替换或撤销时返回错误。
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

    /// 业务作用：为当前提供者生成字段绑定失败的诊断。
    ///
    /// 参数说明：
    /// - `field`：无法与预检绑定一致读取的字段名。
    ///
    /// 返回：返回携带组件标识和字段名的初始化错误，不包含资源值。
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
