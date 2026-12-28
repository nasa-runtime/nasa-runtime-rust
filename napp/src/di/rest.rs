use std::{collections::HashMap, sync::Arc};

use rest_discovery::{RestClientSet, RestDiscoveryClient};

use crate::{
    resources::{DiExternal, DiSnapshot, ResourceKey, ResourceOwner},
    rest::diagnostic_name,
    Application, ApplicationPhase, ApplicationResult, ComponentId, ConfigView,
};

use super::{error, DiInputs, DiKeySpec, DiNode};

/// REST 方法的连接需求，记录逻辑服务和连接限定名。外部 URL 方法只声明默认连接。
pub struct DiRestMethod {
    pub(crate) name: &'static str,
    pub(crate) service: Option<&'static str>,
    pub(crate) qualifier: Option<&'static str>,
}

impl DiRestMethod {
    /// 业务作用：记录受管 REST 方法对服务发现的依赖，使启动阶段能核对实际选中的连接。
    ///
    /// 参数说明：
    /// - `name`：用于诊断的方法名。
    /// - `service`：方法最终使用的逻辑服务别名。
    /// - `qualifier`：方法最终使用的显式连接名，省略时使用默认连接。
    ///
    /// 返回：服务方法的静态需求描述。
    pub const fn service(
        name: &'static str,
        service: &'static str,
        qualifier: Option<&'static str>,
    ) -> Self {
        Self {
            name,
            service: Some(service),
            qualifier,
        }
    }

    /// 业务作用：记录外部 URL 方法对默认客户端的依赖，避免把请求地址写入依赖描述。
    ///
    /// 参数说明：
    /// - `name`：用于诊断的方法名。
    ///
    /// 返回：只需要默认客户端的静态需求描述。
    pub const fn url(name: &'static str) -> Self {
        Self {
            name,
            service: None,
            qualifier: None,
        }
    }
}

pub(super) struct RestSpec {
    pub(super) named: Option<&'static str>,
    pub(super) methods: &'static [DiRestMethod],
}

#[derive(Clone, Eq, PartialEq, Hash)]
enum RestSource {
    Named(ResourceKey),
    #[cfg(feature = "discovery-runtime")]
    Directory,
    #[cfg(feature = "nacos-discovery")]
    Legacy,
}

pub(super) struct RestPlan {
    source: RestSource,
    bindings: Vec<RestBinding>,
}

#[derive(Clone)]
struct RestBinding {
    descriptor: &'static str,
    method: &'static DiRestMethod,
    connection: Arc<str>,
}

impl RestPlan {
    /// 业务作用：记录命名或兼容模式下各方法共享的单客户端及其逻辑身份。
    ///
    /// 参数说明：
    /// - `descriptor`：声明受管客户端的 trait 身份。
    /// - `methods`：本轮启用的 REST 方法描述。
    /// - `source`：用于共享客户端集合的来源。
    /// - `connection`：可用于诊断的连接逻辑身份与后端。
    ///
    /// 返回：为每个方法保留同一连接身份的装配计划。
    fn single_client(
        descriptor: &'static str,
        methods: &'static [DiRestMethod],
        source: RestSource,
        connection: Arc<str>,
    ) -> Self {
        Self {
            source,
            bindings: methods
                .iter()
                .map(|method| RestBinding {
                    descriptor,
                    method,
                    connection: Arc::clone(&connection),
                })
                .collect(),
        }
    }
}

impl RestBinding {
    /// 业务作用：格式化客户端的调用方与逻辑来源，便于定位失效绑定。
    ///
    /// 参数说明：无。
    ///
    /// 返回：包含 trait、方法和连接身份的诊断，不含请求地址。
    fn diagnostic(&self) -> String {
        format!(
            "{} method {} on {}",
            self.descriptor, self.method.name, self.connection,
        )
    }
}

/// 业务作用：按启动配置选择受管 REST 来源，并在构造组件前拒绝无法满足的方法引用。
///
/// 参数说明：
/// - `node`：声明 REST 资源的 DI 节点。
/// - `spec`：节点的来源选项与方法需求。
/// - `application`：提供本轮声明的发现组件。
/// - `view`：本轮启动的配置快照。
/// - `external`：供 Prepare 后核对的外部资源与所有者约束。
/// - `index`：已登记外部资源的索引，用于复用同一命名来源。
///
/// 返回：可供 Prepare 后绑定的来源及各方法逻辑身份；无法确定来源或确认服务别名时拒绝启动。
pub(super) fn plan(
    node: &DiNode,
    spec: &RestSpec,
    application: &Application,
    view: &ConfigView,
    external: &mut Vec<DiExternal>,
    index: &mut HashMap<ResourceKey, usize>,
) -> ApplicationResult<RestPlan> {
    let tree = view.snapshot().value();
    let invalid = |why: &str| {
        error(
            ApplicationPhase::Bootstrap,
            format!("REST provider {}: {why}", node.descriptor.id),
        )
    };
    if let Some(name) = spec.named {
        let provider = crate::rest::validate_di_client(tree, name, spec.methods)
            .map_err(|why| invalid(&format!("rest_ref '{}': {why}", diagnostic_name(name))))?;
        let key = DiKeySpec::of::<Arc<RestDiscoveryClient>>(Some(name)).key()?;
        let position = *index.entry(key.clone()).or_insert_with(|| {
            let position = external.len();
            external.push(DiExternal {
                key: key.clone(),
                type_name: std::any::type_name::<Arc<RestDiscoveryClient>>(),
                locations: Vec::new(),
                required: true,
                is_field: false,
                owner: None,
            });
            position
        });
        external[position].locations.push(format!(
            "{} ({})",
            node.descriptor.id, node.descriptor.location,
        ));
        external[position].required = true;
        external[position].owner = Some(ResourceOwner::Component(ComponentId::Application));
        return Ok(RestPlan::single_client(
            node.descriptor.id,
            spec.methods,
            RestSource::Named(key),
            format!(
                "rest_ref '{}' (provider '{}')",
                diagnostic_name(name),
                diagnostic_name(&provider),
            )
            .into(),
        ));
    }
    #[cfg(feature = "discovery-runtime")]
    if application.is_component_declared(ComponentId::Discovery) {
        let config = crate::managed_discovery::read_config(tree)
            .map_err(|_| invalid("invalid discovery configuration"))?;
        if !config.enabled {
            return Err(invalid("discovery is disabled"));
        }
        let default = config.default_connection.as_deref().or_else(|| {
            config
                .connections
                .contains_key("primary")
                .then_some("primary")
        });
        let mut bindings = Vec::with_capacity(spec.methods.len());
        for method in spec.methods {
            let qualifier = method.qualifier.or(default);
            let connection = qualifier.and_then(|name| config.connections.get(name));
            if let Some(service) = method.service {
                // 只核对实际选中的连接。回退到其它连接会把同名服务路由到错误环境。
                let Some(qualifier) = qualifier else {
                    return Err(invalid(&format!(
                        "method {} requires a default connection in managed discovery for service alias '{}'",
                        method.name,
                        diagnostic_name(service),
                    )));
                };
                let Some(connection) = connection else {
                    return Err(invalid(&format!(
                        "method {} selects unknown discovery connection '{}' for service alias '{}'",
                        method.name,
                        diagnostic_name(qualifier),
                        diagnostic_name(service),
                    )));
                };
                if !connection.has_service(service) {
                    return Err(invalid(&format!(
                        "method {} has no declared service alias '{}' on discovery connection '{}' (provider '{}')",
                        method.name,
                        diagnostic_name(service),
                        diagnostic_name(qualifier),
                        diagnostic_name(&connection.provider),
                    )));
                }
            } else if !config.connections.is_empty() && qualifier.is_none() {
                return Err(invalid(&format!(
                    "method {} requires a default connection in managed discovery",
                    method.name
                )));
            }
            let connection = match (qualifier, connection) {
                (Some(name), Some(connection)) => format!(
                    "discovery connection '{}' (provider '{}')",
                    diagnostic_name(name),
                    diagnostic_name(&connection.provider),
                )
                .into(),
                (Some(name), None) => {
                    format!("discovery connection '{}'", diagnostic_name(name)).into()
                }
                (None, _) => Arc::from("discovery default connection (provider 'external')"),
            };
            bindings.push(RestBinding {
                descriptor: node.descriptor.id,
                method,
                connection,
            });
        }
        return Ok(RestPlan {
            source: RestSource::Directory,
            bindings,
        });
    }
    #[cfg(feature = "nacos-discovery")]
    if application.is_component_declared(ComponentId::NacosDiscovery) {
        if spec.methods.iter().any(|method| method.qualifier.is_some()) {
            return Err(invalid(
                "legacy discovery does not support a connection qualifier",
            ));
        }
        return Ok(RestPlan::single_client(
            node.descriptor.id,
            spec.methods,
            RestSource::Legacy,
            Arc::from("nacos-discovery default connection (provider 'nacos')"),
        ));
    }
    let _ = application;
    Err(invalid(
        "declare a managed discovery component or select rest_ref",
    ))
}

#[derive(Default)]
pub(crate) struct PreparedRest {
    sources: HashMap<RestSource, Arc<RestClientSet>>,
    nodes: HashMap<usize, Arc<RestClientSet>>,
    selected: Vec<SelectedClient>,
}

struct SelectedClient {
    client: Arc<RestDiscoveryClient>,
    bindings: Vec<RestBinding>,
}

impl PreparedRest {
    /// 业务作用：核对 Prepare 后的真实客户端与方法需求，在构造前拒绝失效来源。
    ///
    /// 参数说明：
    /// - `node`：声明 REST 资源的节点及其选源计划。
    /// - `app`：提供本轮受管客户端的应用。
    /// - `snapshot`：外部依赖在预检时的条目身份。
    ///
    /// 返回：成功时保存节点的客户端集合及提交前待复验的绑定；失败时不运行任何 DI 工厂。
    pub(super) async fn prepare(
        &mut self,
        node: &DiNode,
        app: &Application,
        snapshot: &DiSnapshot,
    ) -> ApplicationResult<()> {
        let Some(plan) = &node.rest else {
            return Ok(());
        };
        let source = &plan.source;
        let invalid = |why: &str| {
            error(
                ApplicationPhase::Initialization,
                format!("REST provider {}: {why}", node.descriptor.id),
            )
        };
        let clients = if let Some(existing) = self.sources.get(source) {
            existing.clone()
        } else {
            let clients = match source {
                RestSource::Named(key) => {
                    let expected = snapshot
                        .get(key)
                        .ok_or_else(|| invalid("missing named client binding"))?;
                    let client = app
                        .resources()
                        .borrow_di::<Arc<RestDiscoveryClient>>(key, expected)
                        .await?
                        .clone();
                    Arc::new(RestClientSet::from_client(client))
                }
                #[cfg(feature = "discovery-runtime")]
                RestSource::Directory => app.discovery()?.rest_clients()?,
                #[cfg(feature = "nacos-discovery")]
                RestSource::Legacy => Arc::new(RestClientSet::from_client(
                    app.nacos_discovery()?.client().await?,
                )),
            };
            self.sources.insert(source.clone(), clients.clone());
            clients
        };

        for binding in &plan.bindings {
            let binding_error = |reason: &str| {
                error(
                    ApplicationPhase::Initialization,
                    format!("REST provider {}: {reason}", binding.diagnostic()),
                )
            };
            let client = clients
                .client(binding.method.qualifier)
                .map_err(|_| binding_error("method has no matching client"))?;
            if binding.method.service.is_some() && client.is_external_only() {
                return Err(binding_error("method requires service discovery"));
            }
            // 客户端仍在集合中也可能已撤销准入，不能把已关闭的连接交给组件工厂。
            client
                .check_open()
                .map_err(|_| binding_error("selected client is closed"))?;
            if let Some(selected) = self
                .selected
                .iter_mut()
                .find(|selected| Arc::ptr_eq(&selected.client, &client))
            {
                selected.bindings.push(binding.clone());
            } else {
                self.selected.push(SelectedClient {
                    client,
                    bindings: vec![binding.clone()],
                });
            }
        }
        self.nodes.insert(node.index, clients);
        Ok(())
    }

    /// 业务作用：组件全部构造后逐实例复验 REST 准入，阻止已经关闭的客户端进入资源表。
    ///
    /// 参数说明：无。
    ///
    /// 返回：所有已选客户端仍开放时成功；关闭时报告对应的逻辑绑定并中止整批发布。
    pub(crate) fn check_open(&self) -> ApplicationResult<()> {
        for selected in &self.selected {
            selected.client.check_open().map_err(|_| {
                let bindings = selected
                    .bindings
                    .iter()
                    .map(RestBinding::diagnostic)
                    .collect::<Vec<_>>()
                    .join("; ");
                error(
                    ApplicationPhase::Initialization,
                    format!("REST client closed before DI publication: {bindings}"),
                )
            })?;
        }
        Ok(())
    }
}

impl DiInputs<'_> {
    /// 业务作用：按当前提供者的节点身份获取预先校验的 REST 客户端集合。
    ///
    /// 参数说明: 无。
    ///
    /// 返回：返回本节点共用的连接集合，未完成准备时拒绝构造，避免在工厂内临时切换连接。
    pub fn rest_clients(&self) -> ApplicationResult<Arc<RestClientSet>> {
        self.rest
            .nodes
            .get(&self.node.index)
            .cloned()
            .ok_or_else(|| {
                error(
                    ApplicationPhase::Initialization,
                    "REST factory has no prepared client set",
                )
            })
    }
}
