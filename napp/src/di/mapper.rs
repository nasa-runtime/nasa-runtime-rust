use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

use crate::{
    resources::{DiExternal, DiSnapshot, ResourceKey, ResourceOwner},
    Application, ApplicationPhase, ApplicationResult, ComponentId,
};

use super::{error, DiInputs, DiKeySpec, DiNode, DiPlan};
use natx_core::DatabaseDriver as Driver;

pub struct DiSource {
    driver: Driver,
    name: &'static str,
    method: &'static str,
}

impl DiSource {
    pub const fn mysql(name: &'static str, method: &'static str) -> Self {
        Self {
            name,
            method,
            driver: Driver::MySql,
        }
    }

    pub const fn pgsql(name: &'static str, method: &'static str) -> Self {
        Self {
            name,
            method,
            driver: Driver::PostgreSql,
        }
    }

    pub const fn sqlite(name: &'static str, method: &'static str) -> Self {
        Self {
            name,
            method,
            driver: Driver::Sqlite,
        }
    }
}

pub(super) struct MapperSpec {
    pub(super) sources: &'static [DiSource],
    pub(super) cached: bool,
}

fn register_input(
    key: ResourceKey,
    type_name: &'static str,
    location: &str,
    external: &mut Vec<DiExternal>,
    index: &mut HashMap<ResourceKey, usize>,
) {
    let position = *index.entry(key.clone()).or_insert_with(|| {
        let position = external.len();
        external.push(DiExternal {
            key,
            type_name,
            locations: Vec::new(),
            required: true,
            is_field: false,
            owner: None,
        });
        position
    });
    let input = &mut external[position];
    input.locations.push(location.to_owned());
    input.required = true;
    input.owner = Some(ResourceOwner::Component(ComponentId::Db));
}

pub(super) fn plan(
    spec: &MapperSpec,
    node: &DiNode,
    application: &Application,
    external: &mut Vec<DiExternal>,
    index: &mut HashMap<ResourceKey, usize>,
) -> ApplicationResult<()> {
    if !application.is_component_declared(ComponentId::Db) {
        return Err(error(
            ApplicationPhase::Bootstrap,
            format!("Mapper {} requires the db component", node.descriptor.id),
        ));
    }
    for source in spec.sources {
        let location = format!(
            "{}.{} ({})",
            node.descriptor.id, source.method, node.descriptor.location,
        );
        let mut need = |key: DiKeySpec| -> ApplicationResult<()> {
            register_input(key.key()?, (key.type_name)(), &location, external, index);
            Ok(())
        };
        match source.driver {
            #[cfg(feature = "db")]
            Driver::MySql => {
                need(DiKeySpec::of::<natx::MySqlPool>(Some(source.name)))?;
                need(DiKeySpec::of::<Arc<natx::DataSourceRegistry>>(None))?;
            }
            #[cfg(feature = "db-pgsql")]
            Driver::PostgreSql => {
                need(DiKeySpec::of::<natx_pgsql::PgPool>(Some(source.name)))?;
                need(DiKeySpec::of::<Arc<natx_pgsql::PgDataSourceRegistry>>(None))?;
            }
            #[cfg(feature = "db-sqlite")]
            Driver::Sqlite => {
                need(DiKeySpec::of::<natx_sqlite::SqliteDataSource>(Some(
                    source.name,
                )))?;
                need(DiKeySpec::of::<Arc<natx_sqlite::SqliteDataSourceRegistry>>(
                    None,
                ))?;
            }
            #[allow(unreachable_patterns)]
            _ => {
                return Err(error(
                    ApplicationPhase::Bootstrap,
                    format!("database backend for {location} is not enabled"),
                ));
            }
        }
        #[cfg(any(feature = "db-pgsql", feature = "db-sqlite"))]
        need(DiKeySpec::of::<Arc<natx_core::DataSourceCatalog>>(None))?;
    }
    Ok(())
}

async fn input<T: Clone + Send + Sync + 'static>(
    snapshot: &DiSnapshot,
    app: &Application,
    name: Option<&'static str>,
) -> ApplicationResult<T> {
    let key = DiKeySpec::of::<T>(name).key()?;
    let expected = snapshot.get(&key).ok_or_else(|| {
        error(
            ApplicationPhase::Initialization,
            "Mapper input is missing from DI preflight",
        )
    })?;
    Ok(app
        .resources()
        .borrow_di::<T>(&key, expected)
        .await?
        .clone())
}

#[derive(Default)]
pub(crate) struct PreparedMapper {
    #[cfg(feature = "db")]
    mysql: BTreeMap<&'static str, natx::MapperSource>,
    #[cfg(feature = "db-pgsql")]
    pgsql: BTreeMap<&'static str, natx_pgsql::MapperSource>,
    #[cfg(feature = "db-sqlite")]
    sqlite: BTreeMap<&'static str, natx_sqlite::SqliteDataSource>,
    #[cfg(any(
        feature = "mapper-cache",
        feature = "mapper-cache-pgsql",
        feature = "mapper-cache-sqlite"
    ))]
    pub(crate) l2: Option<Arc<dyn namapper_core::MapperL2Cache>>,
}

impl PreparedMapper {
    pub(super) async fn prepare(
        &mut self,
        node: &DiNode,
        app: &Application,
        snapshot: &DiSnapshot,
    ) -> ApplicationResult<()> {
        let Some(spec) = &node.descriptor.mapper else {
            return Ok(());
        };
        #[cfg(any(
            feature = "mapper-cache",
            feature = "mapper-cache-pgsql",
            feature = "mapper-cache-sqlite"
        ))]
        if spec.cached && self.l2.is_none() {
            self.l2 = Some(namapper_core::default_l2_cache().ok_or_else(|| {
                error(
                    ApplicationPhase::Initialization,
                    "cached Mapper requires a prepared L2 cache",
                )
            })?);
        }
        for source in spec.sources {
            let failure = || {
                error(
                    ApplicationPhase::Initialization,
                    format!(
                        "Mapper source {} is unavailable for {}.{}",
                        source.name, node.descriptor.id, source.method,
                    ),
                )
            };
            #[cfg(any(feature = "db-pgsql", feature = "db-sqlite"))]
            {
                let catalog =
                    input::<Arc<natx_core::DataSourceCatalog>>(snapshot, app, None).await?;
                let current = natx_core::managed_catalog().map_err(|_| failure())?;
                if !Arc::ptr_eq(&catalog, &current) {
                    return Err(failure());
                }
                catalog
                    .resolve(source.name, source.driver)
                    .map_err(|_| failure())?;
            }
            match source.driver {
                #[cfg(feature = "db")]
                Driver::MySql => {
                    if !self.mysql.contains_key(source.name) {
                        let registered =
                            input::<natx::MySqlPool>(snapshot, app, Some(source.name)).await?;
                        let registry =
                            input::<Arc<natx::DataSourceRegistry>>(snapshot, app, None).await?;
                        if registered.is_closed() {
                            return Err(failure());
                        }
                        self.mysql.insert(
                            source.name,
                            natx::MapperSource::new(&registry, source.name)
                                .map_err(|_| failure())?,
                        );
                    }
                }
                #[cfg(feature = "db-pgsql")]
                Driver::PostgreSql => {
                    if !self.pgsql.contains_key(source.name) {
                        let registered =
                            input::<natx_pgsql::PgPool>(snapshot, app, Some(source.name)).await?;
                        let registry =
                            input::<Arc<natx_pgsql::PgDataSourceRegistry>>(snapshot, app, None)
                                .await?;
                        if registered.is_closed() {
                            return Err(failure());
                        }
                        self.pgsql.insert(
                            source.name,
                            natx_pgsql::MapperSource::new(&registry, source.name)
                                .map_err(|_| failure())?,
                        );
                    }
                }
                #[cfg(feature = "db-sqlite")]
                Driver::Sqlite => {
                    if !self.sqlite.contains_key(source.name) {
                        let handle = input::<natx_sqlite::SqliteDataSource>(
                            snapshot,
                            app,
                            Some(source.name),
                        )
                        .await?;
                        let registry = input::<Arc<natx_sqlite::SqliteDataSourceRegistry>>(
                            snapshot, app, None,
                        )
                        .await?;
                        let registered = registry.datasource(source.name).map_err(|_| failure())?;
                        if !handle.same_source(&registered) {
                            return Err(failure());
                        }
                        natx_sqlite::check_source(&handle).map_err(|_| failure())?;
                        self.sqlite.insert(source.name, handle);
                    }
                }
                #[allow(unreachable_patterns)]
                _ => return Err(failure()),
            }
        }
        Ok(())
    }

    #[cfg(any(
        feature = "mapper-cache",
        feature = "mapper-cache-pgsql",
        feature = "mapper-cache-sqlite"
    ))]
    pub(crate) fn required_l2(&self) -> Option<std::sync::Weak<dyn namapper_core::MapperL2Cache>> {
        self.l2.as_ref().map(Arc::downgrade)
    }

    /// 业务作用：组件构造完成后复验本轮 Mapper 数据源和强制 L2 的原身份，阻止失效句柄发布。
    ///
    /// 参数说明：
    /// - `plan`：本轮已启用的装配计划，用于定位引用失效数据源的 trait 和方法。
    ///
    /// 返回：所有绑定仍有效时成功；来源失效或 L2 已换代时中止整批提交，不探测 SQL 或重新选源。
    pub(crate) fn check_open(&self, plan: &DiPlan) -> ApplicationResult<()> {
        let invalid = |driver: Driver, name: &str| {
            let methods = plan
                .nodes
                .iter()
                .filter_map(|node| {
                    let descriptor = node.descriptor;
                    descriptor.mapper.as_ref().map(|spec| (descriptor.id, spec))
                })
                .flat_map(|(id, spec)| {
                    spec.sources
                        .iter()
                        .filter(move |source| source.driver == driver && source.name == name)
                        .map(move |source| format!("{id}.{}", source.method))
                })
                .collect::<Vec<_>>()
                .join(", ");
            error(
                ApplicationPhase::Initialization,
                format!(
                    "Mapper source closed before DI publication: {driver} datasource '{name}' required by {methods}"
                ),
            )
        };
        // 只复验预检已绑定的句柄，不能在工厂执行后按相同名称改绑另一份数据源。
        #[cfg(feature = "db")]
        for (&name, source) in &self.mysql {
            source.pool().map_err(|_| invalid(Driver::MySql, name))?;
        }
        #[cfg(feature = "db-pgsql")]
        for (&name, source) in &self.pgsql {
            source
                .pool()
                .map_err(|_| invalid(Driver::PostgreSql, name))?;
        }
        #[cfg(feature = "db-sqlite")]
        for (&name, source) in &self.sqlite {
            natx_sqlite::check_source(source).map_err(|_| invalid(Driver::Sqlite, name))?;
        }
        #[cfg(any(
            feature = "mapper-cache",
            feature = "mapper-cache-pgsql",
            feature = "mapper-cache-sqlite"
        ))]
        if let Some(expected) = &self.l2 {
            if !namapper_core::default_l2_cache()
                .is_some_and(|current| Arc::ptr_eq(expected, &current))
            {
                return Err(error(
                    ApplicationPhase::Initialization,
                    "Mapper L2 changed before DI publication",
                ));
            }
        }
        Ok(())
    }
}

impl DiInputs<'_> {
    #[cfg(feature = "db")]
    pub fn mysql_sources(&self) -> ApplicationResult<Vec<natx::MapperSource>> {
        self.mapper_sources(Driver::MySql, &self.mapper.mysql)
    }

    #[cfg(feature = "db-pgsql")]
    pub fn pg_sources(&self) -> ApplicationResult<Vec<natx_pgsql::MapperSource>> {
        self.mapper_sources(Driver::PostgreSql, &self.mapper.pgsql)
    }

    #[cfg(feature = "db-sqlite")]
    pub fn sqlite_sources(&self) -> ApplicationResult<Vec<natx_sqlite::SqliteDataSource>> {
        self.mapper_sources(Driver::Sqlite, &self.mapper.sqlite)
    }

    fn mapper_sources<T: Clone>(
        &self,
        driver: Driver,
        sources: &BTreeMap<&'static str, T>,
    ) -> ApplicationResult<Vec<T>> {
        let selected = self
            .node
            .descriptor
            .mapper
            .as_ref()
            .ok_or_else(|| self.binding_error("Mapper"))?;
        let names: std::collections::BTreeSet<_> = selected
            .sources
            .iter()
            .filter(|source| source.driver == driver)
            .map(|source| source.name)
            .collect();
        names
            .into_iter()
            .map(|name| {
                sources
                    .get(name)
                    .cloned()
                    .ok_or_else(|| self.binding_error("Mapper"))
            })
            .collect()
    }

    pub fn binding_error(&self, backend: &str) -> crate::ApplicationError {
        error(
            ApplicationPhase::Initialization,
            format!(
                "unable to bind {backend} source for {}",
                self.node.descriptor.id
            ),
        )
    }

    pub fn mapper_l2<T: Clone + Send + Sync + 'static>(&self) -> ApplicationResult<Option<T>> {
        let spec = self
            .node
            .descriptor
            .mapper
            .as_ref()
            .ok_or_else(|| self.binding_error("Mapper"))?;
        #[cfg(any(
            feature = "mapper-cache",
            feature = "mapper-cache-pgsql",
            feature = "mapper-cache-sqlite"
        ))]
        if spec.cached {
            let cache = self
                .mapper
                .l2
                .as_ref()
                .ok_or_else(|| self.binding_error("Mapper L2"))?;
            return (cache as &dyn std::any::Any)
                .downcast_ref::<T>()
                .cloned()
                .map(Some)
                .ok_or_else(|| self.binding_error("Mapper L2"));
        }
        let _ = spec.cached;
        Ok(None)
    }
}
