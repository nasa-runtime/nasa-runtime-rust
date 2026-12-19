//! 数据源绑定校验。客户端参与实际路由，纯任务定义与键布局无需持有网络连接。

use crate::client::RedisClient;
use crate::error::Result;
use crate::job::definition::JobDefinition;
use crate::job::keyspace::JobKeyspace;

impl JobKeyspace {
    /// 业务作用：将命令限制到当前键空间所属的 Redis，覆盖不携带任务定义的查询、治理与回收操作。
    ///
    /// 参数说明：
    /// - `client`：准备执行命令的客户端，其来源在连接时已冻结。
    ///
    /// 返回：来源相同时借用客户端，错绑时在访问 Redis 前返回来源不匹配。
    pub(crate) fn bound_client<'a>(&self, client: &'a RedisClient) -> Result<&'a RedisClient> {
        // 手工组装仓库可以绕过计划的来源表。即使两源共用实例，也不能按另一来源的键读写。
        if client.qualifier() != self.qualifier() {
            return Err(crate::job::JobError::SourceMismatch(
                "任务键空间与客户端的来源不一致".to_owned(),
            )
            .into());
        }
        Ok(client)
    }
}

impl JobDefinition {
    /// 业务作用：阻止跨数据源复用同名任务定义，确保登记、触发及执行权操作只到达定义所属的 Redis。
    ///
    /// 参数说明：
    /// - `keyspace`：本次操作派生持久键和执行身份的来源。
    /// - `client`：实际承载命令的客户端。
    ///
    /// 返回：三方使用相同的规范来源时允许继续。任一来源不符时在发送命令前返回来源不匹配。
    pub(crate) fn require_source(
        &self,
        keyspace: &JobKeyspace,
        client: &RedisClient,
    ) -> Result<()> {
        // 相同任务名与定义摘要不能证明来源一致。拒绝错绑也不能改走默认连接。
        keyspace.bound_client(client)?;
        if self.qualifier() != keyspace.qualifier() {
            return Err(crate::job::JobError::SourceMismatch(
                "任务定义、键空间与客户端的来源不一致".to_owned(),
            )
            .into());
        }
        Ok(())
    }
}
