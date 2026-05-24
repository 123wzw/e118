# 根因分析功能说明

## 功能概述

当检测到异常时，系统自动关联同一时间窗口内的其他日志（应用日志、系统日志等），使用图数据库（Neo4j）展示日志实体之间的关联关系，帮助用户快速定位问题根源。

## 系统架构

```
┌─────────────────┐
│  Nginx 异常检测  │
└────────┬────────┘
         │
         ▼
┌─────────────────┐     ┌─────────────────┐
│  应用日志流      │────▶│  CoProcessFunction  │
└─────────────────┘     └────────┬────────┘
         │                        │
         ▼                        ▼
┌─────────────────┐     ┌─────────────────┐
│  系统日志流      │     │  根因分析引擎   │
└─────────────────┘     └────────┬────────┘
                                  │
                   ┌──────────────┼──────────────┐
                   ▼              ▼              ▼
            ┌──────────┐   ┌──────────┐   ┌──────────┐
            │ Elastic- │   │  Neo4j   │   │  前端    │
            │ search   │   │  图数据库 │   │  可视化   │
            └──────────┘   └──────────┘   └──────────┘
```

## 核心组件

### 1. 后端组件

#### 图数据模型

**文件**: `flink-anomaly-detection/src/main/java/com/loganalysis/model/graph/`

- **GraphNode**: 图节点模型
  - `id`: 节点唯一标识
  - `label`: 节点标签（Anomaly, LogSource, Pattern, ErrorCluster, User）
  - `name`: 显示名称
  - `type`: 节点类型
  - `properties`: 属性集合

- **GraphRelationship**: 图关系模型
  - `sourceNodeId`: 源节点ID
  - `targetNodeId`: 目标节点ID
  - `relationshipType`: 关系类型
  - `weight`: 权重

- **RootCauseResult**: 根因分析结果
  - 包含异常信息、图节点、图关系、潜在根因
  - `CandidateRootCause`: 候选根因，包含置信度、证据、支持日志

#### 根因分析算法

**文件**: `flink-anomaly-detection/src/main/java/com/loganalysis/rootcause/RootCauseAnalyzer.java`

分析流程：

1. **日志收集**: 收集异常时间窗口前后5分钟内的所有相关日志

2. **实体提取**:
   - 日志源节点（Nginx, App, System）
   - 错误模式节点（异常模式、超时、连接问题等）
   - 用户节点（特定用户的行为模式）
   - 错误集群节点

3. **关系构建**:
   - Anomaly → RELATED_TO_SOURCE → LogSource
   - Anomaly → EXHIBITS_PATTERN → Pattern
   - Anomaly → ASSOCIATED_WITH → ErrorCluster
   - Anomaly → INVOLVES → User

4. **根因识别**:
   - 基于异常类型匹配相关日志标签
   - 计算每个模式的置信度分数
   - 按置信度排序输出候选根因
   - 生成操作建议

#### Flink协处理函数

**文件**: `flink-anomaly-detection/src/main/java/com/loganalysis/functions/RootCauseAnalysisCoProcessFunction.java`

功能：
- 双流join：异常流 + 应用日志流
- 状态管理：按窗口存储日志
- 自动清理：保留1小时内的日志
- 触发分析：异常到达时触发根因分析

#### Neo4j Sink

**文件**: `flink-anomaly-detection/src/main/java/com/loganalysis/sink/Neo4jSink.java`

功能：
- 批量写入图节点和关系
- MERGE操作确保幂等性
- 自动创建约束和索引
- 事务管理

### 2. 前端组件

#### 图可视化组件

**文件**: `frontend/src/components/GraphVisualization.js`

功能：
- Canvas绘制节点和关系
- 悬停显示节点详情
- 不同颜色区分节点类型
- 图例说明

#### 根因分析详情页

**文件**: `frontend/src/components/RootCauseAnalysis.js`

功能：
- 异常信息卡片
- 分析摘要和建议
- 关联关系图展示
- 候选根因列表（可展开）
  - 置信度进度条
  - 证据说明
  - 支持日志查看

#### 根因列表页

**文件**: `frontend/src/components/RootCauseList.js`

功能：
- 根因分析结果表格
- 时间范围过滤
- 分页支持
- 点击查看详情

## 节点类型说明

| 节点标签 | 颜色 | 说明 |
|---------|------|------|
| Anomaly | 红色 | 检测到的异常事件 |
| LogSource | 蓝色 | 日志来源（Nginx, App等） |
| Pattern | 橙色 | 错误模式（超时、异常等） |
| ErrorCluster | 紫色 | 错误集群 |
| User | 绿色 | 相关用户 |

## 根因识别规则

### 异常类型与根因映射

| 异常类型 | 相关日志标签 |
|---------|-------------|
| HIGH_404_ERROR_RATE | containsError, apiRelated |
| HIGH_5XX_ERROR_RATE | containsException, containsError, databaseRelated, cacheRelated |
| HIGH_RESPONSE_TIME | databaseRelated, cacheRelated, connectionRelated |
| TRAFFIC_SPIKE | apiRelated |
| COMBINED_ANOMALY | containsException, memoryRelated, databaseRelated |

### 置信度计算

```
置信度 = (匹配标签数量 × 权重系数) / 10
```

权重系数：
- containsException: ×1.5
- containsTimeout: ×1.3
- 异常类型相关标签: ×2.0
- 其他标签: ×1.0

## 快速开始

### 1. 启动基础设施

```bash
# 启动所有服务，包括Neo4j
docker-compose up -d
```

### 2. 访问Neo4j浏览器

- URL: http://localhost:7474
- 用户名: neo4j
- 密码: neo4j123

### 3. 查询图数据

```cypher
// 查看所有异常及其关联
MATCH (a:Anomaly)-[r]->(n)
RETURN a, r, n
LIMIT 100

// 查看特定异常的关联图
MATCH path = (a:Anomaly {id: 'anomaly:xxx'})-[*1..2]-()
RETURN path

// 查看高置信度的根因模式
MATCH (p:Pattern)<-[]-(a:Anomaly)
WHERE p.confidence > 0.7
RETURN p.name, count(a) as anomalyCount
ORDER BY anomalyCount DESC
```

### 4. 构建并运行Flink作业

```bash
cd flink-anomaly-detection
mvn clean package -DskipTests

# 提交作业到Flink集群
```

### 5. 启动前端

```bash
cd frontend
npm install
npm start
```

访问: http://localhost:3000

## 使用说明

### 查看根因分析

1. 在前端页面点击"根因分析"标签页
2. 选择时间范围查看分析结果
3. 点击"详情"按钮查看完整分析

### 图可视化操作

1. 鼠标悬停在节点上查看详情
2. 节点颜色表示不同类型（参考图例）
3. 连线粗细表示关系权重

### 根因详情解读

- **置信度条**: 颜色越深表示置信度越高
  - 红色: ≥70%（高）
  - 橙色: 40%-70%（中）
  - 绿色: <40%（低）

- **支持日志**: 点击根因展开查看相关日志片段
- **建议操作**: 系统根据根因类型自动生成排查建议

## 配置说明

### 环境变量

| 变量 | 默认值 | 说明 |
|------|--------|------|
| NEO4J_URI | bolt://localhost:7687 | Neo4j连接地址 |
| NEO4J_USERNAME | neo4j | 用户名 |
| NEO4J_PASSWORD | neo4j123 | 密码 |
| ES_RCA_INDEX | root-cause-results | RCA结果索引 |

### 分析参数

在 `RootCauseAnalyzer` 中可配置：

```java
// 时间窗口扩展（前后各5分钟）
private static final long WINDOW_EXTEND_MS = Duration.ofMinutes(5).toMillis();

// 最大日志保留时间
private static final long MAX_LOG_AGE_MS = Duration.ofHours(1).toMillis();

// 根因显示数量
sortedRootCauses.slice(0, 5)
```

## 扩展建议

### 增加日志源

1. 在docker-compose中添加新的日志生成服务
2. 更新Filebeat配置收集新日志
3. 在Flink作业中添加新的Kafka Source
4. 扩展GenericLogParser支持新的日志格式

### 增强分析能力

1. 添加更多日志模式识别规则
2. 集成更多实体提取（IP、URL、SQL语句等）
3. 添加时序模式挖掘
4. 集成知识图谱

### 性能优化

1. 增加Flink并行度
2. 使用Flink StateTTL自动清理状态
3. Neo4j使用批量导入
4. 前端图可视化使用专业图库（如vis.js）

## 示例查询

### 查看根因分析结果

```bash
# 查看RCA索引数据
curl http://localhost:9200/root-cause-results/_search?size=10 | jq .
```

### Neo4j Cypher查询示例

```cypher
// 统计各根因模式出现次数
MATCH (p:Pattern)
RETURN p.name as pattern, count(*) as count
ORDER BY count DESC

// 找出影响最大的根因
MATCH (p:Pattern)<-[]-(a:Anomaly)
WITH p, count(a) as anomalyCount, avg(a.anomalyScore) as avgScore
WHERE anomalyCount > 0
RETURN p.name, anomalyCount, avgScore
ORDER BY anomalyCount * avgScore DESC
LIMIT 10

// 用户相关的异常分析
MATCH (u:User)-[r]-(a:Anomaly)
WHERE u.errorRate > 0.5
RETURN u.userId, u.errorRate, count(a) as anomalyCount
ORDER BY anomalyCount DESC
```

## 故障排查

### Neo4j连接失败

1. 检查Neo4j容器状态: `docker-compose ps neo4j`
2. 查看Neo4j日志: `docker-compose logs neo4j`
3. 验证端口7687和7474是否开放
4. 检查用户名密码配置

### 图数据为空

1. 确认Flink作业正常运行
2. 检查是否有异常产生
3. 查看Flink日志确认RootCauseAnalysisCoProcessFunction正常工作
4. 验证Neo4j Sink配置正确

### 前端图不显示

1. 检查浏览器控制台是否有错误
2. 确认Elasticsearch中有RCA数据
3. 验证API请求返回正常
