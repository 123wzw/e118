# 日志异常检测平台

基于 **Filebeat + Kafka + Flink + Elasticsearch + React** 构建的实时日志异常检测平台，使用 **Isolation Forest（孤立森林）** 机器学习算法检测Nginx访问日志中的异常模式。

## 系统架构

```
┌─────────────┐     ┌─────────────┐     ┌──────────────────────────┐
│   Nginx     │────▶│  Filebeat   │────▶│          Kafka           │
│  (日志源)   │     │ (日志收集)   │     │      (nginx-logs)        │
└─────────────┘     └─────────────┘     └─────────────┬────────────┘
                                                       │
                                                       ▼
┌───────────────────────────────────────────────────────────────────────┐
│                              Flink                                    │
│  ┌────────────────┐   ┌──────────────────────┐   ┌────────────────┐  │
│  │  Kafka Consumer│──▶│ Isolation Forest ML  │──▶│ Elasticsearch  │  │
│  │  (消费日志)    │   │   (异常检测)          │   │   (结果存储)   │  │
│  └────────────────┘   └──────────────────────┘   └────────┬───────┘  │
└──────────────────────────────────────────────────────────┼───────────┘
                                                           │
                              ┌────────────────────────────┘
                              │
                              ▼
                  ┌───────────────────────┐
                  │   Elasticsearch +     │
                  │     Kibana            │
                  └───────────┬───────────┘
                              │
                              ▼
                  ┌───────────────────────┐
                  │   React Dashboard     │
                  │   (异常事件展示)       │
                  └───────────────────────┘
```

## 功能特性

1. **实时日志收集**：使用Filebeat收集Nginx访问日志
2. **高吞吐量消息队列**：Kafka作为日志传输的缓冲层
3. **流处理引擎**：Flink实时消费和处理日志数据
4. **机器学习异常检测**：
   - Isolation Forest算法
   - 检测404错误率突增
   - 检测5xx服务器错误
   - 检测响应时间异常
   - 检测流量突增
5. **结果存储**：Elasticsearch存储检测结果
6. **可视化展示**：
   - 异常事件列表
   - 时间范围查询（1小时/6小时/24小时/7天/30天）
   - 统计卡片展示
   - 异常趋势图表
   - Kibana仪表板集成

## 技术栈

### 基础设施
- **Docker & Docker Compose**：容器化部署
- **Apache Kafka 7.4.0**：消息队列
- **Zookeeper**：Kafka协调服务
- **Elasticsearch 7.17.10**：搜索引擎/存储
- **Kibana 7.17.10**：数据可视化
- **Nginx**：模拟日志源
- **Filebeat 7.17.10**：日志收集器
- **Apache Flink 1.17.1**：流处理框架

### 后端
- **Java 11**
- **Apache Flink**：流处理
- **Isolation Forest**：异常检测算法
- **Jackson**：JSON处理
- **Lombok**：简化代码

### 前端
- **React 18**
- **Material-UI (MUI)**：UI组件库
- **Recharts**：图表库
- **Axios**：HTTP客户端

## 快速开始

### 环境要求

- Docker 20.10+
- Docker Compose 2.0+
- Java 11 (Flink开发)
- Node.js 16+ (前端开发)
- Maven 3.6+

### 1. 启动基础设施

```bash
# 启动所有服务
docker-compose up -d

# 查看服务状态
docker-compose ps
```

启动的服务：
- Zookeeper: `localhost:2181`
- Kafka: `localhost:9092`
- Kafka UI: http://localhost:8080
- Elasticsearch: http://localhost:9200
- Kibana: http://localhost:5601
- Nginx: http://localhost:80
- Flink JobManager: http://localhost:8081

### 2. 构建Flink作业

```bash
cd flink-anomaly-detection

# 编译打包
mvn clean package -DskipTests
```

### 3. 提交Flink作业

方式一：通过Flink Web UI提交
- 访问 http://localhost:8081
- 点击 "Submit New Job"
- 上传 `target/flink-anomaly-detection-1.0.0.jar`
- 指定主类: `com.loganalysis.AnomalyDetectionJob`
- 点击 "Submit"

方式二：命令行提交
```bash
# 进入Flink容器
docker exec -it flink-jobmanager bash

# 提交作业（需要先将jar包复制到容器内）
flink run -c com.loganalysis.AnomalyDetectionJob /path/to/flink-anomaly-detection-1.0.0.jar local
```

### 4. 启动前端

```bash
cd frontend

# 安装依赖
npm install

# 启动开发服务器
npm start
```

访问 http://localhost:3000 查看异常检测仪表板

### 5. 生成测试流量

生成一些正常和异常流量来测试系统：

```bash
# 正常请求
for i in {1..100}; do curl http://localhost/; sleep 0.1; done

# 404请求（模拟异常）
for i in {1..50}; do curl http://localhost/notfound$i; sleep 0.1; done

# 5xx错误（需要配置Nginx返回5xx）
# 或者使用ab工具进行压力测试
ab -n 1000 -c 10 http://localhost/
```

## 项目结构

```
.
├── docker-compose.yml              # Docker Compose配置
├── README.md                       # 项目说明文档
├── nginx/
│   └── nginx.conf                  # Nginx配置
├── filebeat/
│   └── filebeat.yml                # Filebeat配置
├── flink-anomaly-detection/        # Flink后端项目
│   ├── pom.xml                     # Maven配置
│   └── src/main/java/com/loganalysis/
│       ├── AnomalyDetectionJob.java    # 主作业类
│       ├── model/                      # 数据模型
│       │   ├── NginxLog.java
│       │   ├── LogWindowMetrics.java
│       │   └── AnomalyResult.java
│       ├── parser/                     # 日志解析
│       │   └── NginxLogParser.java
│       ├── ml/                         # 机器学习
│       │   └── IsolationForest.java
│       ├── functions/                  # Flink函数
│       │   ├── LogWindowAggregator.java
│       │   └── AnomalyDetectionProcessFunction.java
│       └── sink/                       # 输出Sink
│           └── ElasticsearchSinkFactory.java
└── frontend/                       # React前端项目
    ├── package.json
    ├── public/
    └── src/
        ├── App.js                  # 主应用组件
        ├── index.js                # 入口文件
        ├── components/             # UI组件
        │   ├── StatisticsCards.js
        │   ├── TimeRangeSelector.js
        │   └── AnomalyList.js
        └── services/
            └── elasticsearch.js    # Elasticsearch API
```

## Isolation Forest算法说明

**Isolation Forest（孤立森林）** 是一种高效的异常检测算法，特别适合高维数据和大数据场景：

### 核心原理
1. 异常样本具有"更容易被孤立"的特性
2. 通过随机选择特征和分割值构建隔离树
3. 异常样本的路径长度（从根节点到叶子节点的边数）更短

### 检测指标
本系统使用以下特征进行异常检测：
- `error404Rate`: 404错误率
- `error5xxRate`: 5xx错误率  
- `avgResponseTime`: 平均响应时间
- `maxResponseTime`: 最大响应时间
- `totalRequests`: 请求总数
- `uniqueIpCount`: 唯一IP数

### 异常类型
- **HIGH_404_ERROR_RATE**: 404错误率超过30%
- **HIGH_5XX_ERROR_RATE**: 5xx错误率超过10%
- **HIGH_RESPONSE_TIME**: 平均响应时间超过5秒
- **TRAFFIC_SPIKE**: 窗口内请求超过10000
- **COMBINED_ANOMALY**: 综合异常（分数>0.7）

## 配置说明

### Flink作业参数配置

在 `AnomalyDetectionJob.java` 中可配置：

```java
// 异常检测参数
new AnomalyDetectionProcessFunction(
    100,     // 树的数量
    256,     // 每棵树的最大样本数
    0.05,    // 预期异常率（污染率）
    50       // 重新训练间隔（窗口数）
)

// 窗口大小
TumblingEventTimeWindows.of(Time.minutes(1))
```

### Filebeat配置

修改 `filebeat/filebeat.yml`：

```yaml
# 日志路径
paths:
  - /var/log/nginx/access.log

# Kafka输出
output.kafka:
  hosts: ["kafka:29092"]
  topic: "nginx-logs"
```

### Elasticsearch索引

Flink作业会自动创建 `anomaly-results` 索引。在Kibana中创建索引模式：

1. 访问 Kibana: http://localhost:5601
2. 进入 Management > Stack Management > Index Patterns
3. 创建新索引模式: `anomaly-results`
4. 时间字段选择: `detectionTime`

## 监控与运维

### 查看Flink作业
- Web UI: http://localhost:8081
- 查看任务状态、检查点、背压等

### 查看Kafka消息
- Kafka UI: http://localhost:8080
- 查看topic: `nginx-logs`

### 查看Elasticsearch数据
```bash
# 查看索引
curl http://localhost:9200/_cat/indices

# 查询异常结果
curl http://localhost:9200/anomaly-results/_search?q=isAnomaly:true
```

### 查看日志
```bash
# 查看所有服务日志
docker-compose logs -f

# 查看特定服务
docker-compose logs -f filebeat
docker-compose logs -f jobmanager
```

## 故障排查

### 常见问题

1. **Flink作业无法连接Kafka**
   - 检查Kafka服务是否正常运行
   - 确认网络连通性
   - 检查bootstrap.servers配置

2. **Elasticsearch连接失败**
   - 检查Elasticsearch是否启动
   - 确认端口9200是否开放
   - 检查网络策略

3. **前端无法获取数据**
   - 确认Elasticsearch CORS配置
   - 检查代理配置（package.json中的proxy）
   - 查看浏览器控制台错误

4. **Filebeat不发送日志**
   - 检查日志文件路径
   - 确认文件权限
   - 查看Filebeat日志

## 扩展建议

### 功能增强
1. **更多异常检测算法**：添加DBSCAN、One-Class SVM等
2. **实时告警**：集成邮件、钉钉、Slack等告警渠道
3. **日志模式学习**：自动学习正常日志模式
4. **根因分析**：异常发生时自动分析可能原因

### 性能优化
1. **增加Flink并行度**：根据数据量调整
2. **Kafka分区优化**：增加分区数提高吞吐量
3. **状态后端**：使用RocksDB管理大状态
4. **增量检查点**：减少检查点开销

### 生产部署
1. **高可用配置**：Kafka、Elasticsearch、Flink集群
2. **安全配置**：认证、授权、加密
3. **监控告警**：Prometheus + Grafana
4. **日志轮转**：配置合理的日志保留策略

## License

MIT License
